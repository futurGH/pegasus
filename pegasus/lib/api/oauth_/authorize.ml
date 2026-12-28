open Oauth
open Oauth.Types

let percent_encode_query_value value =
  let buffer = Buffer.create (String.length value) in
  String.iter
    (fun c ->
      match c with
      | 'A' .. 'Z' | 'a' .. 'z' | '0' .. '9' | '-' | '_' | '.' | '~' ->
          Buffer.add_char buffer c
      | _ ->
          Buffer.add_string buffer (Printf.sprintf "%%%02X" (Char.code c)) )
    value ;
  Buffer.contents buffer

let encode_query params =
  String.concat "&"
    (List.map (fun (k, v) -> k ^ "=" ^ percent_encode_query_value v) params)

let oauth_redirect_url redirect_uri response_mode params =
  let uri = Uri.of_string redirect_uri in
  let encoded_params = encode_query params in
  match response_mode with
  | Some "fragment" ->
      (* Uri.with_fragment treats its fragment argument as unencoded
         so we instead use it to strip the fragment and concat ours manually *)
      Uri.with_fragment uri None |> Uri.to_string
      |> fun base -> base ^ "#" ^ encoded_params
  | _ -> (
      let base_uri = Uri.with_fragment uri None in
      let sep =
        match Uri.verbatim_query base_uri with Some _ -> "&" | None -> "?"
      in
      let base = Uri.to_string base_uri ^ sep ^ encoded_params in
      match Uri.fragment uri with
      | None ->
          base
      | Some fragment ->
          base ^ "#" ^ fragment )

let no_store = [("Cache-Control", "no-store")]

let oauth_redirect req redirect_uri response_mode params =
  Dream.redirect ~headers:no_store req
    (oauth_redirect_url redirect_uri response_mode params)

let code_params (req : par_request) code =
  [("iss", Env.host_endpoint); ("state", req.state); ("code", code)]

let denied_params (req : par_request) =
  [ ("iss", Env.host_endpoint)
  ; ("state", req.state)
  ; ("error", "access_denied")
  ; ("error_description", "Unable to authorize user.") ]

(* The consent page posts with fetch, asks for JSON, and then navigates with
   location.replace to [hop], a same-origin url that 303s to the client, the
   same way the reference PDS does. On iOS, a navigation WebKit counts as
   user-initiated (a 303 answering a tapped form post, or a script navigation
   within a second of the tap) can be handed to whatever app claims the
   redirect_uri as a universal link instead of being loaded, and the client's
   server never receives the code. The page waits for the tap's gesture to
   expire before navigating; see OauthAuthorizePage. Plain form posts (no JS)
   still get a 303 straight to [url]. *)
let wants_json req =
  match Dream.header req "Accept" with
  | None ->
      false
  | Some accept ->
      String.split_on_char ',' accept
      |> List.exists (fun media_type ->
          String.trim media_type
          |> String.starts_with ~prefix:"application/json" )

let consent_response req ~hop url =
  if wants_json req then
    Dream.json ~headers:no_store
      (Yojson.Safe.to_string (`Assoc [("redirect", `String hop)]))
  else Dream.redirect ~headers:no_store req url

let redirect_path = "/oauth/authorize/redirect"

let redirect_hop params =
  Uri.make ~path:redirect_path
    ~query:(List.map (fun (k, v) -> (k, [v])) params)
    ()
  |> Uri.to_string

(* refer to a space authority by its handle, if the handle points back at it *)
let name_authority did =
  let%lwt handle =
    match%lwt Id_resolver.Did.resolve did with
    | Ok {also_known_as= Some (aka :: _); _}
      when String.starts_with ~prefix:"at://" aka -> (
        let handle = String.sub aka 5 (String.length aka - 5) in
        match%lwt Id_resolver.Handle.resolve handle with
        | Ok resolved when resolved = did ->
            Lwt.return ("@" ^ handle)
        | _ ->
            Lwt.return "an unverified account" )
    | _ ->
        Lwt.return "an unverified account"
  in
  Lwt.return (Printf.sprintf "%s (%s)" handle did)

let display_space (perm : Oauth.Scopes.space_permission) =
  let%lwt authority_name =
    match perm.authority with
    | Authority did ->
        Lwt.map Option.some (name_authority did)
    | SelfAuthority | AnyAuthority ->
        Lwt.return_none
  in
  let%lwt name, space_type =
    match perm.space_type with
    | AnySpaceType ->
        Lwt.return ("spaces of any kind", None)
    | SpaceType nsid -> (
      match%lwt Lexicon_resolver.resolve_space nsid with
      | Ok {title= Some title; _} ->
          Lwt.return (title, Some nsid)
      | Ok _ | Error _ ->
          Lwt.return (nsid, None) )
  in
  Lwt.return
    { Frontend.OauthAuthorizePage.name
    ; space_type
    ; details= Oauth.Scopes.describe_space_permission ?authority_name perm
    ; broad=
        perm.space_type = AnySpaceType
        && perm.authority = Oauth.Scopes.AnyAuthority }

let get_handler =
  Xrpc.handler (fun ctx ->
      let login_redirect =
        Uri.make ~path:"/account/login" ~query:(Util.Http.copy_query ctx.req) ()
        |> Uri.to_string |> Dream.redirect ctx.req
      in
      let client_id = Dream.query ctx.req "client_id" in
      let request_uri = Dream.query ctx.req "request_uri" in
      match (client_id, request_uri) with
      | None, _ | _, None ->
          login_redirect
      | Some client_id, Some request_uri -> (
          let prefix = Constants.request_uri_prefix in
          if not (String.starts_with ~prefix request_uri) then login_redirect
          else
            let request_id =
              String.sub request_uri (String.length prefix)
                (String.length request_uri - String.length prefix)
            in
            match%lwt Queries.get_par_request ctx.db request_id with
            | None ->
                login_redirect
            | Some req_record -> (
                if req_record.client_id <> client_id then login_redirect
                else
                  let req =
                    Yojson.Safe.from_string req_record.request_data
                    |> par_request_of_yojson
                    |> Result.map_error (fun _ ->
                        Errors.internal_error ~msg:"failed to parse par request"
                          () )
                    |> Result.get_ok
                  in
                  let%lwt metadata =
                    try%lwt Client.fetch_client_metadata client_id
                    with _ ->
                      Errors.internal_error
                        ~msg:"failed to fetch client metadata" ()
                  in
                  let code =
                    "cod-"
                    ^ Uuidm.to_string
                        (Uuidm.v4_gen (Random.State.make_self_init ()) ())
                  in
                  let expires_at =
                    Util.Time.now_ms () + Constants.code_expiry_ms
                  in
                  let%lwt () =
                    Queries.insert_auth_code ctx.db
                      { code
                      ; request_id
                      ; authorized_by= None
                      ; authorized_at= None
                      ; authorized_ip= None
                      ; authorized_user_agent= None
                      ; expires_at
                      ; used= false }
                  in
                  match%lwt Session.Raw.get_session ctx.req with
                  | None ->
                      login_redirect
                  | Some session when session.logged_in_dids = [] ->
                      login_redirect
                  | Some {current_did; logged_in_dids; _} -> (
                      let%lwt did =
                        match req.login_hint with
                        | Some hint when List.mem hint logged_in_dids ->
                            let%lwt () =
                              if Some hint <> current_did then
                                Session.Raw.set_current_did ctx.req hint
                              else Lwt.return_unit
                            in
                            Lwt.return_some hint
                        | _ ->
                            Lwt.return current_did
                      in
                      match did with
                      | None ->
                          login_redirect
                      | Some _ ->
                          (* parse and resolve permission sets for display *)
                          let raw_scopes = String.split_on_char ' ' req.scope in
                          let parsed_scopes =
                            Oauth.Scopes.parse_scopes req.scope
                          in
                          let%lwt permission_sets =
                            Lwt_list.filter_map_p
                              (fun scope ->
                                match scope with
                                | Oauth.Scopes.Include inc -> (
                                  match%lwt
                                    Lexicon_resolver.resolve inc.nsid
                                  with
                                  | Error _ ->
                                      Lwt.return_none
                                  | Ok ps ->
                                      let expanded =
                                        Oauth.Scopes.expand_include_scope inc ps
                                      in
                                      Lwt.return_some
                                        { Frontend.OauthAuthorizePage.nsid=
                                            inc.nsid
                                        ; title= ps.title
                                        ; detail= ps.detail
                                        ; expanded_scopes= expanded } )
                                | _ ->
                                    Lwt.return_none )
                              parsed_scopes
                          in
                          (* separate include and space scopes from regular scopes for display *)
                          let scopes =
                            List.filter
                              (fun s ->
                                (not (String.starts_with ~prefix:"include:" s))
                                &&
                                match Oauth.Scopes.parse_scope s with
                                | Some (Space _) ->
                                    false
                                | _ ->
                                    true )
                              raw_scopes
                          in
                          (* including those granted by permission sets *)
                          let%lwt spaces =
                            raw_scopes
                            @ List.concat_map
                                (fun (ps :
                                       Frontend.OauthAuthorizePage
                                       .permission_set_display ) ->
                                  ps.expanded_scopes )
                                permission_sets
                            |> Oauth.Scopes.of_list
                            |> List.filter_map (function
                              | Oauth.Scopes.Space perm ->
                                  Some perm
                              | _ ->
                                  None )
                            |> List.sort_uniq compare
                            |> Lwt_list.map_p display_space
                          in
                          let csrf_token = Dream.csrf_token ctx.req in
                          let client_id_uri =
                            Option.map Uri.of_string metadata.client_id
                          in
                          let host, path =
                            match client_id_uri with
                            | None ->
                                ("unknown", "/")
                            | Some uri ->
                                ( Uri.host_with_default uri ~default:"unknown"
                                , Uri.path uri )
                          in
                          let client_url = (host, path) in
                          let {client_name; logo_uri; _} = metadata in
                          let%lwt current_user, logged_in_users =
                            Session.list_logged_in_actors ctx.req ctx.db
                          in
                          let current_user =
                            Option.value current_user
                              ~default:(List.hd logged_in_users)
                          in
                          Util.Html.render_page ~title:("Authorizing " ^ host)
                            (module Frontend.OauthAuthorizePage)
                            ~props:
                              { client_url
                              ; client_name
                              ; logo_uri
                              ; logged_in_users
                              ; current_user
                              ; scopes
                              ; permission_sets
                              ; spaces
                              ; code
                              ; request_uri
                              ; csrf_token } ) ) ) )

let post_handler =
  Xrpc.handler (fun ctx ->
      match%lwt Dream.form ctx.req with
      | `Ok fields -> (
          let action = List.assoc_opt "action" fields in
          let code = List.assoc_opt "code" fields in
          let request_uri = List.assoc_opt "request_uri" fields in
          let did = List.assoc_opt "did" fields in
          match (action, code, request_uri, did) with
          | Some action, Some code, Some request_uri, Some did -> (
              let prefix = Constants.request_uri_prefix in
              let request_id =
                String.sub request_uri (String.length prefix)
                  (String.length request_uri - String.length prefix)
              in
              let%lwt req_record = Queries.get_par_request ctx.db request_id in
              if req_record = None then
                Errors.invalid_request "request not found"
              else
                let req_record = Option.get req_record in
                match
                  Yojson.Safe.from_string req_record.request_data
                  |> par_request_of_yojson
                with
                | Error _ ->
                    Errors.invalid_request "invalid par request"
                | Ok req ->
                    if action = "allow" then
                      let%lwt is_logged_in = Session.is_logged_in ctx.req did in
                      if is_logged_in then
                        let%lwt code_record =
                          Queries.get_auth_code ctx.db code
                        in
                        match code_record with
                        | None ->
                            Errors.invalid_request "invalid code"
                        | Some code_rec -> (
                            if code_rec.used then
                              Errors.invalid_request "code already used"
                            else if Util.Time.now_ms () > code_rec.expires_at
                            then Errors.invalid_request "code expired"
                            else if code_rec.request_id <> request_id then
                              Errors.invalid_request "code not for this request"
                            else
                              let redirect () =
                                consent_response ctx.req
                                  ~hop:
                                    (redirect_hop
                                       [ ("request_uri", request_uri)
                                       ; ("code", code) ] )
                                  (oauth_redirect_url req.redirect_uri
                                     req.response_mode (code_params req code) )
                              in
                              match code_rec.authorized_by with
                              | Some authorized_did when authorized_did = did ->
                                  redirect ()
                              | Some _ ->
                                  Errors.invalid_request
                                    "code already authorized"
                              | None ->
                                  let ip = Util.request_ip ctx.req in
                                  let user_agent =
                                    Dream.header ctx.req "User-Agent"
                                  in
                                  let%lwt () =
                                    Queries.activate_auth_code ctx.db code did
                                      ~ip ~user_agent
                                  in
                                  redirect () )
                      else
                        Uri.make ~path:"/account/login"
                          ~query:
                            [ ("client_id", [req_record.client_id])
                            ; ("request_uri", [request_uri]) ]
                          ()
                        |> Uri.to_string
                        |> fun url -> consent_response ctx.req ~hop:url url
                    else
                      consent_response ctx.req
                        ~hop:
                          (redirect_hop
                             [ ("request_uri", request_uri)
                             ; ("error", "access_denied") ] )
                        (oauth_redirect_url req.redirect_uri req.response_mode
                           (denied_params req) ) )
          | _ ->
              Errors.invalid_request "invalid request" )
      | _ ->
          Errors.invalid_request "invalid request" )

(* where the consent page's script sends the browser after the consent post;
   303s to the client (see consent_response). the destination is rebuilt from
   the stored request and an already-authorized code, never taken from the
   query, so this can't be used as an open redirect. *)
let redirect_handler =
  Xrpc.handler (fun ctx ->
      let prefix = Constants.request_uri_prefix in
      match Dream.query ctx.req "request_uri" with
      | Some request_uri when String.starts_with ~prefix request_uri -> (
          let request_id =
            String.sub request_uri (String.length prefix)
              (String.length request_uri - String.length prefix)
          in
          match%lwt Queries.get_par_request ctx.db request_id with
          | None ->
              Errors.invalid_request "request not found"
          | Some req_record -> (
            match
              Yojson.Safe.from_string req_record.request_data
              |> par_request_of_yojson
            with
            | Error _ ->
                Errors.invalid_request "invalid par request"
            | Ok req -> (
              match
                (Dream.query ctx.req "code", Dream.query ctx.req "error")
              with
              | Some code, None -> (
                match%lwt Queries.get_auth_code ctx.db code with
                | Some code_rec
                  when code_rec.request_id = request_id
                       && Option.is_some code_rec.authorized_by
                       && Util.Time.now_ms () <= code_rec.expires_at ->
                    oauth_redirect ctx.req req.redirect_uri req.response_mode
                      (code_params req code)
                | _ ->
                    Errors.invalid_request "invalid code" )
              | None, Some "access_denied" ->
                  oauth_redirect ctx.req req.redirect_uri req.response_mode
                    (denied_params req)
              | _ ->
                  Errors.invalid_request "invalid request" ) ) )
      | _ ->
          Errors.invalid_request "invalid request" )
