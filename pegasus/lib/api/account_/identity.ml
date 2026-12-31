(* what the owner of a did:web account has to put in its document *)
let did_web_keys_json (actor : Data_store.Types.actor) =
  let method_ fragment privkey : Id_resolver.Did.Document.verification_method =
    let did_key = Plc.did_key_of_multikey privkey in
    { id= actor.did ^ "#" ^ fragment
    ; type'= "Multikey"
    ; controller= actor.did
    ; public_key_multibase=
        Some (Str.string_after did_key (String.length "did:key:")) }
  in
  let methods =
    method_ "atproto" actor.signing_key
    :: Option.to_list (Option.map (method_ Plc.kem_method) actor.kem_key)
  in
  `Assoc
    [ ( "verificationMethod"
      , `List
          (List.map Id_resolver.Did.Document.verification_method_to_yojson
             methods ) ) ]
  |> Yojson.Safe.pretty_to_string

let get_handler =
  Xrpc.handler (fun ctx ->
      match%lwt Session.Raw.get_current_did ctx.req with
      | None ->
          Dream.redirect ctx.req "/account/login"
      | Some did -> (
          let%lwt current_user, logged_in_users =
            Session.list_logged_in_actors ctx.req ctx.db
          in
          match%lwt Data_store.get_actor_by_identifier did ctx.db with
          | None ->
              Dream.redirect ctx.req "/account/login"
          | Some actor ->
              let current_user =
                Option.value
                  ~default:
                    {did= actor.did; handle= actor.handle; avatar_data_uri= None}
                  current_user
              in
              let csrf_token = Dream.csrf_token ctx.req in
              let is_plc = String.starts_with ~prefix:"did:plc:" did in
              let%lwt credentials_json =
                if is_plc then
                  match%lwt Data_store.get_actor_by_identifier did ctx.db with
                  | Some {handle; signing_key; kem_key; _} ->
                      Lwt.return_some
                        ( Plc.get_recommended_credentials ~handle ~signing_key
                            ~kem_key ()
                        |> Plc.credentials_to_yojson
                        |> Yojson.Safe.pretty_to_string )
                  | None ->
                      Lwt.return_none
                else Lwt.return_none
              in
              Util.Html.render_page ~title:"Identity"
                (module Frontend.AccountIdentityPage)
                ~props:
                  { current_user
                  ; logged_in_users
                  ; csrf_token
                  ; is_plc
                  ; credentials_json
                  ; did_web_keys_json=
                      ( if String.starts_with ~prefix:"did:web:" did then
                          Some (did_web_keys_json actor)
                        else None )
                  ; error= None
                  ; success= None } ) )

(* submits what the owner put on the page. errors are for them *)
let submit ?endpoint ~did (credentials : Plc.credentials) db :
    (unit, Dream.status * string) Lwt_result.t =
  Plc.with_update_lock did
  @@ fun () ->
  match%lwt Plc.get_latest_operation ?endpoint did with
  | Error e ->
      Lwt.return_error (`Internal_Server_Error, "Failed to get audit log: " ^ e)
  | Ok {operation= {rotation_keys; _}; _}
    when not (Plc.can_sign_next ~rotation_keys) ->
      Lwt.return_error
        ( `Bad_Request
        , "Failed to submit operation. "
          ^ String.capitalize_ascii Plc.cannot_sign_next
          ^ "." )
  | Ok latest -> (
      let signed_op =
        Plc.sign_operation Env.rotation_key
          (Operation
             { type'= "plc_operation"
             ; rotation_keys= credentials.rotation_keys
             ; verification_methods= credentials.verification_methods
             ; also_known_as= credentials.also_known_as
             ; services= credentials.services
             ; prev= Some latest.cid } )
      in
      match%lwt Data_store.get_actor_by_identifier did db with
      | None ->
          Lwt.return_error (`Internal_Server_Error, "Actor not found")
      | Some actor -> (
        match
          Result.bind
            (Plc.validate_operation ~handle:actor.handle
               ~signing_key:actor.signing_key signed_op ) (fun () ->
              Plc.validate_kem_key ~kem_key:actor.kem_key
                ~published_methods:latest.operation.verification_methods
                signed_op )
        with
        | Error e when e = Plc.removes_kem_key ->
            (* it could have been published after they opened the page *)
            Lwt.return_error
              ( `Bad_Request
              , "Failed to submit operation. It leaves out the key for spaces \
                 (atproto_kem), which is now in your DID document and can't be \
                 removed. Reload this page to get the key back, then make your \
                 changes again." )
        | Error e ->
            Lwt.return_error
              ( `Bad_Request
              , "Failed to submit operation. " ^ String.capitalize_ascii e ^ "."
              )
        | Ok () -> (
          match%lwt
            Plc.submit_operation ?endpoint ~if_latest:latest.cid did signed_op
          with
          | Ok () ->
              Lwt.return_ok ()
          | Error ((409 | 412), _) ->
              Lwt.return_error
                ( `Conflict
                , "Failed to submit operation. Another operation was submitted \
                   to the PLC directory at the same time, and this one would \
                   replace it. Check the latest operation in the PLC directory \
                   before you try again." )
          | Error (_status, msg) ->
              Lwt.return_error
                ( `Bad_Request
                , "Failed to submit operation. The PLC directory returned an \
                   error: " ^ msg ) ) ) )

type post_response = {error: string option [@default None]}
[@@deriving yojson {strict= false}]

let post_handler =
  Xrpc.handler (fun ctx ->
      let%lwt form = Dream.form ctx.req in
      match%lwt Session.Raw.get_current_did ctx.req with
      | None ->
          Dream.json ~status:`Unauthorized
            (Yojson.Safe.to_string
               (post_response_to_yojson {error= Some "Not authenticated"}) )
      | Some did -> (
          if not (String.starts_with ~prefix:"did:plc:" did) then
            Dream.json ~status:`Bad_Request
              (Yojson.Safe.to_string
                 (post_response_to_yojson
                    {error= Some "Identity management is only for did:plc"} ) )
          else
            match Session.check_form ~did form with
            | `Wrong_page ->
                (* this page stays open, with what they wrote. its switcher has
                   this page's account selected, so they can't switch back here *)
                let%lwt current_user, logged_in =
                  Session.list_logged_in_actors ctx.req ctx.db
                in
                let%lwt other =
                  match Session.find_in_form "did" form with
                  | Some page_did when page_did <> did ->
                      Session.find_other_account ~logged_in page_did ctx.db
                      |> Lwt.map Option.some
                  | _ ->
                      Lwt.return_none
                in
                let error =
                  Session.describe_wrong_page ?other
                    ~action:(fun name -> "submit this operation for " ^ name)
                    ~rest:
                      " in another tab, then try again here. Reloading this \
                       page will lose your changes"
                    ?current:
                      (Option.map
                         (fun (user : Session.actor) -> user.handle)
                         current_user )
                    ()
                in
                Dream.json ~status:`Conflict
                  (Yojson.Safe.to_string
                     (post_response_to_yojson {error= Some error}) )
            | `Ok fields -> (
                let action = List.assoc_opt "action" fields in
                match action with
                | Some "submit" -> (
                    let credentials_str =
                      List.assoc_opt "credentials" fields
                      |> Option.value ~default:"{}"
                    in
                    match
                      Json_input.of_string credentials_str
                      |> Plc.credentials_of_yojson
                    with
                    | Error e ->
                        Dream.json ~status:`Bad_Request
                          (Yojson.Safe.to_string
                             (post_response_to_yojson
                                {error= Some ("Invalid JSON: " ^ e)} ) )
                    | Ok credentials -> (
                      match%lwt submit ~did credentials ctx.db with
                      | Ok () ->
                          let%lwt _ =
                            Sequencer.sequence_identity ctx.db ~did ()
                          in
                          let%lwt _ = Id_resolver.Did.resolve did in
                          Dream.json ~status:`OK
                            (Yojson.Safe.to_string
                               (post_response_to_yojson {error= None}) )
                      | Error (status, message) ->
                          Dream.json ~status
                            (Yojson.Safe.to_string
                               (post_response_to_yojson {error= Some message}) )
                      ) )
                | _ ->
                    Dream.json ~status:`Bad_Request
                      (Yojson.Safe.to_string
                         (post_response_to_yojson
                            {error= Some "Invalid action"} ) ) )
            | _ ->
                Dream.json ~status:`Bad_Request
                  (Yojson.Safe.to_string
                     (post_response_to_yojson
                        {error= Some "Invalid form submission"} ) ) ) )
