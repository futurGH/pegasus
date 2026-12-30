open Oauth
module Oauth_token = Oauth.Token

(* the error that makes apps sign out *)
let refuse description = Errors.oauth "invalid_grant" description

(* checks that the request is from the app that it's said to be from *)
let authenticate (ctx : Xrpc.context) (req : Types.token_request) ~known =
  Client_auth.authenticate ctx.db known ~client_id:req.client_id
    ~assertion_type:req.client_assertion_type ~assertion:req.client_assertion ()

(* only the app that the code is for may use it up, which can be done once *)
let authenticate_for_code (ctx : Xrpc.context) (req : Types.token_request) code
    =
  let%lwt request =
    match%lwt Queries.get_auth_code ctx.db code with
    | Some {request_id; used= false; _} ->
        Queries.get_par_request ctx.db request_id
    | _ ->
        Lwt.return_none
  in
  match request with
  | Some {client_id; client_auth; _} when client_id = req.client_id ->
      let known = Client_auth.known_of_column client_auth in
      let%lwt client_auth = authenticate ctx req ~known in
      if Client_auth.continues ~known client_auth then Lwt.return client_auth
      else refuse "the client has to use the same key as in its request"
  | _ ->
      refuse "invalid code"

let post_handler =
  Xrpc.handler ~auth:DPoP (fun ctx ->
      let%lwt req = Xrpc.parse_body ctx.req Types.token_request_of_yojson in
      let proof = Auth.get_dpop_proof_exn ctx.auth in
      let ip = Util.request_ip ctx.req in
      let user_agent = Dream.header ctx.req "User-Agent" in
      match req.grant_type with
      | "authorization_code" -> (
        match req.code with
        | None ->
            Errors.invalid_request "code required"
        | Some code -> (
            let%lwt client_auth = authenticate_for_code ctx req code in
            let%lwt code_record = Queries.consume_auth_code ctx.db code in
            match code_record with
            | None ->
                Errors.invalid_request "invalid code"
            | Some code_rec -> (
                if Util.Time.now_ms () > code_rec.expires_at then
                  Errors.invalid_request "code expired"
                else
                  match (code_rec.authorized_by, code_rec.scope) with
                  | None, _ | _, None ->
                      Errors.invalid_request "code not authorized"
                  | Some did, Some scope -> (
                      let%lwt par_req =
                        Queries.get_par_request ctx.db code_rec.request_id
                      in
                      match par_req with
                      | None ->
                          Errors.internal_error ~msg:"request not found" ()
                      | Some par_record -> (
                        match
                          Yojson.Safe.from_string par_record.request_data
                          |> Types.par_request_of_yojson
                        with
                        | Error _ ->
                            Errors.invalid_request
                              "stored par request formatted incorrectly"
                        | Ok orig_req ->
                            ( match req.redirect_uri with
                            | None ->
                                Errors.invalid_request "redirect_uri required"
                            | Some uri when uri <> orig_req.redirect_uri ->
                                Errors.invalid_request "redirect_uri mismatch"
                            | _ ->
                                () ) ;
                            ( match req.code_verifier with
                            | None ->
                                Errors.invalid_request "code_verifier required"
                            | Some verifier ->
                                let computed =
                                  Digestif.SHA256.digest_string verifier
                                  |> Digestif.SHA256.to_raw_string
                                  |> Base64.(
                                       encode_exn ~pad:false
                                         ~alphabet:uri_safe_alphabet )
                                in
                                if orig_req.code_challenge <> computed then
                                  Errors.invalid_request "invalid code_verifier"
                            ) ;
                            ( match par_record.dpop_jkt with
                            | Some stored when stored <> proof.jkt ->
                                Errors.invalid_request "DPoP key mismatch"
                            | _ ->
                                () ) ;
                            let now_ms = Util.Time.now_ms () in
                            let now_sec = now_ms / 1000 in
                            let scope =
                              Scopes.of_string scope |> Scopes.resolve_self ~did
                              |> Scopes.scopes_to_string
                            in
                            let session_id = Oauth_token.next_token_id "ses-" in
                            let access_token, refresh_token =
                              Oauth_token.generate_tokens ~did ~session_id
                                ~jkt:proof.jkt ~now:now_sec ()
                            in
                            let auth_ip =
                              Option.value code_rec.authorized_ip ~default:ip
                            in
                            let auth_user_agent =
                              match code_rec.authorized_user_agent with
                              | Some ua ->
                                  Some ua
                              | None ->
                                  user_agent
                            in
                            let%lwt is_still_signed_in =
                              Queries.insert_oauth_token_for_code ctx.db ~code
                                { session_id
                                ; refresh_token= refresh_token.token
                                ; client_id= req.client_id
                                ; did
                                ; dpop_jkt= proof.jkt
                                ; client_auth=
                                    Some (Client_auth.to_string client_auth)
                                ; scope
                                ; created_at= now_ms
                                ; last_refreshed_at= now_ms
                                ; session_expires_at=
                                    Oauth_token.session_expires_at_ms now_ms
                                ; expires_at= access_token.expires_at
                                ; last_ip= auth_ip
                                ; last_user_agent= auth_user_agent }
                            in
                            if not is_still_signed_in then refuse "invalid code" ;
                            let nonce = Dpop.next_nonce () in
                            Dream.json
                              ~headers:
                                [ ("DPoP-Nonce", nonce)
                                ; ("Cache-Control", "no-store") ]
                            @@ Yojson.Safe.to_string
                            @@ `Assoc
                                 [ ("access_token", `String access_token.token)
                                 ; ("token_type", `String "DPoP")
                                 ; ("refresh_token", `String refresh_token.token)
                                 ; ("expires_in", `Int access_token.expires_in)
                                 ; ("scope", `String scope)
                                 ; ("sub", `String did) ] ) ) ) ) )
      | "refresh_token" -> (
        match req.refresh_token with
        | None ->
            Errors.invalid_request "refresh_token required"
        | Some refresh_token -> (
          match Oauth_token.verify_refresh_token refresh_token with
          | Error Oauth_token.Expired ->
              refuse "expired refresh token"
          | Error (Oauth_token.Invalid _) ->
              refuse "invalid refresh token"
          | Ok verified_refresh -> (
              let%lwt account =
                Auth.find_account ~did:verified_refresh.sub ctx.db
              in
              if Option.is_none account then
                refuse "refresh token has been revoked" ;
              let%lwt token_record =
                Queries.get_oauth_token_by_refresh ctx.db refresh_token
              in
              match token_record with
              | None ->
                  refuse "refresh token has been revoked"
              | Some session ->
                  if session.client_id <> req.client_id then
                    Errors.invalid_request "client_id mismatch"
                  else if session.dpop_jkt <> proof.jkt then
                    Errors.invalid_request "DPoP key mismatch"
                  else if verified_refresh.sub <> session.did then
                    Errors.invalid_request "refresh token subject mismatch"
                  else if Util.Time.now_ms () >= session.session_expires_at then
                    refuse "session expired"
                  else
                    let known =
                      Client_auth.known_of_column session.client_auth
                    in
                    let%lwt client_auth = authenticate ctx req ~known in
                    let%lwt () =
                      if Client_auth.continues ~known client_auth then
                        Lwt.return_unit
                      else
                        let%lwt () =
                          Queries.delete_oauth_token_by_refresh ctx.db
                            refresh_token
                        in
                        refuse
                          "the client has to use the same key for as long as a \
                           session lasts"
                    in
                    let access_token, new_refresh =
                      Oauth_token.generate_tokens ~did:session.did
                        ~session_id:session.session_id ~jkt:proof.jkt ()
                    in
                    let%lwt is_refreshed =
                      Queries.update_oauth_token ctx.db
                        ~old_refresh_token:refresh_token
                        ~new_refresh_token:new_refresh.token
                        ~client_auth:(Client_auth.to_string client_auth)
                        ~expires_at:access_token.expires_at
                    in
                    (* recognizing the app can take a while *)
                    if not is_refreshed then
                      refuse "refresh token has been revoked" ;
                    Dream.json ~headers:[("Cache-Control", "no-store")]
                    @@ Yojson.Safe.to_string
                    @@ `Assoc
                         [ ("access_token", `String access_token.token)
                         ; ("token_type", `String "DPoP")
                         ; ("refresh_token", `String new_refresh.token)
                         ; ("expires_in", `Int access_token.expires_in)
                         ; ("scope", `String session.scope)
                         ; ("sub", `String session.did) ] ) ) )
      | _ ->
          Errors.invalid_request ("unsupported grant_type: " ^ req.grant_type) )
