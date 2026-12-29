open Lexicons.Com.Atproto.Server.CreateSession.Main

let consume_points = 1

let refuse_login () = Errors.invalid_request "invalid credentials"

let complete_login (actor : Data_store.Types.actor) db =
  let access_jwt, refresh_jwt = Jwt.generate_jwt actor.did in
  (* the password can have been changed since it was checked *)
  let%lwt is_right = Auth.is_up_to_date actor db in
  if not is_right then refuse_login () ;
  let active, status =
    match actor.deactivated_at with
    | None ->
        (Some true, None)
    | Some _ ->
        (Some false, Some "deactivated")
  in
  Dream.json @@ Yojson.Safe.to_string
  @@ output_to_yojson
       { access_jwt
       ; refresh_jwt
       ; handle= actor.handle
       ; did= actor.did
       ; email= Some actor.email
       ; email_confirmed= Some (Option.is_some actor.email_confirmed_at)
       ; email_auth_factor=
           Some (actor.email_2fa_enabled = 1 || actor.totp_verified_at <> None)
       ; active
       ; status
       ; did_doc= None }

let handler =
  Xrpc.handler (fun {req; db; _} ->
      let%lwt {identifier; password; auth_factor_token; _} =
        Xrpc.parse_body req input_of_yojson
      in
      (* apply rate limits after parsing body so we can create key from identifier *)
      let key =
        String.lowercase_ascii (Util.trim identifier)
        ^ "-" ^ Util.request_network req
      in
      let _ =
        Xrpc.consume_route_rate_limit ~name:"repo-write-hour"
          ~duration_ms:Util.Time.day ~max_points:300 ~key ~consume_points
      in
      let _ =
        Xrpc.consume_route_rate_limit ~name:"repo-write-day"
          ~duration_ms:(5 * Util.Time.minute) ~max_points:30 ~key
          ~consume_points
      in
      match%lwt
        Lwt_result.catch
        @@ fun () -> Data_store.try_login ~id:identifier ~password db
      with
      | Ok (Some actor) -> (
          let%lwt is_2fa_enabled =
            Two_factor.is_2fa_enabled ~did:actor.did db
          in
          if not is_2fa_enabled then complete_login actor db
          else
            match auth_factor_token with
            | Some token when token <> "" -> (
              match%lwt
                Two_factor.verify_code ~did:actor.did ~code:token db
              with
              | Ok () ->
                  complete_login actor db
              | Error msg ->
                  Errors.auth_required ~name:"InvalidToken" msg )
            | _ ->
                (* no token provided, need to request 2FA *)
                let%lwt methods =
                  Two_factor.get_available_methods ~did:actor.did db
                in
                (* only send code to email if email is the only method *)
                let%lwt () =
                  if
                    methods.email && (not methods.totp)
                    && not methods.security_key
                  then
                    let%lwt session_token =
                      Two_factor.create_pending_session ~did:actor.did db
                    in
                    let%lwt () =
                      Two_factor.send_email_code ~session_token ~actor db
                    in
                    Lwt.return ()
                  else Lwt.return ()
                in
                Errors.auth_required ~name:"AuthFactorTokenRequired"
                  "Two-factor authentication required" )
      | Ok _ ->
          refuse_login ()
      | Error e ->
          Errors.(log_exn e ; exn_to_response e) )
