let handler =
  Xrpc.handler ~auth:Authorization ~allow_deactivated:true (fun {auth; db; _} ->
      Auth.assert_identity_scope auth ~attr:Oauth.Scopes.Any ;
      let did = Auth.get_authed_did_exn auth in
      let%lwt code =
        Auth_code.create ~purpose:Sign_plc_operation ~did ~ttl_ms:Util.Time.hour
          db
      in
      let%lwt {email; handle; _} =
        Data_store.get_actor_by_identifier did db |> Lwt.map Option.get
      in
      let%lwt () =
        Util.send_email_or_log ~recipients:[To email]
          ~subject:"Confirm PLC operation"
          ~body:(Emails.PlcOperation.make ~handle ~did ~code)
      in
      Dream.empty `OK )
