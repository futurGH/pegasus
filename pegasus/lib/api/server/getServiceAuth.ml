open Lexicons.Com.Atproto.Server.GetServiceAuth.Main

let handler =
  Xrpc.handler ~auth:Authorization ~allow_deactivated:true
    (fun {req; auth; db; _} ->
      let did = Auth.get_authed_did_exn auth in
      let aud, lxm =
        match (Dream.query req "aud", Dream.query req "lxm") with
        | Some aud, Some lxm ->
            if not (Util.Syntax.is_nsid lxm) then
              Errors.invalid_request "lxm must be a valid nsid" ;
            (aud, lxm)
        | Some aud, None ->
            (aud, "*")
        | _ ->
            Errors.invalid_request "missing aud"
      in
      Auth.assert_rpc_scope auth ~lxm ~aud ;
      if Auth.is_protected_method lxm then
        Errors.invalid_request
          ("cannot request a service auth token for protected method " ^ lxm) ;
      let%lwt signing_multikey =
        match%lwt Data_store.get_actor_by_identifier did db with
        (* all that one needs is a new server *)
        | Some {deactivated_at= Some _; _}
          when lxm <> Lexicons.Com.Atproto.Server.CreateAccount.Main.nsid ->
            Errors.invalid_request ~name:"AccountDeactivated"
              "account is deactivated"
        | Some {signing_key; _} ->
            Lwt.return signing_key
        | None ->
            Errors.internal_error ~msg:"actor not found" ()
      in
      let signing_key = Kleidos.parse_multikey_str signing_multikey in
      let token = Jwt.generate_service_jwt ~did ~aud ~lxm ~signing_key in
      Dream.json @@ Yojson.Safe.to_string @@ output_to_yojson {token} )
