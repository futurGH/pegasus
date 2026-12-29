open Lexicons.Com.Atproto.Space.GetDelegationToken.Main

let handler =
  Common.handler ~cache_control:"no-store" (fun ctx ->
      let {space= uri} : params = Xrpc.parse_query ctx.req params_of_yojson in
      let space = Common.parse_space uri in
      let did = Auth.get_authed_did_exn ctx.auth in
      (* it's for everything in the space, not only the account's own repo *)
      Common.assert_scope ctx space ReadSpace ;
      match%lwt Data_store.get_actor_by_identifier did ctx.db with
      | None ->
          Errors.internal_error ~msg:"user not found" ()
      | Some {signing_key; _} -> (
          let signing_key = Kleidos.parse_multikey_str signing_key in
          match Space.Token.create_delegation ~did ~space:uri ~signing_key with
          | Ok token ->
              Common.respond (output_to_yojson {token})
          | Error reason ->
              Errors.invalid_request reason ) )
