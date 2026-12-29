open Lexicons.Com.Atproto.Space.CreateSpace.Main

let handler =
  Common.handler ~rate_limits:(Common.rate_limits 3) (fun ctx ->
      let%lwt {space_type; skey; policy} =
        Xrpc.parse_body ctx.req input_of_yojson
      in
      let did = Auth.get_authed_did_exn ctx.auth in
      if not (Util.Syntax.is_nsid space_type) then
        Errors.invalid_request "invalid spaceType" ;
      let skey =
        match skey with
        | Some skey when not (Util.Syntax.is_record_key skey) ->
            Errors.invalid_request "invalid skey"
        | Some skey ->
            skey
        | None ->
            Mist.Tid.now ()
      in
      let space : Util.Space_uri.space = {authority= did; space_type; skey} in
      Common.assert_scope ctx space (ManageSpace Create) ;
      let policy = Space.Policy.normalize (policy_to_yojson policy) in
      let%lwt () =
        Common.transact ctx ~did (fun tx ->
            Space.Store.create_space tx space ~policy )
      in
      Common.request_kem_key ctx ~did ;
      Common.respond
        (output_to_yojson {space= Util.Space_uri.space_to_string space}) )
