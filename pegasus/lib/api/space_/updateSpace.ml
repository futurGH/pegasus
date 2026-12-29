open Lexicons.Com.Atproto.Space.UpdateSpace.Main

let handler =
  Common.handler ~rate_limits:(Common.rate_limits 2) (fun ctx ->
      let%lwt {space; policy} = Xrpc.parse_body ctx.req input_of_yojson in
      let space = Common.parse_space space in
      let did = Common.assert_authority ctx space (ManageSpace Update) in
      let policy = Space.Policy.normalize (policy_to_yojson policy) in
      let%lwt () =
        Common.transact ctx ~did (fun tx ->
            Space.Store.update_policy tx space ~policy )
      in
      Dream.empty `OK )
