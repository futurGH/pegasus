open Lexicons.Com.Atproto.Space.DeleteSpace.Main

let handler =
  Common.handler ~rate_limits:(Common.rate_limits 1) (fun ctx ->
      let%lwt {space} = Xrpc.parse_body ctx.req input_of_yojson in
      let space = Common.parse_space space in
      let did = Common.assert_authority ctx space (ManageSpace Delete) in
      (* it's fine if it was deleted before *)
      let%lwt (_ : bool) =
        Common.transact ctx ~did (fun tx -> Space.Store.delete_space tx space)
      in
      Dream.empty `OK )
