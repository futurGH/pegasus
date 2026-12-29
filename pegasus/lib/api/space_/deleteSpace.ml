open Lexicons.Com.Atproto.Space.DeleteSpace.Main

let handler =
  Common.handler (fun ctx ->
      let%lwt {space} = Xrpc.parse_body ctx.req input_of_yojson in
      let space = Common.parse_space space in
      let (_ : string) =
        Common.assert_authority ctx space (ManageSpace Delete)
      in
      let%lwt () = Space.Changes.delete_space space ctx.db in
      Dream.empty `OK )
