open Lexicons.Com.Atproto.Space.UpdateSpace.Main

let handler =
  Common.handler (fun ctx ->
      let%lwt {space; policy} = Xrpc.parse_body ctx.req input_of_yojson in
      let space = Common.parse_space space in
      let did = Common.assert_authority ctx space (ManageSpace Update) in
      let policy = Space.Policy.of_input (policy_to_yojson policy) in
      let%lwt () =
        Common.change_settings ctx space ~did (fun tx ->
            Space.Settings.update tx space policy )
      in
      Dream.empty `OK )
