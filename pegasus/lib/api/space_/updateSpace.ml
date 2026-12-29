open Lexicons.Com.Atproto.Space.UpdateSpace.Main

let handler =
  Common.handler ~rate_limits:(Common.rate_limits 2) (fun ctx ->
      let%lwt {space; policy} = Xrpc.parse_body ctx.req input_of_yojson in
      let space = Common.parse_space space in
      let did = Common.assert_authority ctx space (ManageSpace Update) in
      let policy = Space.Policy.of_input (policy_to_yojson policy) in
      let%lwt () =
        Common.change_settings ctx space ~did (fun tx ->
            let%lwt writes = Space.Settings.update tx space policy in
            (* a long list of members takes a while to publish or to take back. that has to
               be possible for any list, so there's a limit to what it costs *)
            Common.consume_rate_limits ~did
              ~points:(Int.min 1000 (List.length writes / 10)) ;
            Lwt.return writes )
      in
      Dream.empty `OK )
