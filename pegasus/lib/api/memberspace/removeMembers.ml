open Lexicons.Com.Atproto.Memberspace.RemoveMembers.Main
module Common = Space_.Common

let handler =
  Common.handler (fun ctx ->
      let%lwt {space; dids} = Xrpc.parse_body ctx.req input_of_yojson in
      let space = Common.parse_space space in
      let did = Common.assert_authority ctx space (ManageSpace Update) in
      Common.check_member_dids dids ;
      Common.consume_rate_limits ~did ~points:(Int.max 1 (List.length dids)) ;
      let%lwt () =
        Common.change_settings ctx space ~did (fun tx ->
            Space.Settings.remove_members tx space dids )
      in
      Dream.empty `OK )
