open Lexicons.Com.Atproto.Memberspace.PutMembers.Main
module Common = Space_.Common

let handler =
  Common.handler (fun ctx ->
      let%lwt {space; members} = Xrpc.parse_body ctx.req input_of_yojson in
      let space = Common.parse_space space in
      let did = Common.assert_authority ctx space (ManageSpace Update) in
      Common.check_member_dids
        (List.map
           (fun ({did; _} : Lexicons.Com.Atproto.Memberspace.Defs.member) -> did)
           members ) ;
      Common.consume_rate_limits ~did
        ~points:(Int.max 1 (2 * List.length members)) ;
      let members =
        List.map
          (fun ({did; read; write} :
                 Lexicons.Com.Atproto.Memberspace.Defs.member ) :
               (string * Space.Policy.access) -> (did, {read; write}) )
          members
      in
      let%lwt () =
        Common.change_settings ctx space ~did (fun tx ->
            Space.Settings.put_members tx space members )
      in
      Dream.empty `OK )
