open Lexicons.Com.Atproto.Memberspace.ListMembers.Main
module Common = Space_.Common

let handler =
  Common.handler ~allow_deactivated:true (fun ctx ->
      let {space; limit; cursor} = Xrpc.parse_query ctx.req params_of_yojson in
      let space = Common.parse_space space in
      let did = Common.assert_authority ctx space ReadOwnRepo in
      let limit = Common.parse_limit ~default:100 ~max:1000 limit in
      let cursor =
        Common.parse_cursor
          (fun did -> if Util.Syntax.is_did did then Some did else None)
          cursor
      in
      let%lwt store = User_store.connect did in
      let%lwt members =
        Space.Store.read store (fun conn ->
            let%lwt _ = Space.Settings.get_policy_with_members conn space in
            Space.Store.list_members ?cursor conn space ~limit:(limit + 1) )
      in
      let page =
        List.take limit members
        |> List.map
             (fun
               (did, ({read; write} : Space.Policy.access))
               :
               Lexicons.Com.Atproto.Memberspace.Defs.member
             -> {did; read; write} )
      in
      let cursor =
        if List.length members <= limit then None
        else
          Mist.Util.last page
          |> Option.map
               (fun ({did; _} : Lexicons.Com.Atproto.Memberspace.Defs.member) ->
                 did )
      in
      Common.respond (output_to_yojson {cursor; members= page}) )
