open Lexicons.Com.Atproto.Space.RemoveWriter.Main
module Store = Space.Store

(* free, since taking something away always has to be possible *)
let handler =
  Common.handler (fun ctx ->
      let%lwt {space; repo} = Xrpc.parse_body ctx.req input_of_yojson in
      let space = Common.parse_space space in
      let did = Common.assert_authority ctx space (ManageSpace Update) in
      Common.check_did repo ;
      let%lwt () =
        Common.transact ctx ~did (fun tx ->
            match%lwt Store.get_space tx.conn space with
            | Some (Active _) ->
                Store.remove_writers tx space [repo]
            | Some (Deleted _) | None ->
                Store.space_not_found () )
      in
      Dream.empty `OK )
