open Lexicons.Com.Atproto.Space.DeleteRecord.Main

let handler =
  Common.handler ~rate_limits:(Common.rate_limits 1) (fun ctx ->
      let%lwt {space; repo; collection; rkey} =
        Xrpc.parse_body ctx.req input_of_yojson
      in
      let space = Common.parse_space space in
      let did = Common.assert_own_repo ctx repo in
      Writes.check_collection collection ;
      Common.check_rkey rkey ;
      let%lwt () = Common.assert_writes ctx space [(Delete, collection)] in
      let%lwt () =
        Common.transact ctx ~did (fun tx ->
            match%lwt
              Space.Store.get_record_cid tx.conn space ~collection ~rkey
            with
            | None ->
                (* the same as if it was deleted just now *)
                Lwt.return_unit
            | Some _ ->
                Space.Store.apply_writes tx space [Delete {collection; rkey}]
                |> Lwt.map ignore )
      in
      Common.respond (output_to_yojson ()) )
