open Lexicons.Com.Atproto.Sync.GetBlocks.Main

let handler =
  Xrpc.handler (fun ctx ->
      let {did; cids} = Xrpc.parse_query ctx.req params_of_yojson in
      let%lwt {db; commit; _} = Repository.load did ~ensure_active:true in
      let ((commit_cid, _) as commit) = Option.get commit in
      (* the current commit is the CAR root, so it's always included. a write can
         replace it before the others are read *)
      let commit_block = Repository.get_commit_block commit in
      let cids =
        List.map Cid.as_cid cids
        |> List.filter (fun cid -> not (Cid.equal cid commit_cid))
      in
      match%lwt User_store.get_repo_blocks db cids with
      | {blocks; missing= []} ->
          let blocks_stream =
            Repository.Block_map.entries blocks |> Lwt_seq.of_list
          in
          let car_stream =
            Lwt_seq.cons (commit_cid, commit_block) blocks_stream
            |> Car.blocks_to_stream commit_cid
          in
          Util.Http.stream
            ~headers:[("Content-Type", "application/vnd.ipld.car")]
            (fun res_stream ->
              Lwt_seq.iter_s
                (fun chunk -> Dream.write res_stream (Bytes.to_string chunk))
                car_stream )
      | {missing; _} ->
          let missing_cids =
            List.map Cid.to_string missing |> String.concat ", "
          in
          Errors.invalid_request ~name:"BlockNotFound"
            ("missing the following blocks: " ^ missing_cids) )
