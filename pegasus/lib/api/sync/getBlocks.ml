open Lexicons.Com.Atproto.Sync.GetBlocks.Main

let handler =
  Xrpc.handler (fun ctx ->
      let {did; cids} = Xrpc.parse_query ctx.req params_of_yojson in
      let cids = List.map Cid.as_cid cids in
      let ip = Util.request_ip ctx.req in
      (* a write can replace some of them before all are sent *)
      Car_response.respond ~did ~load:Repository.load_for_reading (fun repo ->
          (* the current commit is the CAR root, so it's always included *)
          let root, _ = Repository.commit_of repo in
          let others = Cid.Set.remove root (Cid.Set.of_list cids) in
          match%lwt
            Repository.find_missing_blocks repo (Cid.Set.elements others)
          with
          | [] ->
              Lwt.return
                (Repository.blocks_car repo ~ip (Cid.Set.elements others))
          | missing ->
              (* each once, in the order they were asked for *)
              let take (names, missing) cid =
                if Cid.Set.mem cid missing then
                  (Cid.to_string cid :: names, Cid.Set.remove cid missing)
                else (names, missing)
              in
              let names, _ =
                List.fold_left take ([], Cid.Set.of_list missing) cids
              in
              Errors.invalid_request ~name:"BlockNotFound"
                ( "missing the following blocks: "
                ^ String.concat ", " (List.rev names) ) ) )
