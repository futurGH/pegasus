open Lexicons.Com.Atproto.Sync.GetBlocks.Main

let handler =
  Xrpc.handler (fun ctx ->
      let {did; cids} = Xrpc.parse_query ctx.req params_of_yojson in
      let cids = List.sort_uniq Cid.compare (List.map Cid.as_cid cids) in
      (* a write can replace some of them before all are sent *)
      let%lwt repo, close = Repository.load_for_reading did in
      Car_response.respond ~did ~close (fun () ->
          (* the current commit is the CAR root, so it's always included *)
          let root, _ = Repository.commit_of repo in
          let cids = List.filter (fun cid -> not (Cid.equal cid root)) cids in
          match%lwt Repository.find_missing_blocks repo cids with
          | [] ->
              Lwt.return (Repository.blocks_car repo cids)
          | missing ->
              Errors.invalid_request ~name:"BlockNotFound"
                ( "missing the following blocks: "
                ^ String.concat ", " (List.map Cid.to_string missing) ) ) )
