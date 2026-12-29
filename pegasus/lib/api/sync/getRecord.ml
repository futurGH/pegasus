open Lexicons.Com.Atproto.Sync.GetRecord.Main

let handler =
  Xrpc.handler (fun ctx ->
      let {did; collection; rkey} = Xrpc.parse_query ctx.req params_of_yojson in
      let%lwt commit_cid, blocks =
        Repository.prove_record did (collection ^ "/" ^ rkey)
      in
      let car_stream =
        Lwt_seq.of_list blocks |> Car.blocks_to_stream commit_cid
      in
      Util.Http.stream
        ~headers:[("Content-Type", "application/vnd.ipld.car")]
        (fun res_stream ->
          Lwt_seq.iter_s
            (fun chunk -> Dream.write res_stream (Bytes.to_string chunk))
            car_stream ) )
