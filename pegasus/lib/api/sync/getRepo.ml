open Lexicons.Com.Atproto.Sync.GetRepo.Main

let handler =
  Xrpc.handler (fun ctx ->
      let {did; _} = Xrpc.parse_query ctx.req params_of_yojson in
      let%lwt repo, close_repo = Repository.open_for_export did in
      let%lwt car_stream =
        try%lwt Repository.export_car repo
        with exn ->
          let%lwt () = close_repo () in
          raise exn
      in
      Util.Http.stream
        ~headers:[("Content-Type", "application/vnd.ipld.car")]
        (fun res_stream ->
          let%lwt () =
            Lwt.finalize
              (fun () ->
                try%lwt
                  Lwt_seq.iter_s
                    (fun chunk -> Dream.write res_stream (Bytes.to_string chunk))
                    car_stream
                with Repository.Commit_replaced ->
                  Log.info (fun log ->
                      log
                        "stopped sending the repo of %s, which was replaced \
                         meanwhile"
                        did ) ;
                  Lwt.fail Util.Http.Incomplete_response )
              close_repo
          in
          Dream.close res_stream ) )
