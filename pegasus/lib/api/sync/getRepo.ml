open Lexicons.Com.Atproto.Sync.GetRepo.Main

let handler =
  Xrpc.handler (fun ctx ->
      let {did; _} = Xrpc.parse_query ctx.req params_of_yojson in
      let%lwt user_db = User_store.connect_readonly did in
      (* it's only used for this download *)
      let close_db () = Caqti_lwt_unix.Pool.drain user_db.db in
      let%lwt car_stream =
        try%lwt
          let%lwt repo = Repository.load did ~ensure_active:true ~user_db in
          Repository.export_car repo
        with exn ->
          let%lwt () = close_db () in
          raise exn
      in
      Util.Http.stream
        ~headers:[("Content-Type", "application/vnd.ipld.car")]
        (fun res_stream ->
          let%lwt () =
            Lwt.finalize
              (fun () ->
                Lwt_seq.iter_s
                  (fun chunk -> Dream.write res_stream (Bytes.to_string chunk))
                  car_stream )
              close_db
          in
          Dream.close res_stream ) )
