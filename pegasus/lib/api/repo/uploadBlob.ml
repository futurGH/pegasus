open Lexicons.Com.Atproto.Repo.UploadBlob.Main

let handler =
  Xrpc.handler ~auth:AuthorizationOrServiceAuth ~allow_deactivated:true
    (fun ctx ->
      let did = Auth.get_authed_did_exn ctx.auth in
      let assert_allowed mime = Auth.assert_blob_scope ctx.auth ~mime in
      let given_type = Dream.header ctx.req "Content-Type" in
      Option.iter assert_allowed given_type ;
      Blob_store.with_new_file ~did
      @@ fun file ->
      let%lwt () =
        Incoming_file.receive ctx.req file ~what:"file" ~owner:did
          ~app:(Auth.Verifiers.find_app ctx.req ctx.auth)
          ~max_size:Env.blob_upload_limit
      in
      let%lwt () = Auth.assert_sender_unchanged ctx.req in
      let%lwt mime_type =
        match given_type with
        | Some mime ->
            Lwt.return mime
        | None ->
            let%lwt start = Util.Temp_file.read_at file 0 in
            let mime = Util.Mime_sniff.sniff start in
            assert_allowed mime ; Lwt.return mime
      in
      let cid = Cid.of_sha256 Raw (Util.Temp_file.sha256 file) in
      let size = Int64.of_int file.size in
      let%lwt user_db = User_store.connect did in
      let%lwt () =
        User_store.store_blob ~is_new_upload:true user_db cid mime_type file
      in
      Dream.json @@ Yojson.Safe.to_string
      @@ output_to_yojson
           { blob=
               {type'= "blob"; ref= cid; mime_type; size}
               |> Mist.Blob_ref.typed_json_ref_to_yojson
               |> Hermes.blob_of_yojson |> Result.get_ok } )
