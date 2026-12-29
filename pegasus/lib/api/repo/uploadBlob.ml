open Lexicons.Com.Atproto.Repo.UploadBlob.Main

let handler =
  Xrpc.handler ~auth:AuthorizationOrServiceAuth ~allow_deactivated:true
    (fun ctx ->
      let did = Auth.get_authed_did_exn ctx.auth in
      Util.Http.allow_body ctx.req ~max_size:Env.blob_upload_limit ;
      let%lwt data = Util.Http.large_body ctx.req in
      let%lwt () = Auth.assert_sender_unchanged ctx.req in
      let mime_type =
        match Dream.header ctx.req "Content-Type" with
        | Some ct ->
            ct
        | None ->
            Util.Mime_sniff.sniff data
      in
      Auth.assert_blob_scope ctx.auth ~mime:mime_type ;
      let size = Int64.of_int @@ Bytes.length data in
      let cid = Cid.create Raw data in
      let%lwt user_db = User_store.connect did in
      let%lwt _ = User_store.put_blob user_db cid mime_type data in
      Dream.json @@ Yojson.Safe.to_string
      @@ output_to_yojson
           { blob=
               {type'= "blob"; ref= cid; mime_type; size}
               |> Mist.Blob_ref.typed_json_ref_to_yojson
               |> Hermes.blob_of_yojson |> Result.get_ok } )
