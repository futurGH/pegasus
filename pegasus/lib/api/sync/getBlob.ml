open Lexicons.Com.Atproto.Sync.GetBlob.Main

(* the same headers as the reference pds *)
let headers_for ~cid ~mimetype =
  [ ("Content-Type", Blob_store.content_type mimetype)
  ; ("X-Content-Type-Options", "nosniff")
  ; ( "Content-Disposition"
    , Printf.sprintf {|attachment; filename="%s"|} (Cid.to_string cid) )
  ; ("Content-Security-Policy", "default-src 'none'; sandbox") ]

let handler =
  Xrpc.handler (fun ctx ->
      let {did; cid} = Xrpc.parse_query ctx.req params_of_yojson in
      let cid_parsed =
        match Cid.of_string cid with
        | Ok cid ->
            cid
        | Error _ ->
            Errors.invalid_request "invalid cid"
      in
      let%lwt {db; _} = Repository.load did ~ensure_active:true in
      let%lwt blob_meta = User_store.get_public_blob_metadata db cid_parsed in
      match blob_meta with
      | None ->
          Errors.invalid_request ~name:"BlobNotFound" "blob not found"
      | Some {storage; _} -> (
          let cdn_url =
            match storage with
            | Blob_store.S3 ->
                Blob_store.cdn_redirect_url ~did ~cid:cid_parsed
            | Local | S3_private _ ->
                None
          in
          match cdn_url with
          | Some url ->
              (* redirect to CDN *)
              Lwt.return
              @@ Dream.response ~status:`Found ~headers:[("Location", url)] ""
          | None -> (
            (* no CDN, serve it ourselves *)
            match%lwt
              User_store.open_blob db cid_parsed
            with
            | Some {mimetype; contents; _} ->
                Util.Http.send_contents contents
                  ~what:(User_store.describe_blob db cid_parsed)
                  ~headers:(headers_for ~cid:cid_parsed ~mimetype)
            | None ->
                Errors.internal_error ~msg:"blob data not found" () ) ) )
