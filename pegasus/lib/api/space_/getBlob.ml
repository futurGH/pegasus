open Lexicons.Com.Atproto.Space.GetBlob.Main

let handler =
  Common.read_handler (fun ctx ->
      let {space; repo; cid} : params =
        Xrpc.parse_query ctx.req params_of_yojson
      in
      let space = Common.parse_space space in
      let cid = Common.parse_cid cid in
      let not_found () =
        Errors.invalid_request ~name:"BlobNotFound" "blob not found"
      in
      (* others that the account uploaded aren't for those who can read this space *)
      match%lwt
        Common.with_repo ctx space ~repo (fun store ->
            if%lwt
              Space.Store.read store (fun conn ->
                  Space.Store.has_blob conn space cid )
            then Lwt.return_some store
            else Lwt.return_none )
      with
      | None ->
          not_found ()
      | Some store -> (
        (* always from here. a cdn would show it to everyone *)
        match%lwt
          User_store.get_blob store cid
        with
        | Some {mimetype; data; _} ->
            Dream.respond
              ~headers:(Sync.GetBlob.headers_for ~cid ~mimetype)
              (Bytes.to_string data)
        | None ->
            not_found () ) )
