open Lexicons.Com.Atproto.Space.GetRepo.Main
module Archive = Space.Archive

(* the archive only ends the way it should if the reader gets all of it, so whoever
   gets a part of it can tell, also without looking at how the response ended *)
let stream reader archive response =
  try%lwt
    Util.Contents.gather archive
    |> Lwt_seq.iter_s (fun chunk ->
        Archive.send reader ~size:(Bytes.length chunk) (fun () ->
            let%lwt () = Dream.write response (Bytes.unsafe_to_string chunk) in
            Dream.flush response ) )
  with Archive.Ended reason ->
    Log.info (fun log -> log "stopped sending a space repo: %s" reason) ;
    Lwt.fail Util.Http.Incomplete_response

let handler =
  Common.read_handler (fun ctx ->
      let {space; repo} : params = Xrpc.parse_query ctx.req params_of_yojson in
      let space = Common.parse_space space in
      let mac = Macs.parse_request ctx Commit in
      Common.with_repo ctx space ~repo (fun store ->
          let export state records =
            let%lwt mac = Macs.prepare ctx mac ~repo in
            let commit = Macs.commit_of_repo space ~repo state in
            Lwt.return
              ( ("Content-Type", Archive.content_type)
                :: Macs.commit_headers mac commit
              , Archive.write commit records )
          in
          match%lwt Archive.read_small store space with
          | None ->
              Common.repo_not_found repo
          | Some (state, Some records) ->
              let%lwt headers, archive =
                export state (Lwt_seq.of_list records)
              in
              let%lwt chunks = Lwt_seq.to_list archive in
              Dream.respond ~headers
                (Bytes.unsafe_to_string (Bytes.concat Bytes.empty chunks))
          | Some (_, None) -> (
            match%lwt
              Archive.open_large store space
                ?address:(Common.reader_address ctx) ~check_access:(fun () ->
                  Common.assert_can_still_read ctx space ~repo )
            with
            | None ->
                Common.repo_not_found repo
            | Some {reader; repo= state; records; close} -> (
              match%lwt export state records with
              | headers, archive ->
                  Util.Http.stream ~headers (fun response ->
                      Lwt.finalize
                        (fun () -> stream reader archive response)
                        close )
              | exception exn ->
                  let%lwt () = close () in
                  Lwt.reraise exn ) ) ) )
