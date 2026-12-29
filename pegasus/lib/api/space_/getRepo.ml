open Lexicons.Com.Atproto.Space.GetRepo.Main
module Archive = Space.Archive

let chunk_size = 64 * 1024

(* calls [send] with larger chunks than the ones that the archive consists of *)
let send_chunks (archive : Star.stream) (send : string -> unit Lwt.t) =
  let buffer = Buffer.create (2 * chunk_size) in
  let send_buffer () =
    let chunk = Buffer.contents buffer in
    (* it could've grown a lot *)
    Buffer.reset buffer ; send chunk
  in
  let%lwt () =
    Lwt_seq.iter_s
      (fun bytes ->
        Buffer.add_bytes buffer bytes ;
        if Buffer.length buffer < chunk_size then Lwt.return_unit
        else send_buffer () )
      archive
  in
  send_buffer ()

(* the archive only ends the way it should if the reader gets all of it, so whoever
   gets a part of it can tell *)
let stream reader archive response =
  try%lwt
    send_chunks archive (fun chunk ->
        Archive.send reader ~size:(String.length chunk) (fun () ->
            let%lwt () = Dream.write response chunk in
            Dream.flush response ) )
  with Archive.Ended reason ->
    Log.info (fun log -> log "stopped sending a space repo: %s" reason) ;
    Lwt.return_unit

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
                ?address:(Common.reader_address ctx) ~check_account:(fun () ->
                  Repository.assert_active ~did:repo ctx.db )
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
