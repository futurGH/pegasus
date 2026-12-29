open Lexicons.Com.Atproto.Space.GetRepo.Main
module Archive = Space.Archive

let chunk_size = 64 * 1024

(* in seconds: how long the reader may take to make room for the next chunk, and to get
   the whole archive *)
let max_stall = ref 120.

let max_duration = ref (6. *. 60. *. 60.)

exception Too_slow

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
let stream archive response =
  let deadline = Unix.gettimeofday () +. !max_duration in
  let send chunk =
    if Unix.gettimeofday () > deadline then raise Too_slow ;
    try%lwt
      Lwt_unix.with_timeout !max_stall (fun () ->
          let%lwt () = Dream.write response chunk in
          Dream.flush response )
    with Lwt_unix.Timeout -> raise Too_slow
  in
  try%lwt send_chunks archive send
  with Too_slow ->
    Log.info (fun log -> log "stopped sending a space repo to a slow reader") ;
    Lwt.return_unit

let handler =
  Common.handler ~auth:SpaceRead (fun ctx ->
      let {space; repo} : params = Xrpc.parse_query ctx.req params_of_yojson in
      let space = Common.parse_space space in
      let%lwt store = Common.open_repo ctx space ~repo in
      let%lwt mac = Macs.prepare ctx Commit ~repo in
      let export state records =
        let commit = Macs.commit_of_repo space ~repo state in
        ( ("Content-Type", Archive.content_type)
          :: Macs.commit_headers mac commit
        , Archive.write commit records )
      in
      match%lwt Archive.read_small store space with
      | None ->
          Common.repo_not_found repo
      | Some (state, Some records) ->
          let headers, archive = export state (Lwt_seq.of_list records) in
          let%lwt chunks = Lwt_seq.to_list archive in
          Dream.respond ~headers
            (Bytes.unsafe_to_string (Bytes.concat Bytes.empty chunks))
      | Some (_, None) -> (
        match%lwt Archive.open_large store space with
        | None ->
            Common.repo_not_found repo
        | Some (state, records, close) ->
            let headers, archive = export state records in
            Util.Http.stream ~headers (fun response ->
                Lwt.finalize (fun () -> stream archive response) close ) ) )
