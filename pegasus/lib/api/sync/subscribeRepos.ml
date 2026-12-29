let parse_cursor = function
  | None | Some "" ->
      None
  | Some s -> (
    match int_of_string_opt s with
    | Some cursor ->
        Some (max 0 cursor)
    | None ->
        Errors.invalid_request "cursor must be an integer" )

let handler =
  Xrpc.handler (fun {req; db; _} ->
      let cursor = parse_cursor (Dream.query req "cursor") in
      Util.Http.websocket req (fun ~closed:left ~send ->
          let closed = ref false in
          let send (bytes : bytes) =
            if !closed then Lwt.fail Exit
            else
              Lwt.catch
                (fun () -> Lwt_unix.with_timeout 30.0 (fun () -> send bytes))
                (fun _ ->
                  closed := true ;
                  Lwt.fail Exit )
          in
          let stream () =
            Sequencer.Live.stream_with_backfill ~conn:db ~cursor ~send
          in
          let wait_for_close () =
            let%lwt () = left in
            closed := true ;
            Lwt.fail Exit
          in
          Lwt.catch
            (fun () -> Lwt.pick [stream (); wait_for_close ()])
            (function
              | Exit ->
                  Lwt.return_unit
              | exn ->
                  Log.warn (fun log ->
                      log "firehose stream failed: %s" (Printexc.to_string exn) ) ;
                  Lwt.return_unit ) ) )
