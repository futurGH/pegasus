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
      Dream.websocket (fun ws ->
          let closed = ref false in
          let send (bytes : bytes) =
            if !closed then Lwt.fail Exit
            else
              Lwt.catch
                (fun () ->
                  Lwt_unix.with_timeout 30.0 (fun () ->
                      Dream.send ~text_or_binary:`Binary ws
                        (Bytes.unsafe_to_string bytes) ) )
                (fun _ ->
                  closed := true ;
                  Lwt.fail Exit )
          in
          let stream () =
            Sequencer.Live.stream_with_backfill ~conn:db ~cursor ~send
          in
          let wait_for_close () =
            let rec loop () =
              match%lwt Dream.receive ws with
              | Some _ ->
                  loop ()
              | None ->
                  closed := true ;
                  Lwt.fail Exit
            in
            loop ()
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
