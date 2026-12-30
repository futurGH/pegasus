(* requests and messages of all sizes, and connections that are busy *)

open Pegasus

let default_limit = 150 * 1024

let raised_limit = 1_000_000

let port =
  let socket = Unix.socket PF_INET SOCK_STREAM 0 in
  Unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) ;
  let port =
    match Unix.getsockname socket with ADDR_INET (_, port) -> port | _ -> 0
  in
  Unix.close socket ; port

let request ?(meth = "GET") ?(headers = []) path =
  String.concat "\r\n"
    ( ((meth ^ " " ^ path ^ " HTTP/1.1") :: "Host: localhost" :: headers)
    @ ["\r\n"] )

let post ?(headers = []) path length =
  request ~meth:"POST" path
    ~headers:(Printf.sprintf "Content-Length: %d" length :: headers)

let post_chunked = request ~meth:"POST" ~headers:["Transfer-Encoding: chunked"]

let upgrade path =
  request path
    ~headers:
      [ "Connection: Upgrade"
      ; "Upgrade: websocket"
      ; "Sec-WebSocket-Version: 13"
      ; "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==" ]

(* a connection that's always busy. it's in another process, because this one would
   take turns with it *)
let stay_busy port what =
  (* or the test would never end if it fails *)
  ignore (Unix.alarm 5) ;
  let first, repeated =
    match what with
    | "requests" ->
        ("", request "/ok")
    | "chunks" ->
        (post_chunked "/unread", "1\r\nx\r\n")
    | "messages" ->
        (upgrade "/idle", "\x82\x80\x00\x00\x00\x00")
    | _ ->
        failwith what
  in
  let socket = Unix.socket PF_INET SOCK_STREAM 0 in
  Unix.connect socket (ADDR_INET (Unix.inet_addr_loopback, port)) ;
  (* the responses have to go somewhere *)
  let _ =
    Thread.create
      (fun () ->
        let buffer = Bytes.create 65536 in
        let rec skip () = if Unix.read socket buffer 0 65536 > 0 then skip () in
        skip () )
      ()
  in
  ignore (Unix.write_substring socket first 0 (String.length first)) ;
  let many = String.concat "" (List.init 10_000 (fun _ -> repeated)) in
  while true do
    ignore (Unix.write_substring socket many 0 (String.length many))
  done

let body_or_error read req =
  match%lwt read req with
  | body ->
      Dream.respond (Digest.to_hex (Digest.string body))
  | exception exn ->
      Errors.exn_to_response exn

let messages = 200

let message = String.make 100_000 'm'

(* websocket handlers *)
let running = ref 0

let websocket messages req =
  Util.Http.websocket req (fun ~closed ~send ->
      let rec go n =
        if n = 0 then closed
        else
          let%lwt () = send (Bytes.of_string message) in
          go (n - 1)
      in
      incr running ;
      Lwt.finalize
        (fun () -> go messages)
        (fun () -> decr running ; Lwt.return_unit) )

let routes =
  Dream.router
    [ Dream.get "/ok" (fun _ -> Dream.respond "ok")
    ; Dream.post "/unread" (fun _ -> Dream.respond "ok")
    ; Dream.post "/empty" (fun _ -> Dream.empty `OK)
    ; Dream.post "/body" (body_or_error Dream.body)
    ; Dream.post "/large" (fun req ->
          Util.Http.allow_body req ~max_size:raised_limit ;
          body_or_error
            (fun req ->
              Util.Http.body_chunks req ~what:"body" ~max_stall:60.
                ~max_duration:60.
              |> Lwt_seq.map Bytes.to_string
              |> Lwt_seq.to_list
              |> Lwt.map (String.concat "") )
            req )
    ; Dream.post "/xrpc/com.atproto.server.createSession" (fun req ->
          let%lwt db = Data_store.connect ~create:true () in
          Api.Server.CreateSession.handler {req; db} )
    ; Dream.get "/idle" (websocket 0)
    ; Dream.get "/messages" (websocket messages) ]

let with_client f =
  let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
  Lwt.finalize
    (fun () ->
      let%lwt () =
        Lwt_unix.connect socket (ADDR_INET (Unix.inet_addr_loopback, port))
      in
      f
        ( Lwt_io.of_fd ~mode:Input ~close:Lwt.return socket
        , Lwt_io.of_fd ~mode:Output ~close:Lwt.return socket ) )
    (fun () -> Lwt_unix.close socket)

let send (_, output) data =
  let%lwt () = Lwt_io.write output data in
  Lwt_io.flush output

(* the status and body of the next response *)
let receive (input, _) =
  let%lwt first = Lwt_io.read_line input in
  let status = int_of_string (String.sub first 9 3) in
  let rec headers length =
    match%lwt Lwt_io.read_line input with
    | "" ->
        Lwt.return length
    | line -> (
      match String.split_on_char ':' (String.lowercase_ascii line) with
      | ["content-length"; value] ->
          headers (int_of_string (String.trim value))
      | _ ->
          headers length )
  in
  let%lwt length = headers 0 in
  let body = Bytes.create length in
  let%lwt () = Lwt_io.read_into_exactly input body 0 length in
  Lwt.return (status, Bytes.to_string body)

let repeat n f =
  let rec go n =
    if n = 0 then Lwt.return_unit
    else
      let%lwt () = f () in
      go (n - 1)
  in
  go n

let megabyte = String.make 1_000_000 'x'

let response = Alcotest.(pair int string)

let refused =
  (413, {|{"error":"PayloadTooLarge","message":"request entity too large"}|})

let accepted body = (200, Digest.to_hex (Digest.string body))

let content length = String.init length (fun i -> Char.chr (i * 7 mod 251))

let in_chunks body =
  let rec go pos =
    if pos = String.length body then ["0\r\n\r\n"]
    else
      let size = min 60_000 (String.length body - pos) in
      Printf.sprintf "%x\r\n%s\r\n" size (String.sub body pos size)
      :: go (pos + size)
  in
  String.concat "" (go 0)

(* checks each response, and that the connection still works afterwards *)
let test_limit path limit () =
  with_client (fun client ->
      let check what expected data =
        let%lwt () = send client data in
        let%lwt got = receive client in
        Alcotest.check response what expected got ;
        Lwt.return_unit
      in
      let whole = content limit and larger = content (limit + 1) in
      let%lwt () = check "whole" (accepted whole) (post path limit ^ whole) in
      let%lwt () =
        check "in chunks" (accepted whole) (post_chunked path ^ in_chunks whole)
      in
      let%lwt () = check "larger" refused (post path (limit + 1) ^ larger) in
      let%lwt () =
        check "larger, in chunks" refused (post_chunked path ^ in_chunks larger)
      in
      let%lwt () = check "empty" (accepted "") (post path 0) in
      check "without a body" (200, "ok") (request "/ok") )

(* the response comes before the client has sent everything *)
let test_early () =
  let half = String.make (default_limit * 2) 'x' in
  let refuses first rest =
    with_client (fun client ->
        let%lwt () = send client first in
        let%lwt got = receive client in
        Alcotest.check response "response" refused got ;
        let%lwt () = send client (rest ^ request "/ok") in
        let%lwt got = receive client in
        Alcotest.check response "next response" (200, "ok") got ;
        Lwt.return_unit )
  in
  let%lwt () = refuses (post "/body" (2 * String.length half)) (half ^ half) in
  let chunk = Printf.sprintf "%x\r\n%s\r\n" (String.length half) half in
  refuses (post_chunked "/body" ^ chunk) (chunk ^ "0\r\n\r\n")

(* a client that only reads the response after sending everything gets it, even if
   the connection is closed after that *)
let test_last () =
  let check (path, expected) ~start ~is_first =
    with_client (fun ((input, _) as client) ->
        let%lwt () =
          if is_first then Lwt.return_unit
          else
            let%lwt () = send client (request "/ok") in
            Lwt.map ignore (receive client)
        in
        let headers = ["Connection: close"] in
        let%lwt () =
          send client
            (post path ~headers 20_000_000 ^ String.sub megabyte 0 start)
        in
        (* the response can come while the server reads the start of the body *)
        let%lwt () = Lwt_unix.sleep 0.01 in
        let rest = String.length megabyte - start in
        let%lwt () = send client (String.sub megabyte 0 rest) in
        let%lwt () = repeat 19 (fun () -> send client megabyte) in
        let%lwt got = receive client in
        Alcotest.check response path expected got ;
        let%lwt rest = Lwt_io.read input in
        Alcotest.(check string) "nothing else" "" rest ;
        Lwt.return_unit )
  in
  Lwt_list.iter_s
    (fun route ->
      Lwt_list.iter_s
        (fun (start, is_first) ->
          repeat 3 (fun () -> check route ~start ~is_first) )
        [(0, true); (0, false); (1000, true); (1000, false)] )
    [("/body", refused); ("/unread", (200, "ok")); ("/empty", (200, ""))]

let test_xrpc () =
  with_client (fun client ->
      let body = Printf.sprintf {|{"identifier":"%s"}|} (content 0) in
      let padded = body ^ String.make default_limit ' ' in
      let headers = ["Content-Type: application/json"] in
      let post body =
        send client
          ( post "/xrpc/com.atproto.server.createSession" ~headers
              (String.length body)
          ^ body )
      in
      let%lwt () = post padded in
      let%lwt got = receive client in
      Alcotest.check response "too large" refused got ;
      let%lwt () = post body in
      let%lwt status, _ = receive client in
      Alcotest.(check int) "invalid" 400 status ;
      Lwt.return_unit )

(* how much more memory the process has after [f], in megabytes *)
let growth f =
  let memory () =
    Gc.full_major () ;
    let ps =
      Unix.open_process_in (Printf.sprintf "ps -o rss= -p %d" (Unix.getpid ()))
    in
    let size = int_of_string (String.trim (input_line ps)) / 1024 in
    ignore (Unix.close_process_in ps) ;
    size
  in
  let before = memory () in
  let%lwt () = f () in
  Lwt.return (memory () - before)

let check_growth what f =
  let%lwt growth = growth f in
  if growth > 60 then Alcotest.failf "%s takes %d MB" what growth ;
  Lwt.return_unit

let test_unread () =
  with_client (fun client ->
      let ok () =
        let%lwt got = receive client in
        Alcotest.check response "response" (200, "ok") got ;
        Lwt.return_unit
      in
      let%lwt () =
        check_growth "a body that wasn't read" (fun () ->
            let%lwt () = send client (post "/unread" 200_000_000) in
            let%lwt () = ok () in
            repeat 199 (fun () -> send client megabyte) )
      in
      let%lwt () = send client (megabyte ^ request "/ok") in
      ok () )

let headers size =
  List.init (size / 100) (fun i -> Printf.sprintf "X-%04d: %091d" i 0)

let test_headers () =
  with_client (fun client ->
      let large = request "/ok" ~headers:(headers 60_000) in
      let ok () =
        let%lwt got = receive client in
        Alcotest.check response "response" (200, "ok") got ;
        Lwt.return_unit
      in
      (* each request has a limit of its own *)
      let%lwt () = send client (large ^ large ^ large) in
      let%lwt () = repeat 3 ok in
      let body = String.make default_limit 'x' in
      let%lwt () = send client (post "/unread" default_limit ^ body ^ large) in
      let%lwt () = repeat 2 ok in
      let%lwt closed =
        try%lwt
          let%lwt () = send client (request "/ok" ~headers:(headers 80_000)) in
          let%lwt _ = receive client in
          Lwt.return_false
        with End_of_file | Unix.Unix_error ((ECONNRESET | EPIPE), _, _) ->
          Lwt.return_true
      in
      Alcotest.(check bool) "closed" true closed ;
      Lwt.return_unit )

let test_busy what () =
  let start = Unix.gettimeofday () in
  let busy =
    Unix.create_process Sys.executable_name
      [|Sys.executable_name; "busy"; string_of_int port; what|]
      Unix.stdin Unix.stdout Unix.stderr
  in
  Lwt.finalize
    (fun () ->
      let%lwt () = Lwt_unix.sleep 0.5 in
      let%lwt () =
        repeat 5 (fun () ->
            with_client (fun client ->
                let%lwt () = send client (request "/ok") in
                let%lwt got = receive client in
                Alcotest.check response "response" (200, "ok") got ;
                Lwt.return_unit ) )
      in
      let time = Unix.gettimeofday () -. start in
      if time > 3. then
        Alcotest.failf "five short requests took %.1f seconds" time ;
      Lwt.return_unit )
    (fun () ->
      Unix.kill busy Sys.sigkill ;
      let%lwt _ = Lwt_unix.waitpid [] busy in
      Lwt.return_unit )

(* like clients send them, with a mask that doesn't change anything *)
let frame ?(is_last = true) opcode payload =
  let length = String.length payload in
  let header = Buffer.create 14 in
  Buffer.add_uint8 header (if is_last then 0x80 lor opcode else opcode) ;
  if length < 126 then Buffer.add_uint8 header (0x80 lor length)
  else (
    Buffer.add_uint8 header 0xff ;
    Buffer.add_int64_be header (Int64.of_int length) ) ;
  Buffer.add_string header "\x00\x00\x00\x00" ;
  Buffer.contents header ^ payload

let text = 1

let continuation = 0

let ping = frame 9

let with_websocket path f =
  with_client (fun client ->
      let%lwt () = send client (upgrade path) in
      let%lwt status, _ = receive client in
      Alcotest.(check int) "status" 101 status ;
      f client )

let receive_frame (input, _) =
  let%lwt first = Lwt_io.read_char input in
  let%lwt length = Lwt_io.read_char input in
  let%lwt length =
    match Char.code length with
    | 126 ->
        Lwt_io.BE.read_int16 input
    | 127 ->
        Lwt.map Int64.to_int (Lwt_io.BE.read_int64 input)
    | length ->
        Lwt.return length
  in
  let payload = Bytes.create length in
  let%lwt () = Lwt_io.read_into_exactly input payload 0 length in
  Lwt.return (Char.code first land 15, Bytes.to_string payload)

let check_pong client payload =
  let%lwt got = receive_frame client in
  Alcotest.(check (pair int string)) "pong" (10, payload) got ;
  Lwt.return_unit

let test_large_message () =
  with_websocket "/idle" (fun client ->
      check_growth "a large message" (fun () ->
          let send_all opcode =
            let%lwt () = send client (frame opcode megabyte ~is_last:false) in
            repeat 100 (fun () ->
                send client (frame continuation megabyte ~is_last:false) )
          in
          let%lwt () = send_all text in
          (* also in the middle of a message *)
          let%lwt () = send client (ping "one") in
          let%lwt () = check_pong client "one" in
          let%lwt () =
            send client (frame continuation "" ^ frame text "small" ^ ping "")
          in
          check_pong client "" ) )

let test_small_messages () =
  with_websocket "/idle" (fun client ->
      check_growth "many small messages" (fun () ->
          let many =
            String.concat "" (List.init 100_000 (fun _ -> frame text ""))
          in
          let%lwt () = repeat 5 (fun () -> send client many) in
          let%lwt () = send client (ping "one") in
          check_pong client "one" ) )

(* everything still arrives if a client sends pings while the server waits for
   it to read *)
let test_slow_reader () =
  with_websocket "/messages" (fun client ->
      let%lwt () = Lwt_unix.sleep 0.2 in
      let%lwt () =
        repeat 1000 (fun () -> send client (ping "one" ^ ping "two"))
      in
      let%lwt () = send client (ping "last") in
      let%lwt () = Lwt_unix.sleep 0.2 in
      let rec go received answered =
        if received = messages && answered then Lwt.return_unit
        else
          match%lwt receive_frame client with
          | 2, payload when payload = message ->
              go (received + 1) answered
          | 10, "last" ->
              go received true
          | 10, ("one" | "two") when not answered ->
              go received answered
          | opcode, payload ->
              Alcotest.failf "unexpected frame of type %d with %d bytes" opcode
                (String.length payload)
      in
      let%lwt () = go 0 false in
      let%lwt () = send client (ping "again") in
      check_pong client "again" )

(* longer ones aren't valid, so the server closes the connection *)
let test_ping_length () =
  let longest = String.make 125 'p' in
  with_websocket "/idle" (fun ((input, _) as client) ->
      let%lwt () = send client (ping longest) in
      let%lwt () = check_pong client longest in
      let%lwt () = send client (ping (longest ^ "p")) in
      let%lwt opcode, _ = receive_frame client in
      Alcotest.(check int) "closed" 8 opcode ;
      let%lwt rest = Lwt_io.read input in
      Alcotest.(check string) "nothing else" "" rest ;
      Lwt.return_unit )

let open_files () = Array.length (Sys.readdir "/dev/fd")

(* that weren't caught *)
let exceptions = ref []

let test_leaving () =
  let files = open_files () in
  exceptions := [] ;
  let leave path data =
    with_websocket path (fun client ->
        let%lwt () = send client data in
        Lwt_unix.sleep 0.05 )
  in
  let close = frame 8 "\x03\xe8" in
  let start_of data = String.sub data 0 50 in
  let%lwt () = leave "/idle" "" in
  let%lwt () = leave "/idle" close in
  (* in the same packet *)
  let%lwt () = leave "/idle" (ping "" ^ ping "" ^ frame text "" ^ close) in
  let%lwt () = leave "/idle" (close ^ start_of (frame text megabyte)) in
  let%lwt () = leave "/idle" (start_of (frame text megabyte)) in
  let whole = frame text (String.make 200 'x') in
  let%lwt () =
    Lwt_list.iter_s
      (fun size -> leave "/idle" (String.sub whole 0 size))
      (List.init 16 succ)
  in
  let%lwt () = leave "/messages" "" in
  let%lwt () = leave "/messages" (ping "") in
  let%lwt () = leave "/messages" (close ^ start_of (frame text megabyte)) in
  let%lwt () =
    repeat 20 (fun () ->
        with_client (fun client -> send client (upgrade "/idle")) )
  in
  let rec wait tries =
    if (!running > 0 || open_files () > files) && tries > 0 then
      let%lwt () = Lwt_unix.sleep 0.05 in
      wait (tries - 1)
    else Lwt.return_unit
  in
  let%lwt () = wait 100 in
  Alcotest.(check int) "handlers still running" 0 !running ;
  Alcotest.(check int) "files left open" 0 (max 0 (open_files () - files)) ;
  Alcotest.(check (list string)) "exceptions" [] !exceptions ;
  Lwt.return_unit

let () =
  ( match Sys.argv with
  | [|_; "busy"; port; what|] ->
      stay_busy (int_of_string port) what
  | _ ->
      () ) ;
  Dream.initialize_log ~enable:false () ;
  let test name f =
    Alcotest.test_case name `Quick (fun () ->
        (* for when even the time limit doesn't work *)
        ignore (Unix.alarm 40) ;
        Lwt_main.run (Lwt_unix.with_timeout 30. f) )
  in
  Lwt.async (fun () -> Util.Http.serve ~interface:"127.0.0.1" ~port routes) ;
  Lwt_main.run
    (let rec wait () =
       try%lwt with_client (fun _ -> Lwt.return_unit)
       with Unix.Unix_error (ECONNREFUSED, _, _) ->
         let%lwt () = Lwt_unix.sleep 0.01 in
         wait ()
     in
     let%lwt () = wait () in
     with_client (fun client ->
         let%lwt () = send client (request "/ok") in
         Lwt.map ignore (receive client) ) ) ;
  (* dream sets this for the first request *)
  (Lwt.async_exception_hook :=
     fun exn -> exceptions := Printexc.to_string exn :: !exceptions ) ;
  Alcotest.run "limits"
    [ ( "requests"
      , [ test "default limit" (test_limit "/body" default_limit)
        ; test "raised limit" (test_limit "/large" raised_limit)
        ; test "early response" test_early
        ; test "last request" test_last
        ; test "xrpc" test_xrpc
        ; test "unread body" test_unread
        ; test "headers" test_headers ] )
    ; ( "websockets"
      , [ test "large message" test_large_message
        ; test "small messages" test_small_messages
        ; test "slow reader" test_slow_reader
        ; test "length of pings" test_ping_length
        ; test "leaving" test_leaving ] )
    ; ( "busy connections"
      , List.map
          (fun what -> test what (test_busy what))
          ["requests"; "chunks"; "messages"] ) ]
