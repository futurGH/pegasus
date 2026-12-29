(* clients that leave at any point must not keep anything open on the server *)

open Pegasus

let () = Sys.(set_signal sigpipe Signal_ignore)

let clients = 10

let big = String.make 5_000_000 'x'

let chunk = String.make 60_000 'y'

(* handlers that are running, and how often each one was told that the client left *)
let running = ref 0

let told = ref 0

let track f =
  incr running ;
  Lwt.finalize f (fun () -> decr running ; Lwt.return_unit)

(* what an upload handler got when it got the whole body *)
let uploads = ref []

let stream ?(pause = Lwt.return) ?(times = max_int) data _ =
  Util.Http.stream (fun stream ->
      track (fun () ->
          let rec go n =
            if n = 0 then Lwt.return_unit
            else
              let%lwt () = Dream.write stream data in
              let%lwt () = pause () in
              go (n - 1)
          in
          try%lwt go times with exn -> incr told ; raise exn ) )

let echo _ =
  Dream.websocket (fun ws ->
      track (fun () ->
          let rec go () =
            match%lwt Dream.receive ws with
            | Some message ->
                let%lwt () = Dream.send ws message in
                go ()
            | None ->
                incr told ; Lwt.return_unit
          in
          go () ) )

let routes =
  Dream.router
    [ Dream.get "/small" (fun _ -> Dream.respond "ok")
    ; Dream.get "/big" (fun _ -> Dream.respond big)
    ; Dream.get "/stream" (stream chunk ~times:100)
    ; Dream.get "/endless" (stream chunk)
    ; Dream.get "/endless-small" (stream (String.make 700 'z'))
    ; Dream.get "/endless-pausing" (stream chunk ~pause:Lwt.pause)
    ; Dream.get "/endless-slow"
        (stream chunk ~pause:(fun () -> Lwt_unix.sleep 0.001))
    ; Dream.get "/ws" echo
    ; Dream.post "/upload" (fun req ->
          let%lwt body = Dream.body req in
          uploads := String.length body :: !uploads ;
          Dream.respond "ok" ) ]

let port =
  let socket = Unix.socket PF_INET SOCK_STREAM 0 in
  Unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) ;
  let port =
    match Unix.getsockname socket with ADDR_INET (_, port) -> port | _ -> 0
  in
  Unix.close socket ; port

let connect () =
  let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
  let%lwt () =
    Lwt_unix.connect socket (ADDR_INET (Unix.inet_addr_loopback, port))
  in
  Lwt.return socket

let write socket data =
  let rec go off =
    if off = String.length data then Lwt.return_unit
    else
      let%lwt n =
        Lwt_unix.write_string socket data off (String.length data - off)
      in
      go (off + n)
  in
  go 0

let read_until_closed socket =
  let buffer = Bytes.create 65536 and received = Buffer.create 65536 in
  let rec go () =
    match%lwt Lwt_unix.read socket buffer 0 65536 with
    | 0 ->
        Lwt.return (Buffer.contents received)
    | n ->
        Buffer.add_subbytes received buffer 0 n ;
        go ()
  in
  go ()

let request ?(meth = "GET") ?(headers = []) path =
  String.concat "\r\n"
    ( ((meth ^ " " ^ path ^ " HTTP/1.1") :: "Host: localhost" :: headers)
    @ ["\r\n"] )

let upgrade =
  request "/ws"
    ~headers:
      [ "Connection: Upgrade"
      ; "Upgrade: websocket"
      ; "Sec-WebSocket-Version: 13"
      ; "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==" ]

let close socket = Lwt_unix.close socket

let reset socket =
  Lwt_unix.setsockopt_optint socket SO_LINGER (Some 0) ;
  Lwt_unix.close socket

let open_files () = Array.length (Sys.readdir "/dev/fd")

let rec eventually ?(tries = 100) what f =
  if not (f ()) then
    if tries = 0 then Alcotest.fail (what ())
    else
      let%lwt () = Lwt_unix.sleep 0.05 in
      eventually ~tries:(tries - 1) what f
  else Lwt.return_unit

(* sends [data], waits for a response if [read], and then leaves in both ways *)
let leaves ?(read = true) ?(stays_unaware = false) ?expect_told data () =
  let%lwt files = Lwt.return (open_files ()) in
  let handlers = !running in
  told := 0 ;
  let leave how =
    Lwt_list.iter_p
      (fun _ ->
        let%lwt socket = connect () in
        let%lwt () = write socket data in
        let%lwt _ =
          if read then Lwt_unix.read socket (Bytes.create 1000) 0 1000
          else Lwt.return 0
        in
        how socket )
      (List.init clients Fun.id)
  in
  let%lwt () = leave close in
  let%lwt () = leave reset in
  let%lwt () =
    eventually
      (fun () ->
        Printf.sprintf "%d files open instead of %d" (open_files ()) files )
      (fun () -> open_files () <= files)
  in
  let%lwt () =
    if stays_unaware then Lwt.return_unit
    else
      eventually
        (fun () -> Printf.sprintf "%d handlers still running" !running)
        (fun () -> !running = handlers)
  in
  Option.iter
    (fun n -> Alcotest.(check int) "handlers told" n !told)
    expect_told ;
  Lwt.return_unit

let test_upload headers body () =
  uploads := [] ;
  let%lwt () =
    leaves ~read:false ~stays_unaware:true
      (request "/upload" ~meth:"POST" ~headers ^ body)
      ()
  in
  (* a handler can't tell half a body from a whole one *)
  Alcotest.(check (list int)) "bodies that handlers got" [] !uploads ;
  Lwt.return_unit

let test_whole path length () =
  let%lwt socket = connect () in
  let%lwt () = write socket (request path ~headers:["Connection: close"]) in
  (* half-closed, and slow to read *)
  Lwt_unix.shutdown socket Unix.SHUTDOWN_SEND ;
  let%lwt () = Lwt_unix.sleep 0.1 in
  let%lwt response = read_until_closed socket in
  let count =
    String.fold_left
      (fun n c -> if c = 'x' || c = 'y' then n + 1 else n)
      0 response
  in
  Alcotest.(check int) "received" length count ;
  close socket

let test_close_frame () =
  told := 0 ;
  let%lwt socket = connect () in
  let%lwt () = write socket upgrade in
  let%lwt _ = Lwt_unix.read socket (Bytes.create 1000) 0 1000 in
  let%lwt () = write socket "\x88\x82\x00\x00\x00\x00\x03\xe8" in
  let%lwt rest =
    Lwt_unix.with_timeout 5. (fun () -> read_until_closed socket)
  in
  Alcotest.(check string) "close frame" "\x88\x02\x03\xe8" rest ;
  Alcotest.(check int) "handler told" 1 !told ;
  close socket

let test_other_errors () =
  let hook = !Lwt.async_exception_hook and errors = ref [] in
  (Lwt.async_exception_hook := fun exn -> errors := exn :: !errors) ;
  let%lwt res = Util.Http.stream (fun _ -> Lwt.fail Not_found) in
  let%lwt body = Dream.body res in
  Lwt.async_exception_hook := hook ;
  Alcotest.(check string) "body" "" body ;
  Alcotest.(check bool) "still reported" true (!errors = [Not_found]) ;
  Lwt.return_unit

let () =
  Dream.initialize_log ~enable:false () ;
  let test name f =
    Alcotest.test_case name `Quick (fun () ->
        Lwt_main.run (Lwt_unix.with_timeout 30. f) )
  in
  Lwt.async (fun () -> Dream.serve ~interface:"127.0.0.1" ~port routes) ;
  Lwt_main.run
    (let rec wait () =
       try%lwt Lwt.bind (connect ()) close
       with Unix.Unix_error (ECONNREFUSED, _, _) ->
         let%lwt () = Lwt_unix.sleep 0.01 in
         wait ()
     in
     wait () ) ;
  let get ?read ?expect_told path =
    test path (leaves ?read ?expect_told (request path))
  in
  let all = 2 * clients in
  Alcotest.run "disconnects"
    [ ( "clients that leave"
      , [ test "without a request" (leaves ~read:false "")
        ; test "in the middle of a request" (leaves ~read:false "GET /sm")
        ; get "/small"
        ; get "/big"
        ; test "without reading" (leaves ~read:false (request "/big"))
        ; get "/stream"
        ; get "/endless" ~expect_told:all
        ; get "/endless-small" ~expect_told:all
        ; get "/endless-pausing" ~expect_told:all
        ; get "/endless-slow" ~expect_told:all
        ; test "websocket" (leaves upgrade ~expect_told:all)
        ; test "half an upload"
            (test_upload ["Content-Length: 10000"] (String.make 5000 'a'))
        ; test "half a chunked upload"
            (test_upload
               ["Transfer-Encoding: chunked"]
               ("2710\r\n" ^ String.make 5000 'a') ) ] )
    ; ( "clients that stay"
      , [ test "whole response" (test_whole "/big" 5_000_000)
        ; test "whole stream" (test_whole "/stream" 6_000_000)
        ; test "close frame" test_close_frame ] )
    ; ("handlers", [test "other errors" test_other_errors]) ]
