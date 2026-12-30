(* clients that leave at any point must not keep anything open on the server *)

open Pegasus
open Lwt.Infix

let () = Sys.(set_signal sigpipe Signal_ignore)

let clients = 10

let big = String.make 5_000_000 'x'

let chunk = String.make 60_000 'y'

(* handlers that are running, and how often each one was told that the client left *)
let running = ref 0

let told = ref 0

(* how much the handlers of streams had ready to send *)
let written = ref 0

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
            else (
              incr written ;
              let%lwt () = Dream.write stream data in
              let%lwt () = pause () in
              go (n - 1) )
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

(* sends a chunk, and then fails *)
let failing exn _ =
  Util.Http.stream (fun stream ->
      let%lwt () = Dream.write stream chunk in
      let%lwt () = Dream.flush stream in
      Lwt.fail exn )

let file =
  let path = Filename.temp_file "pegasus-disconnects-test" ".file" in
  at_exit (fun () -> Sys.remove path) ;
  path

let write_file data =
  Out_channel.with_open_bin file (fun oc -> Out_channel.output_string oc data)

let send_file _ =
  let%lwt contents = Util.Contents.of_path file in
  Util.Http.send_contents contents ~what:"a file" ~headers:[("Some-Name", "a/b")]

(* how many parts of the next one have been read *)
let parts = ref 0

let send_endless_file _ =
  incr running ;
  Util.Http.send_contents ~what:"an endless file" ~headers:[]
    { size= max_int
    ; read= (fun () -> incr parts ; Lwt.return_some chunk)
    ; close= (fun () -> decr running ; Lwt.return_unit) }

(* more than what the systems of both sides keep *)
let large_size = 40_000_000

(* a file that only has one part *)
let single_part ?(close = fun () -> Lwt.return_unit) data : Util.Contents.t =
  let left = ref [data] in
  { size= String.length data
  ; read=
      (fun () ->
        let part = List.nth_opt !left 0 in
        left := [] ;
        Lwt.return part )
  ; close }

(* the last part isn't something that a client has to read any faster *)
let send_single_part _ =
  incr running ;
  let close () = decr running ; Lwt.return_unit in
  Util.Http.send_contents ~what:"a single part" ~headers:[]
    (single_part (String.make large_size 'x') ~close)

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
    ; Dream.get "/file" send_file
    ; Dream.get "/endless-file" send_endless_file
    ; Dream.get "/single-part" send_single_part
    ; Dream.get "/json" (fun _ ->
          Util.Http.stream
            ~headers:[("Content-Type", Dream.application_json)]
            (fun stream ->
              Lwt_list.iter_s
                (fun data ->
                  let%lwt () = Dream.write stream data in
                  Dream.flush stream )
                ["["; Printf.sprintf "\"%s\"" chunk; "]"] ) )
    ; Dream.get "/failing" (failing Not_found)
    ; Dream.get "/incomplete" (failing Util.Http.Incomplete_response)
    ; Dream.get "/failing-at-once" (fun _ ->
          Util.Http.stream (fun _ -> Lwt.fail Not_found) )
    ; Dream.get "/ws" echo
    ; Dream.get "/repo" (fun req ->
          let%lwt db = Data_store.connect () in
          Api.Sync.GetRepo.handler {req; db} )
    ; Dream.post "/import" (fun req ->
          track (fun () ->
              let%lwt db = Data_store.connect () in
              Api.Repo.ImportRepo.handler {req; db} ) )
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

(* [has_small_buffer] is for a client whose system doesn't keep much for it *)
let connect ?(has_small_buffer = false) () =
  let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
  if has_small_buffer then Lwt_unix.setsockopt_int socket SO_RCVBUF 10_000 ;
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

(* the body of a chunked response, however it was split up *)
let body_of_chunks response =
  let body = Buffer.create (String.length response) in
  let end_of_line pos =
    Str.search_forward (Str.regexp_string "\r\n") response pos
  in
  let rec go pos =
    let start = end_of_line pos + 2 in
    let size =
      int_of_string ("0x" ^ String.sub response pos (start - pos - 2))
    in
    Buffer.add_substring body response start size ;
    if size > 0 then go (start + size + 2)
  in
  go (Str.search_forward (Str.regexp_string "\r\n\r\n") response 0 + 4) ;
  Buffer.contents body

let request ?(meth = "GET") ?(version = "1.1") ?(headers = []) path =
  String.concat "\r\n"
    ( ((meth ^ " " ^ path ^ " HTTP/" ^ version) :: "Host: localhost" :: headers)
    @ ["\r\n"] )

let upgrade ?version () =
  request "/ws" ?version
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

(* sends [data], waits for a response if [read], and then leaves in both ways, [after]
   that many seconds *)
let leaves ?(read = true) ?(after = 0.) ?(stays_unaware = false) ?expect_told
    data () =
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
        let%lwt () = Lwt_unix.sleep after in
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

(* http/1.0 has no chunks. for json, the end of the connection is enough *)
let test_old_http () =
  let get ?version ?headers path =
    let%lwt socket = connect () in
    let%lwt () = write socket (request path ?version ?headers) in
    let%lwt response = read_until_closed socket in
    let%lwt () = close socket in
    let separator = "\r\n\r\n" in
    let start = Str.search_forward (Str.regexp_string separator) response 0 in
    let headers =
      String.sub response 0 start
      |> String.lowercase_ascii |> String.split_on_char '\n'
      |> List.map String.trim
    in
    let body = Str.string_after response (start + 4) in
    let has header = List.mem header headers in
    Lwt.return (response, body, has)
  in
  let expected = Printf.sprintf "[\"%s\"]" chunk in
  let is_chunked has = has "transfer-encoding: chunked" in
  let check_json name ?headers () =
    let%lwt _, body, has = get "/json" ~version:"1.0" ?headers in
    Alcotest.(check bool) (name ^ ": no chunks") false (is_chunked has) ;
    Alcotest.(check bool) (name ^ ": will close") true (has "connection: close") ;
    Alcotest.(check bool)
      (name ^ ": type") true
      (has "content-type: application/json") ;
    Alcotest.(check bool) (name ^ ": all of it") true (body = expected) ;
    Lwt.return_unit
  in
  let%lwt () = check_json "json" () in
  let%lwt () = check_json "kept open" ~headers:["Connection: keep-alive"] () in
  let%lwt response, _, has = get "/json" ~headers:["Connection: close"] in
  Alcotest.(check bool) "newer clients get chunks" true (is_chunked has) ;
  Alcotest.(check bool) "all of them" true (body_of_chunks response = expected) ;
  (* nobody could tell if the end of this was missing *)
  let%lwt response, _, has = get "/stream" ~version:"1.0" in
  Alcotest.(check bool) "others get chunks too" true (is_chunked has) ;
  Alcotest.(check int)
    "all of them" 6_000_000
    (String.length (body_of_chunks response)) ;
  let%lwt _, body, has = get "/small" ~version:"1.0" in
  Alcotest.(check bool) "has its length" true (has "content-length: 2") ;
  Alcotest.(check string) "small" "ok" body ;
  let%lwt socket = connect () in
  let%lwt () = write socket (upgrade () ~version:"1.0") in
  let buffer = Bytes.create 1000 in
  let%lwt length = Lwt_unix.read socket buffer 0 1000 in
  let response = Bytes.sub_string buffer 0 length |> String.lowercase_ascii in
  Alcotest.(check bool)
    "websocket" true
    (String.starts_with response ~prefix:"http/1.1 101") ;
  Alcotest.(check bool)
    "without chunks" false
    (Util.str_contains response ~affix:"transfer-encoding") ;
  close socket

(* some systems refuse to end both sides of a connection if one was ended already *)
let test_shut_down () =
  let check ended =
    let socket, client = Lwt_unix.(socketpair PF_UNIX SOCK_STREAM 0) in
    List.iter (Lwt_unix.shutdown socket) ended ;
    Util.Connection.shut_down socket ;
    Util.Connection.shut_down socket ;
    let check_ended name socket =
      let%lwt received =
        Lwt_unix.with_timeout 1. (fun () ->
            Lwt_unix.read socket (Bytes.create 10) 0 10 )
      in
      Alcotest.(check int) name 0 received ;
      Lwt.return_unit
    in
    let%lwt () = check_ended "sending" client in
    let%lwt () = check_ended "receiving" socket in
    let%lwt () = close socket in
    (* does nothing then *)
    Util.Connection.shut_down socket ;
    close client
  in
  Lwt_list.iter_s check
    [ []
    ; [Unix.SHUTDOWN_RECEIVE]
    ; [Unix.SHUTDOWN_SEND]
    ; [Unix.SHUTDOWN_SEND; SHUTDOWN_RECEIVE] ]

let test_file () =
  let open_files_before = open_files () in
  let%lwt () =
    Lwt_list.iter_s
      (fun size ->
        let data = String.init size (fun i -> Char.chr (i * i / 7 mod 256)) in
        write_file data ;
        let%lwt socket = connect () in
        (* the connection can still be used after it *)
        let%lwt () =
          write socket
            ( request "/file" ^ request "/file"
            ^ request "/small" ~headers:["Connection: close"] )
        in
        let%lwt response = read_until_closed socket in
        let start =
          Printf.sprintf
            "HTTP/1.1 200 OK\r\nContent-Length: %d\r\nSome-Name: a/b\r\n\r\n"
            size
        in
        let expected = start ^ data ^ start ^ data ^ "HTTP/1.1 200 OK\r\n" in
        Alcotest.(check bool)
          (Printf.sprintf "%d bytes" size)
          true
          (String.starts_with response ~prefix:expected) ;
        close socket )
      [0; 1; 65_535; 65_536; 65_537; 5_000_000]
  in
  (* something from an earlier test can still be closed meanwhile *)
  eventually
    (fun () -> Printf.sprintf "%d files open" (open_files ()))
    (fun () -> open_files () <= open_files_before)

(* sends a request for a large file, and does [f] before reading any of it. returns what
   arrives *)
let read_after ?(path = "/file") f =
  write_file (String.make large_size 'x') ;
  let%lwt socket = connect ~has_small_buffer:true () in
  let%lwt () = write socket (request path) in
  let%lwt () = Lwt_unix.sleep 0.1 in
  let%lwt () = f () in
  let%lwt response =
    try%lwt Lwt_unix.with_timeout 10. (fun () -> read_until_closed socket)
    with Unix.Unix_error (ECONNRESET, _, _) -> Lwt.return ""
  in
  write_file big ;
  let%lwt () = close socket in
  Lwt.return response

(* the client can tell that something is missing *)
let test_short_file () =
  let%lwt response =
    read_after (fun () ->
        Unix.truncate file (large_size - 100_000) ;
        Lwt.return_unit )
  in
  Alcotest.(check bool)
    "says how long it was" true
    (Util.str_contains response ~affix:"Content-Length: 40000000\r\n") ;
  Alcotest.(check bool)
    (Printf.sprintf "%d bytes" (String.length response))
    true
    (String.length response < large_size) ;
  Lwt.return_unit

let with_max_unread seconds f =
  let before = !Util.Http.max_unread in
  Util.Http.max_unread := seconds ;
  Lwt.finalize f (fun () ->
      Util.Http.max_unread := before ;
      Lwt.return_unit )

(* someone who doesn't read for a long time doesn't get the rest *)
let test_never_read () =
  let open_files_before = open_files () in
  let check path =
    let%lwt response =
      read_after ~path (fun () ->
          (* only the client's side is still open *)
          eventually
            (fun () -> Printf.sprintf "%d files open" (open_files ()))
            (fun () -> open_files () <= open_files_before + 1) )
    in
    Alcotest.(check bool)
      (Printf.sprintf "%s: %d bytes" path (String.length response))
      true
      (String.length response < large_size) ;
    Lwt.return_unit
  in
  with_max_unread 0.3 (fun () ->
      Lwt_list.iter_s check ["/file"; "/single-part"] )

(* also if that's only a few bytes, which the system usually has room for *)
let test_end_not_read () =
  let open Dream_pure in
  with_max_unread 0.05 (fun () ->
      let%lwt response =
        Util.Http.send_contents ~what:"a small file" ~headers:[]
          (single_part "abc")
      in
      let received = Buffer.create 3 in
      (* like dream, but nothing that's flushed gets sent *)
      let rec read () =
        Stream.read
          (Message.client_stream response)
          ~data:(fun data offset length _ _ ->
            Buffer.add_string received
              (Bigstringaf.substring data ~off:offset ~len:length) ;
            read () )
          ~flush:ignore
          ~ping:(fun _ _ _ -> ())
          ~pong:(fun _ _ _ -> ())
          ~close:ignore ~exn:ignore
      in
      read () ;
      let failed =
        Option.get (Dream.field response Util.Http.response_failed)
      in
      let%lwt () = Lwt_unix.with_timeout 5. (fun () -> failed) in
      Alcotest.(check string) "received" "abc" (Buffer.contents received) ;
      Lwt.return_unit )

(* but it can take as long as it wants in total *)
let test_read_slowly () =
  write_file (String.make large_size 'x') ;
  with_max_unread 0.5 (fun () ->
      let%lwt socket = connect () in
      let%lwt () =
        write socket (request "/file" ~headers:["Connection: close"])
      in
      let buffer = Bytes.create 1_000_000 in
      let started_at = Unix.gettimeofday () in
      let rec read total ~since_break =
        if since_break > 2_000_000 then
          let%lwt () = Lwt_unix.sleep 0.05 in
          read total ~since_break:0
        else
          match%lwt Lwt_unix.read socket buffer 0 1_000_000 with
          | 0 ->
              Lwt.return total
          | length ->
              read (total + length) ~since_break:(since_break + length)
      in
      let%lwt total = read 0 ~since_break:0 in
      Alcotest.(check bool)
        "takes longer than a break may" true
        (Unix.gettimeofday () -. started_at > 0.6) ;
      Alcotest.(check bool)
        (Printf.sprintf "%d bytes" total)
        true (total > large_size) ;
      write_file big ;
      close socket )

(* a file is only read as fast as its client reads it *)
let test_unread_file () =
  parts := 0 ;
  let%lwt sockets =
    Lwt_list.map_p
      (fun _ ->
        let%lwt socket = connect () in
        let%lwt () = write socket (request "/endless-file") in
        Lwt.return socket )
      (List.init clients Fun.id)
  in
  let%lwt () = Lwt_unix.sleep 0.5 in
  let first = !parts in
  let%lwt () = Lwt_unix.sleep 0.5 in
  Alcotest.(check int) "read since" first !parts ;
  Alcotest.(check bool)
    (Printf.sprintf "%d parts" first)
    true
    (first < clients * 150) ;
  let%lwt () = Lwt_list.iter_p close sockets in
  eventually
    (fun () -> Printf.sprintf "%d files not closed" !running)
    (fun () -> !running = 0)

(* the system could give a closed file's number to another one, so nothing may still be
   happening to it *)
let test_close_while_in_use () =
  write_file "abc" ;
  let%lwt fd = Lwt_unix.openfile file [O_RDONLY] 0 in
  let open_file = Util.Contents.Open_file.of_fd fd in
  let is_done = ref false in
  let slow =
    Util.Contents.Open_file.use open_file (fun _ ->
        let%lwt () = Lwt_unix.sleep 0.1 in
        is_done := true ;
        Lwt.return_unit )
  in
  Lwt.cancel slow ;
  let%lwt () = Util.Contents.Open_file.close open_file in
  Alcotest.(check bool) "was finished" true !is_done ;
  Alcotest.(check bool) "closed" true (Lwt_unix.state fd = Closed) ;
  (* again *)
  let%lwt () = Util.Contents.Open_file.close open_file in
  match%lwt
    Util.Contents.Open_file.use open_file (fun fd ->
        Lwt_unix.read fd (Bytes.create 1) 0 1 )
  with
  | _ ->
      Alcotest.fail "read from a closed file"
  | exception Unix.Unix_error (EBADF, _, _) ->
      write_file big ; Lwt.return_unit

(* it's clear whether a file can be read before the client gets an answer *)
let test_start_reading () =
  let is_closed = ref false in
  let start ?(size = 6) parts =
    is_closed := false ;
    let left = ref parts in
    let read () =
      match !left with
      | part :: rest ->
          left := rest ;
          part ()
      | [] ->
          Lwt.return_none
    in
    let close () =
      is_closed := true ;
      Lwt.return_unit
    in
    Lwt_result.catch (fun () ->
        Util.Contents.start_reading {size; read; close} )
  in
  let part data () = Lwt.return_some data in
  let check_whole name expected contents =
    let%lwt actual = Util.Contents.to_bytes (Result.get_ok contents) in
    Alcotest.(check string) name expected (Bytes.to_string actual) ;
    Alcotest.(check bool) (name ^ ": still open") false !is_closed ;
    (Result.get_ok contents).close ()
  in
  let check_failed name expected result =
    Alcotest.(check bool) name true (Result.get_error result = expected) ;
    Alcotest.(check bool) (name ^ ": closed") true !is_closed ;
    Lwt.return_unit
  in
  let%lwt () =
    start [part "abc"; part "def"] >>= check_whole "parts" "abcdef"
  in
  let%lwt () = start ~size:0 [] >>= check_whole "empty" "" in
  let%lwt () =
    start [] >>= check_failed "nothing there" Util.Contents.Wrong_size
  in
  start [(fun () -> Lwt.fail Not_found); part "abcdef"]
  >>= check_failed "can't be read" Not_found

(* the last part can take a while to be sent, but the file isn't needed for that *)
let test_close_at_end () =
  let before = open_files () in
  write_file "abc" ;
  let%lwt contents = Util.Contents.of_path file in
  Alcotest.(check int) "open" (before + 1) (open_files ()) ;
  let%lwt part = contents.read () in
  Alcotest.(check (option string)) "all of it" (Some "abc") part ;
  Alcotest.(check int) "closed" before (open_files ()) ;
  let%lwt part = contents.read () in
  Alcotest.(check (option string)) "nothing more" None part ;
  let%lwt () = contents.close () in
  write_file big ; Lwt.return_unit

let with_unread_timeout seconds f =
  let before = !Util.Contents.unread_timeout in
  Util.Contents.unread_timeout := seconds ;
  Lwt.finalize f (fun () ->
      Util.Contents.unread_timeout := before ;
      Lwt.return_unit )

(* it isn't kept open for someone who takes a break, but they still get the rest of it, if
   it's still the same *)
let test_break () =
  let before = open_files () in
  let data = String.init 300_000 (fun i -> Char.chr (i * i / 7 mod 256)) in
  let write ?(changed_at = 1000.) path data =
    Out_channel.with_open_bin path (fun oc ->
        Out_channel.output_string oc data ) ;
    Unix.utimes path changed_at changed_at
  in
  let start () =
    let path = Filename.temp_file "pegasus-disconnects-test" ".file" in
    write path data ;
    let%lwt contents = Util.Contents.of_path path in
    let%lwt part = contents.read () in
    Lwt.return (path, contents, Option.get part)
  in
  let take_a_break () =
    eventually
      (fun () -> Printf.sprintf "%d files open" (open_files ()))
      (fun () -> open_files () = before)
  in
  let check_failed name reading =
    let%lwt result = Lwt_result.catch (fun () -> reading) in
    Alcotest.(check bool) name true (Result.is_error result) ;
    Alcotest.(check int) (name ^ ": closed") before (open_files ()) ;
    Lwt.return_unit
  in
  (* what has started already is finished before the file is closed, so it can also work *)
  let check_stopped name reading =
    let%lwt _ = Lwt_result.catch (fun () -> reading) in
    Alcotest.(check int) (name ^ ": closed") before (open_files ()) ;
    Lwt.return_unit
  in
  let check_change (name, change) (path, (contents : Util.Contents.t), _) =
    change path ;
    let%lwt () = check_failed name (contents.read ()) in
    contents.close ()
  in
  let changes =
    [ ("longer", fun path -> write path (data ^ "a"))
    ; ( "other contents"
      , fun path ->
          write path ~changed_at:2000. (String.make (String.length data) 'x') )
    ; ("deleted", Sys.remove) ]
  in
  with_unread_timeout 1 (fun () ->
      let%lwt ((_, contents, first) as unchanged) = start () in
      let%lwt changed = Lwt_list.map_s (fun _ -> start ()) changes in
      let%lwt ((_, closed, _) as closed_file) = start () in
      let%lwt ((_, cancelled, _) as cancelled_file) = start () in
      let files = [unchanged; closed_file; cancelled_file] @ changed in
      (* this one isn't read at all *)
      let%lwt _ =
        Util.Contents.of_path (match unchanged with path, _, _ -> path)
      in
      let%lwt () = take_a_break () in
      let%lwt () =
        Lwt_list.iter_s
          (fun (change, file) -> check_change change file)
          (List.combine changes changed)
      in
      (* closed while they're opened again *)
      let reading = closed.read () in
      let%lwt () = closed.close () in
      let%lwt () = check_stopped "closed meanwhile" reading in
      let%lwt () = check_failed "closed before" (closed.read ()) in
      let reading = cancelled.read () in
      Lwt.cancel reading ;
      let%lwt () = cancelled.close () in
      let%lwt () = take_a_break () in
      let%lwt () = check_stopped "cancelled" reading in
      let%lwt second = contents.read () >|= Option.get in
      let%lwt () = take_a_break () in
      let read = first ^ second in
      let%lwt rest =
        Util.Contents.to_bytes
          {contents with size= contents.size - String.length read}
      in
      Alcotest.(check bool)
        "the same file" true
        (read ^ Bytes.to_string rest = data) ;
      Alcotest.(check int) "closed at the end" before (open_files ()) ;
      List.iter
        (fun (path, _, _) -> if Sys.file_exists path then Sys.remove path)
        files ;
      Lwt.return_unit )

(* even if there's nothing to wait for, others get their turn after each part *)
let test_file_takes_turns () =
  let turns = ref 0 and is_done = ref false in
  let rec take_turns () =
    if !is_done then Lwt.return_unit
    else (
      incr turns ;
      let%lwt () = Lwt.pause () in
      take_turns () )
  in
  Lwt.async take_turns ;
  let left = ref 100 in
  let%lwt () =
    Util.Contents.iter
      (fun _ -> Lwt.return_unit)
      { size= 100
      ; read=
          (fun () ->
            if !left = 0 then Lwt.return_none
            else (decr left ; Lwt.return_some "a") )
      ; close= Lwt.return }
  in
  is_done := true ;
  Alcotest.(check bool) (Printf.sprintf "%d turns" !turns) true (!turns >= 100) ;
  Lwt.return_unit

let test_close_frame () =
  told := 0 ;
  let%lwt socket = connect () in
  let%lwt () = write socket (upgrade ()) in
  let%lwt _ = Lwt_unix.read socket (Bytes.create 1000) 0 1000 in
  let%lwt () = write socket "\x88\x82\x00\x00\x00\x00\x03\xe8" in
  let%lwt rest =
    Lwt_unix.with_timeout 5. (fun () -> read_until_closed socket)
  in
  Alcotest.(check string) "close frame" "\x88\x02\x03\xe8" rest ;
  Alcotest.(check int) "handler told" 1 !told ;
  close socket

(* connections that arrive while no more files can be opened have to wait, but
   still get a response afterwards. only macos closes them instead *)
let test_out_of_files () =
  let if_open closed f =
    try%lwt f ()
    with Unix.Unix_error ((ECONNRESET | EPIPE), _, _) -> Lwt.return closed
  in
  let limits = Core_unix.RLimit.(get num_file_descriptors) in
  Core_unix.RLimit.(
    set num_file_descriptors
      {limits with cur= Limit (Int64.of_int (open_files () + 50))} ) ;
  let rec use_up files =
    match Unix.openfile "/dev/null" [O_RDONLY] 0 with
    | file ->
        use_up (file :: files)
    | exception Unix.Unix_error (EMFILE, _, _) ->
        files
  in
  let files = use_up [] in
  let restore () =
    List.iter Unix.close (List.tl files) ;
    Core_unix.RLimit.(set num_file_descriptors limits)
  in
  let%lwt socket =
    Lwt.finalize
      (fun () ->
        (* leaves room for this end of the connection only *)
        Unix.close (List.hd files) ;
        let%lwt socket = connect () in
        let%lwt () =
          if_open () (fun () ->
              write socket (request "/small" ~headers:["Connection: close"]) )
        in
        let%lwt () = Lwt_unix.sleep 0.2 in
        Lwt.return socket )
      (fun () -> restore () ; Lwt.return_unit)
  in
  let%lwt response =
    if_open "" (fun () ->
        Lwt_unix.with_timeout 5. (fun () -> read_until_closed socket) )
  in
  if response <> "" || Sys.file_exists "/proc/self" then
    Alcotest.(check bool)
      response true
      (String.starts_with response ~prefix:"HTTP/1.1 200") ;
  let%lwt () = close socket in
  test_whole "/big" 5_000_000 ()

let did = "did:plc:disconnectstest"

(* a repo of about 6 MB, where handlers look for it *)
let with_repo f () =
  let data = Filename.temp_file "pegasus-disconnects-test" ".db" in
  let remove () =
    List.iter
      (fun file ->
        List.iter
          (fun suffix -> try Sys.remove (file ^ suffix) with Sys_error _ -> ())
          [""; "-wal"; "-shm"] )
      [data; Util.Constants.user_db_filepath did]
  in
  remove () ;
  let%lwt db =
    Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ data))
  in
  Lwt.finalize
    (fun () ->
      let%lwt () = Migrations.run_migrations Data_store db in
      Data_store.pool := Some db ;
      let%lwt () =
        Data_store.create_actor db ~did ~handle:"disconnects-test.invalid"
          ~email:"test@example.invalid" ~password:"test-only"
          ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
          ~kem_key:
            Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
      in
      Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
      let%lwt repo = Repository.load did in
      let%lwt _ = Repository.put_initial_commit repo in
      let create text i : Repository.repo_write =
        Create
          { type'= "com.atproto.repo.applyWrites#create"
          ; collection= "app.test.text"
          ; rkey= Some (Printf.sprintf "%d-%d" i (String.length text))
          ; value=
              Repository.Lex.repo_record_of_yojson
                (`Assoc
                   [("$type", `String "app.test.text"); ("text", `String text)]
                )
              |> Result.get_ok }
      in
      let%lwt repo = Repository.load did in
      let%lwt _ =
        Repository.apply_writes repo
          (List.init 100 (create chunk) @ List.init 900 (create "short"))
          None
      in
      f () )
    (fun () ->
      Data_store.pool := None ;
      Hashtbl.remove User_store.pool_cache did ;
      let%lwt () = Util.Sqlite.close db in
      remove () ; Lwt.return_unit )

(* a client that only takes a little at a time *)
let connect_slow () =
  let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
  Lwt_unix.setsockopt_int socket SO_RCVBUF 4096 ;
  let%lwt () =
    Lwt_unix.connect socket (ADDR_INET (Unix.inet_addr_loopback, port))
  in
  Lwt.return socket

let rec wait_until_same ?last f =
  let value = f () in
  if last = Some value && value > 0 then Lwt.return value
  else
    let%lwt () = Lwt_unix.sleep 0.3 in
    wait_until_same ~last:value f

(* a handler shouldn't get anything ready for a client that has left *)
let test_nothing_more leave () =
  let%lwt socket = connect_slow () in
  let%lwt () = write socket (request "/endless") in
  let%lwt before = wait_until_same (fun () -> !written) in
  let%lwt () = leave socket in
  let%lwt () =
    eventually (fun () -> "handler still running") (fun () -> !running = 0)
  in
  Alcotest.(check int) "written" before !written ;
  Lwt.return_unit

(* downloads need another database connection, which has to be closed too *)
let test_repo =
  with_repo (fun () ->
      let download = request ("/repo?did=" ^ did) in
      let whole () =
        let%lwt socket = connect () in
        let%lwt () =
          write socket
            (request ~headers:["Connection: close"] ("/repo?did=" ^ did))
        in
        let%lwt response = read_until_closed socket in
        let%lwt () = close socket in
        Lwt.return (body_of_chunks response)
      in
      let%lwt first = whole () in
      Alcotest.(check bool) "large" true (String.length first > 5_000_000) ;
      let files = open_files () in
      let%lwt () = leaves ~read:false download () in
      let%lwt () = leaves download () in
      let%lwt again = Lwt_list.map_p whole (List.init clients ignore) in
      Alcotest.(check bool)
        "same repo" true
        (List.for_all (String.equal first) again) ;
      eventually
        (fun () ->
          Printf.sprintf "%d files open instead of %d" (open_files ()) files )
        (fun () -> open_files () <= files) )

(* slow clients. what's read ahead for all of them together is limited, and they still get
   the whole repo once they go on *)
let test_waiting =
  let default = !Util.Read_ahead.max_total_size in
  with_repo (fun () ->
      let is_done = ref false in
      Lwt.finalize
        (fun () ->
          let max_size = 2 * !Repository.max_part_size in
          Util.Read_ahead.max_total_size := max_size ;
          let largest = ref 0 in
          let rec watch () =
            largest := max !largest !Util.Read_ahead.total_size ;
            if !is_done then Lwt.return_unit
            else
              let%lwt () = Lwt_unix.sleep 0.001 in
              watch ()
          in
          let watching = watch () in
          let start () =
            let%lwt socket = connect_slow () in
            let%lwt () =
              write socket
                (request ~headers:["Connection: close"] ("/repo?did=" ^ did))
            in
            Lwt.return socket
          in
          let%lwt sockets = Lwt_list.map_p start (List.init clients ignore) in
          let%lwt kept =
            wait_until_same (fun () -> Hashtbl.length Util.Read_ahead.kept)
          in
          if kept = 0 || kept >= clients then
            Alcotest.failf "something kept for %d of %d" kept clients ;
          let finish socket =
            Lwt_unix.setsockopt_int socket SO_RCVBUF 1_000_000 ;
            let%lwt response = read_until_closed socket in
            let%lwt () = close socket in
            Lwt.return (body_of_chunks response)
          in
          let%lwt repos = Lwt_list.map_p finish sockets in
          let%lwt repo = Repository.load did in
          let%lwt expected = Car.collect_stream (Repository.export_car repo) in
          List.iter
            (fun repo ->
              Alcotest.(check bool)
                "same repo" true
                (String.equal repo (Bytes.to_string expected)) )
            repos ;
          is_done := true ;
          let%lwt () = watching in
          if !largest > max_size then Alcotest.failf "%d bytes kept" !largest ;
          Alcotest.(check int) "nothing left" 0 !Util.Read_ahead.total_size ;
          Lwt.return_unit )
        (fun () ->
          is_done := true ;
          Util.Read_ahead.max_total_size := default ;
          Lwt.return_unit ) )

(* an import that stops in the middle changes nothing, and doesn't leave anything
   behind *)
let test_import =
  with_repo (fun () ->
      let download () =
        let%lwt repo = Repository.load did in
        let stream = Repository.export_car repo in
        Lwt.map Bytes.to_string (Car.collect_stream stream)
      in
      let%lwt repo = download () in
      let half = String.sub repo 0 (String.length repo / 2) in
      let send headers =
        request "/import" ~meth:"POST"
          ~headers:
            (("Authorization: Bearer " ^ fst (Jwt.generate_jwt did)) :: headers)
        ^ half
      in
      let upload =
        send [Printf.sprintf "Content-Length: %d" (String.length repo)]
      in
      let check_status name status socket =
        let%lwt response = Lwt_io.(read_line (of_fd ~mode:input socket)) in
        Alcotest.(check string) name ("HTTP/1.1 " ^ status) response ;
        Lwt.return_unit
      in
      let files = open_files () in
      let nothing_left () =
        let%lwt () =
          eventually
            (fun () ->
              Printf.sprintf "%d files open instead of %d, %d handlers running"
                (open_files ()) files !running )
            (fun () -> open_files () <= files && !running = 0)
        in
        Alcotest.(check int) "places" 0 (Space.Spool.count did) ;
        let%lwt now = download () in
        Alcotest.(check bool) "same repo" true (String.equal repo now) ;
        Lwt.return_unit
      in
      (* macos can lose a reset if there's still data on the way before it. the server
         wouldn't know that the client is gone then *)
      let%lwt () = leaves ~read:false ~after:1. upload () in
      let%lwt () = nothing_left () in
      let start () =
        let%lwt socket = connect () in
        let%lwt () = write socket upload in
        Lwt.return socket
      in
      (* too many at once *)
      let%lwt sockets =
        Lwt_list.map_p start (List.init clients Fun.id |> List.map ignore)
      in
      let%lwt () =
        eventually
          (fun () -> "they didn't start")
          (fun () -> Space.Spool.count did = clients)
      in
      let%lwt socket = start () in
      let%lwt () = check_status "one more" "429 Too Many Requests" socket in
      let%lwt () = Lwt_list.iter_p close (socket :: sockets) in
      let%lwt () = nothing_left () in
      (* one that sends nothing more *)
      let stall = !Space.Archive.max_stall in
      Space.Archive.max_stall := 0.2 ;
      let%lwt socket = start () in
      let%lwt () = check_status "stalled" "400 Bad Request" socket in
      Space.Archive.max_stall := stall ;
      let%lwt () = close socket in
      nothing_left () )

let check_no_readers () =
  Alcotest.(check int) "readers left" 0 (Hashtbl.length User_store.readers) ;
  Alcotest.(check int) "locks left" 0 (Hashtbl.length User_store.reader_locks)

(* simultaneous downloads should all get further, not one after the other *)
let test_turns =
  with_repo (fun () ->
      let received = Array.make clients 0 and at_first_end = ref None in
      let export i =
        let%lwt user_db, close = User_store.open_reader did in
        let%lwt repo = Repository.load ~user_db did in
        let stream = Repository.export_car repo in
        let%lwt () =
          Lwt_seq.iter
            (fun chunk -> received.(i) <- received.(i) + Bytes.length chunk)
            stream
        in
        if !at_first_end = None then at_first_end := Some (Array.copy received) ;
        close ()
      in
      let%lwt () = Lwt_list.iter_p export (List.init clients Fun.id) in
      let total = received.(0) in
      Alcotest.(check (array int))
        "all are complete" (Array.make clients total) received ;
      Array.iter
        (fun bytes ->
          if bytes < total / 2 then
            Alcotest.failf "one had %d of %d bytes when another was done" bytes
              total )
        (Option.get !at_first_end) ;
      check_no_readers () ;
      Lwt.return_unit )

(* a network only reads from the database twice at the same time, unless that takes long *)
let test_two_turns =
  with_repo (fun () ->
      let promise, resolver = Lwt.wait () in
      let slow =
        List.init 2 (fun i ->
            Repository.with_export_turn (fun () ->
                Lwt.map (fun () -> i) promise ) )
      in
      let start ?ip () =
        let%lwt repo = Repository.load did in
        Repository.export_car ?ip repo |> Lwt_seq.iter ignore
      in
      let download = start () in
      let%lwt () =
        Lwt_unix.with_timeout 0.5 (fun () -> start ~ip:"10.0.0.1" ())
      in
      Alcotest.(check bool) "has to wait" true (Lwt.is_sleeping download) ;
      let%lwt () = Lwt_unix.with_timeout 5. (fun () -> download) in
      Alcotest.(check bool)
        "slow ones go on" true
        (List.for_all Lwt.is_sleeping slow) ;
      Lwt.wakeup_later resolver () ;
      let%lwt results = Lwt.all slow in
      Alcotest.(check (list int)) "results" [0; 1] results ;
      Lwt.return_unit )

(* the repo has 1000 records, but only two different ones *)
let test_repeated_records =
  with_repo (fun () ->
      let%lwt store = User_store.connect did in
      let%lwt all = User_store.get_all_record_cids store in
      Alcotest.(check int) "records" 1000 (List.length all) ;
      let%lwt records =
        User_store.get_records_by_cids store (List.map snd all)
      in
      Alcotest.(check int) "read" 2 (List.length records) ;
      List.iter
        (fun (cid, data) ->
          Alcotest.(check string)
            "content" (Cid.to_string cid)
            (Cid.to_string (Cid.create Dcbor data)) )
        records ;
      Lwt.return_unit )

(* a download that goes on after the account was deleted shouldn't be shared with
   one that starts after it came back *)
let test_deleted_repo =
  with_repo (fun () ->
      let commit store =
        let%lwt commit = User_store.get_commit store in
        Lwt.return (Cid.to_string (fst (Option.get commit)))
      in
      let%lwt earlier, close_earlier = User_store.open_reader did in
      let%lwt earlier_commit = commit earlier in
      let received = ref 0 in
      let%lwt repo = Repository.load ~user_db:earlier did in
      let%lwt rest =
        let rec skip n stream =
          if n = 0 then Lwt.return stream
          else
            match%lwt stream () with
            | Lwt_seq.Cons (chunk, rest) ->
                received := !received + Bytes.length chunk ;
                skip (n - 1) rest
            | Nil ->
                Alcotest.fail "the repo is too small"
        in
        skip 10 (Repository.export_car repo)
      in
      let%lwt current = User_store.connect did in
      Hashtbl.remove User_store.pool_cache did ;
      let%lwt () = Util.Sqlite.close current.db in
      let file = Util.Constants.user_db_filepath did in
      List.iter
        (fun suffix -> try Sys.remove (file ^ suffix) with Sys_error _ -> ())
        [""; "-wal"; "-shm"] ;
      Util.mkfile_p file ~perm:0o644 ;
      let%lwt repo = Repository.load ~create:true did in
      let%lwt _ = Repository.put_initial_commit repo in
      let%lwt store, close = User_store.open_reader did in
      let%lwt shared, close_shared = User_store.open_reader did in
      let%lwt new_commit = commit store in
      Alcotest.(check bool) "other repo" true (new_commit <> earlier_commit) ;
      Alcotest.(check bool) "shared" true (store == shared) ;
      let%lwt () = close () in
      (* a download that's going on isn't affected, however many queries it needs *)
      let%lwt commits =
        Lwt_list.map_s commit (List.init 100 (Fun.const earlier))
      in
      Alcotest.(check bool)
        "still the same" true
        (List.for_all (String.equal earlier_commit) commits) ;
      let%lwt () =
        Lwt_seq.iter
          (fun chunk -> received := !received + Bytes.length chunk)
          rest
      in
      Alcotest.(check bool) "whole repo" true (!received > 5_000_000) ;
      let%lwt () = close_earlier () in
      let%lwt commit = commit shared in
      Alcotest.(check string) "still open" new_commit commit ;
      let%lwt () = close_shared () in
      check_no_readers () ; Lwt.return_unit )

let with_errors f =
  let hook = !Lwt.async_exception_hook and errors = ref [] in
  (Lwt.async_exception_hook := fun exn -> errors := exn :: !errors) ;
  Lwt.finalize
    (fun () -> f errors)
    (fun () ->
      Lwt.async_exception_hook := hook ;
      Lwt.return_unit )

let is_complete response = String.ends_with response ~suffix:"\r\n0\r\n\r\n"

(* a client can only tell that something's missing if the response doesn't end like
   others *)
let test_failing path ~received ~reported () =
  with_errors (fun errors ->
      let files = open_files () in
      let%lwt socket = connect () in
      let%lwt () = write socket (request path) in
      let%lwt response =
        Lwt_unix.with_timeout 5. (fun () -> read_until_closed socket)
      in
      Alcotest.(check bool) "complete" false (is_complete response) ;
      let count =
        String.fold_left (fun n c -> if c = 'y' then n + 1 else n) 0 response
      in
      Alcotest.(check int) "received" received count ;
      Alcotest.(check int) "reported" reported (List.length !errors) ;
      let%lwt () = close socket in
      eventually
        (fun () ->
          Printf.sprintf "%d files open instead of %d" (open_files ()) files )
        (fun () -> open_files () <= files) )

(* a repo that loses all of its records while it's sent, which only works if there's
   enough room to keep them *)
let test_changed_repo ~max_size =
  with_repo (fun () ->
      let default = !Replaced_records.max_repo_size in
      Replaced_records.max_repo_size := max_size ;
      let%lwt socket = connect () in
      let%lwt () =
        write socket
          (request ~headers:["Connection: close"] ("/repo?did=" ^ did))
      in
      let first = Bytes.create 1000 in
      let%lwt length = Lwt_unix.read socket first 0 1000 in
      let%lwt repo = Repository.load did in
      let%lwt all = User_store.get_all_record_cids repo.db in
      let delete (path, _) : Repository.repo_write =
        Delete
          { type'= "com.atproto.repo.applyWrites#delete"
          ; collection= "app.test.text"
          ; rkey= List.nth (String.split_on_char '/' path) 1
          ; swap_record= None }
      in
      let%lwt _ = Repository.apply_writes repo (List.map delete all) None in
      let%lwt rest = read_until_closed socket in
      Replaced_records.max_repo_size := default ;
      let response = Bytes.sub_string first 0 length ^ rest in
      let is_kept = max_size > 0 in
      Alcotest.(check bool) "complete" is_kept (is_complete response) ;
      Alcotest.(check bool)
        "whole repo" is_kept
        (String.length response > 6_000_000) ;
      let%lwt () = close socket in
      eventually
        (fun () -> "still keeps something")
        (fun () ->
          Hashtbl.length Replaced_records.repos = 0
          && !Replaced_records.total_size = 0
          && Hashtbl.length User_store.readers = 0 ) )

let test_other_errors () =
  with_errors (fun errors ->
      let%lwt res = Util.Http.stream (fun _ -> Lwt.fail Not_found) in
      let%lwt body = Dream.body res in
      Alcotest.(check string) "body" "" body ;
      Alcotest.(check bool) "still reported" true (!errors = [Not_found]) ;
      Lwt.return_unit )

let () =
  Dream.initialize_log ~enable:false () ;
  let test name f =
    Alcotest.test_case name `Quick (fun () ->
        Lwt_main.run (Lwt_unix.with_timeout 30. f) )
  in
  (* the next test may count the open files, and the server still has to close some *)
  let test_and_close name f =
    test name (fun () ->
        let before = open_files () in
        let%lwt () = f () in
        eventually
          (fun () ->
            Printf.sprintf "%d files left open" (open_files () - before) )
          (fun () -> open_files () <= before) )
  in
  Lwt.async (fun () -> Util.Http.serve ~interface:"127.0.0.1" ~port routes) ;
  Lwt_main.run
    (let rec wait () =
       try%lwt Lwt.bind (connect ()) close
       with Unix.Unix_error (ECONNREFUSED, _, _) ->
         let%lwt () = Lwt_unix.sleep 0.01 in
         wait ()
     in
     let%lwt () = wait () in
     (* the first test counts open files, and the server still has to close this one *)
     Lwt_unix.sleep 0.2 ) ;
  let get ?read ?expect_told path =
    test path (leaves ?read ?expect_told (request path))
  in
  let all = 2 * clients in
  write_file big ;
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
        ; get "/file"
        ; get "/file" ~read:false
        ; get "/endless-file"
        ; get "/single-part"
        ; get "/single-part" ~read:false
        ; test "nothing more after closing" (test_nothing_more close)
        ; test "nothing more after a reset" (test_nothing_more reset)
        ; test "repo" test_repo
        ; test "websocket" (leaves (upgrade ()) ~expect_told:all)
        ; test "half an upload"
            (test_upload ["Content-Length: 10000"] (String.make 5000 'a'))
        ; test "half a chunked upload"
            (test_upload
               ["Transfer-Encoding: chunked"]
               ("2710\r\n" ^ String.make 5000 'a') )
        ; test "half an import" test_import ] )
    ; ( "clients that stay"
      , [ test "whole response" (test_whole "/big" 5_000_000)
        ; test "whole stream" (test_whole "/stream" 6_000_000)
        ; test "old http versions" test_old_http
        ; test "ending both sides" test_shut_down
        ; test "whole file" (test_whole "/file" 5_000_000)
        ; test "close frame" test_close_frame
        ; test "out of files" test_out_of_files ] )
    ; ( "files"
      , [ test_and_close "sizes" test_file
        ; test_and_close "shorter than expected" test_short_file
        ; test_and_close "not read" test_unread_file
        ; test_and_close "never read" test_never_read
        ; test_and_close "end is never read" test_end_not_read
        ; test_and_close "read slowly" test_read_slowly
        ; test_and_close "started" test_start_reading
        ; test_and_close "closed at the end" test_close_at_end
        ; test_and_close "opened again" test_break
        ; test_and_close "closed while it's used" test_close_while_in_use
        ; test_and_close "take turns" test_file_takes_turns ] )
    ; ( "simultaneous downloads"
      , [ test "take turns" test_turns
        ; test "waiting clients" test_waiting
        ; test "two turns" test_two_turns
        ; test "repeated records" test_repeated_records
        ; test "deleted repo" test_deleted_repo ] )
    ; ( "handlers"
      , [ test "other errors" test_other_errors
        ; test "failing" (test_failing "/failing" ~received:60_000 ~reported:1)
        ; test "incomplete"
            (test_failing "/incomplete" ~received:60_000 ~reported:0)
        ; test "failing at once"
            (test_failing "/failing-at-once" ~received:0 ~reported:1)
        ; test "changed repo" (test_changed_repo ~max_size:16_000_000)
        ; test "changed repo without room" (test_changed_repo ~max_size:0) ] )
    ]
