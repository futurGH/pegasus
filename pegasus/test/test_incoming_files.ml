(* files that clients send, who can be slow, leave, or send many at once *)

open Alcotest
open Pegasus

let () = Sys.(set_signal sigpipe Signal_ignore)

let mb = 1024 * 1024

let max_size = 3 * mb

let content size = String.init size (fun i -> Char.chr (i * i / 7 mod 251))

let dir = Filename.concat Util.Constants.data_dir "incoming"

(* the handlers that have a file, and what happened to all of them *)
let running = ref 0

let results = ref []

let hold = ref Lwt.return_unit

let time_limit = ref 60.

let stays_here = ref true

let receive req =
  let owner = Dream.param req "owner" in
  let app = Dream.query req "app" in
  let file =
    Util.Temp_file.create ~has_name:!stays_here ~is_hashed:true ~prefix:".file-"
      dir
  in
  incr running ;
  Lwt.finalize
    (fun () ->
      try%lwt
        let%lwt () =
          Incoming_file.receive req file ~owner ~app ~what:"file" ~max_size
            ~max_duration:!time_limit
        in
        results := `Received :: !results ;
        let%lwt () = !hold in
        Dream.respond
          (Digest.to_hex (Digest.string (Util.Temp_file.sha256 file)))
      with exn ->
        results := `Failed :: !results ;
        Errors.exn_to_response exn )
    (fun () ->
      let%lwt () = Util.Temp_file.close file in
      decr running ; Lwt.return_unit )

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
  let rec go offset =
    if offset = String.length data then Lwt.return_unit
    else
      let%lwt length =
        Lwt_unix.write_string socket data offset (String.length data - offset)
      in
      go (offset + length)
  in
  go 0

(* the status and the body *)
let read_response socket =
  let input = Lwt_io.of_fd ~mode:Input ~close:Lwt.return socket in
  let%lwt response = Lwt_io.read input in
  match Str.bounded_split (Str.regexp_string "\r\n\r\n") response 2 with
  | [head; body] ->
      Lwt.return (int_of_string (String.sub head 9 3), body)
  | _ ->
      failf "not a response: %S" response

let head ?(owner = "a") ?app encoding =
  Printf.sprintf
    "POST /%s%s HTTP/1.1\r\nHost: a\r\nConnection: close\r\n%s\r\n\r\n" owner
    (Option.fold app ~none:"" ~some:(( ^ ) "?app="))
    encoding

let with_length size = Printf.sprintf "Content-Length: %d" size

let chunked = "Transfer-Encoding: chunked"

let in_chunks data =
  let rec go offset =
    let size = min 50_000 (String.length data - offset) in
    let chunk =
      Printf.sprintf "%x\r\n%s\r\n" size (String.sub data offset size)
    in
    if size = 0 then [chunk] else chunk :: go (offset + size)
  in
  String.concat "" (go 0)

let hash data =
  Digestif.SHA256.(to_raw_string (digest_string data))
  |> Digest.string |> Digest.to_hex

(* starts sending a file, and returns how to get the response *)
let start ?owner ?app ?(chunks = false) ?sends data =
  let%lwt socket = connect () in
  let whole =
    if chunks then head ?owner ?app chunked ^ in_chunks data
    else head ?owner ?app (with_length (String.length data)) ^ data
  in
  let sends = Option.value sends ~default:(String.length whole) in
  let%lwt () = write socket (String.sub whole 0 sends) in
  let finish () =
    let%lwt () =
      write socket (String.sub whole sends (String.length whole - sends))
    in
    let%lwt response = read_response socket in
    let%lwt () = Lwt_unix.close socket in
    Lwt.return response
  in
  Lwt.return (socket, finish)

let send ?owner ?app ?chunks data =
  let%lwt _, finish = start ?owner ?app ?chunks data in
  finish ()

let eventually what is_true =
  let rec go left =
    if is_true () then Lwt.return_unit
    else if left = 0 then fail (what ())
    else
      let%lwt () = Lwt_unix.sleep 0.01 in
      go (left - 1)
  in
  go 500

let open_files () = Array.length (Sys.readdir "/dev/fd")

let waiting () =
  let count (turns : Util.Turns.t) =
    List.concat_map
      (fun ({members; _} : Util.Turns.group) -> members)
      turns.waiting
    |> List.length
  in
  count Incoming_file.turns + count Incoming_file.app_turns

(* nothing is left once everyone is done *)
let check_nothing_left () =
  let%lwt () =
    eventually
      (fun () -> Printf.sprintf "%d handlers are left" !running)
      (fun () -> !running = 0)
  in
  let files = if Sys.file_exists dir then Sys.readdir dir else [||] in
  check (array string) "no files" [||] files ;
  check int "no turns" 0 (List.length Incoming_file.turns.running) ;
  check int "no turns of apps" 0 (List.length Incoming_file.app_turns.running) ;
  check int "nobody waits" 0 (waiting ()) ;
  Lwt.return_unit

let set variable value f =
  let before = !variable in
  variable := value ;
  Lwt.finalize f (fun () ->
      variable := before ;
      Lwt.return_unit )

let response = pair int string

let test_sizes () =
  Lwt_list.iter_s
    (fun size ->
      let data = content size in
      Lwt_list.iter_s
        (fun chunks ->
          let name = Printf.sprintf "%d, %b" size chunks in
          let%lwt actual = send ~chunks data in
          check response name (200, hash data) actual ;
          check_nothing_left () )
        [false; true] )
    [0; 1; 150 * 1024; (150 * 1024) + 1; mb; max_size]

let test_too_large () =
  let refused =
    (413, {|{"error":"PayloadTooLarge","message":"request entity too large"}|})
  in
  let check_refused name =
    Lwt_list.iter_s
      (fun chunks ->
        let%lwt actual = send ~chunks (content (max_size + 1)) in
        check response (Printf.sprintf "%s, %b" name chunks) refused actual ;
        check_nothing_left () )
      [false; true]
  in
  let%lwt () = check_refused "too large" in
  (* that's still what's wrong with it if there's no space for it either *)
  set Util.Temp_file.spare_space (1 lsl 60) (fun () ->
      let%lwt socket = connect () in
      let%lwt () = write socket (head (with_length (max_size + 1))) in
      let%lwt actual = read_response socket in
      check response "without space" refused actual ;
      let%lwt () = Lwt_unix.close socket in
      check_nothing_left () )

(* they can leave at any time *)
let test_clients_that_leave () =
  let leave how chunks size =
    results := [] ;
    let%lwt socket, _ = start ~chunks ~sends:size (content max_size) in
    let%lwt () = Lwt_unix.sleep 0.05 in
    check int "has started" 1 !running ;
    if how = `Reset then Lwt_unix.setsockopt_optint socket SO_LINGER (Some 0) ;
    let%lwt () = Lwt_unix.close socket in
    let%lwt () = check_nothing_left () in
    check bool "failed" true (!results = [`Failed]) ;
    Lwt.return_unit
  in
  Lwt_list.iter_s
    (fun size ->
      let%lwt () = leave `Close false size in
      let%lwt () = leave `Reset false size in
      let%lwt () = leave `Close true size in
      leave `Reset true size )
    [200; 100_000; mb; max_size - 1]

let too_slow =
  ( 400
  , {|{"error":"InvalidRequest","message":"it took too long to get the file"}|}
  )

let test_slow_clients () =
  let data = content mb in
  let send_slowly pause =
    let%lwt socket = connect () in
    let whole = head (with_length mb) ^ data in
    let parts = 10 in
    let size = (String.length whole + parts - 1) / parts in
    let%lwt () =
      Lwt_list.iter_s
        (fun i ->
          let start = i * size in
          let%lwt () = Lwt_unix.sleep pause in
          (* it could have been refused already *)
          try%lwt
            write socket
              (String.sub whole start (min size (String.length whole - start)))
          with Unix.Unix_error _ -> Lwt.return_unit )
        (List.init parts Fun.id)
    in
    let%lwt response = read_response socket in
    let%lwt () = Lwt_unix.close socket in
    Lwt.return response
  in
  let%lwt () =
    set Incoming_file.max_stall 0.2 (fun () ->
        let%lwt actual = send_slowly 0.05 in
        check response "goes on" (200, hash data) actual ;
        let%lwt _, finish = start ~sends:500_000 data in
        let%lwt () = Lwt_unix.sleep 0.4 in
        let%lwt status, body =
          try%lwt finish () with Unix.Unix_error _ -> Lwt.return too_slow
        in
        check response "stops" too_slow (status, body) ;
        check_nothing_left () )
  in
  set time_limit 0.3 (fun () ->
      let%lwt actual = send_slowly 0.05 in
      check response "takes too long" too_slow actual ;
      check_nothing_left () )

let large = content (2 * mb)

let small = content mb

(* a file needs a turn once this much of it has arrived. what isn't read before it gets one has
   to fit into the system's buffers, which are small on macos *)
let enough = mb + 150_000

let is_large_enough f = set Incoming_file.max_small_size mb f

(* clients that start to send a large file, and then nothing *)
let start_many ?owner ?app count =
  let count_all () = List.length Incoming_file.turns.running + waiting () in
  let%lwt started =
    Lwt_list.map_s
      (fun _ ->
        let before = count_all () in
        let%lwt started = start ?owner ?app ~sends:enough large in
        (* or a later one could get the turn *)
        let%lwt () =
          eventually
            (fun () -> "neither has a turn nor waits for one")
            (fun () -> count_all () > before)
        in
        Lwt.return started )
      (List.init count Fun.id)
  in
  Lwt.return (List.map snd started)

let wait_for name turns waiting_for =
  let running () = List.length Incoming_file.turns.running in
  eventually
    (fun () ->
      Printf.sprintf "%s: %d turns, %d waiting" name (running ()) (waiting ()) )
    (fun () -> running () = turns && waiting () = waiting_for)

let check_sent name ?owner ?app data =
  let%lwt actual = send ?owner ?app data in
  check response name (200, hash data) actual ;
  Lwt.return_unit

let finish_all name finish =
  Lwt_list.iter_p
    (fun finish ->
      let%lwt actual = finish () in
      check response name (200, hash large) actual ;
      Lwt.return_unit )
    finish

(* large ones have to wait if there are many from the same account. small ones don't, and
   apps can't take all of the turns, or all of those that they share *)
let test_turns () =
  is_large_enough
  @@ fun () ->
  let%lwt first = start_many ~app:"x" 5 in
  let%lwt () = wait_for "one app" 3 2 in
  let%lwt () = check_sent "another app" ~app:"y" large in
  let%lwt second = start_many ~app:"y" 5 in
  let%lwt () = wait_for "two apps" 6 4 in
  let%lwt third = start_many ~app:"z" 1 in
  let%lwt () = wait_for "three apps" 6 5 in
  let%lwt () = check_sent "the owner" large in
  let%lwt () = check_sent "someone else's app" ~owner:"b" ~app:"x" large in
  let%lwt () = check_sent "small ones" ~app:"x" small in
  let%lwt own = start_many 6 in
  let%lwt () = wait_for "both" 10 7 in
  let%lwt () = check_sent "small ones" small in
  let%lwt () = check_sent "someone else" ~owner:"b" large in
  (* one of an app is done, so another one of an app is next *)
  let%lwt () = finish_all "first" [List.hd first] in
  let%lwt () = wait_for "after one" 10 6 in
  let%lwt () = finish_all "all" (List.tl first @ second @ third @ own) in
  check_nothing_left ()

let too_many =
  ( 429
  , {|{"error":"RateLimitExceeded","message":"too many large files are being sent for this account at the same time. try again once some of them are done"}|}
  )

(* only some can wait, and the others are told at once *)
let test_many_waiting () =
  is_large_enough
  @@ fun () ->
  set Incoming_file.max_waiting 4
  @@ fun () ->
  let refused name ?app () =
    let%lwt socket, _ = start ?app ~sends:enough large in
    let%lwt actual =
      Lwt_unix.with_timeout 5. (fun () -> read_response socket)
    in
    check response name too_many actual ;
    Lwt_unix.close socket
  in
  let%lwt first = start_many ~app:"x" 5 in
  let%lwt () = wait_for "one app" 3 2 in
  let%lwt () = refused "half of the places" ~app:"x" () in
  let%lwt second = start_many ~app:"y" 5 in
  let%lwt () = wait_for "two apps" 6 4 in
  let%lwt () = refused "all of the places of apps" ~app:"z" () in
  let%lwt own = start_many 8 in
  let%lwt () = wait_for "all" 10 8 in
  let%lwt () = refused "all of the places" () in
  let%lwt () = check_sent "someone else" ~owner:"b" large in
  let%lwt () = check_sent "small ones" small in
  let%lwt () = finish_all "all" (first @ second @ own) in
  check_nothing_left ()

(* the time it waits doesn't count as its own. if that's too long, it's told *)
let test_waiting () =
  is_large_enough
  @@ fun () ->
  set time_limit 0.8
  @@ fun () ->
  set Incoming_file.max_wait 2.
  @@ fun () ->
  let release, wake = Lwt.wait () in
  set hold release
  @@ fun () ->
  let%lwt holding =
    Lwt_list.map_s (fun _ -> Lwt.map snd (start large)) (List.init 10 Fun.id)
  in
  let%lwt () = wait_for "all have a turn" 10 0 in
  (* they leave without a word *)
  let%lwt () =
    Lwt_list.iter_s
      (fun app ->
        let%lwt socket, _ = start ?app ~sends:enough large in
        Lwt_unix.close socket )
      [None; None; Some "x"; Some "x"]
  in
  let%lwt () = wait_for "they still wait" 10 4 in
  let%lwt late, _ = start ~sends:enough large in
  let%lwt late_app, _ = start ~app:"x" ~sends:enough large in
  let started_at = Unix.gettimeofday () in
  let%lwt () =
    Lwt_list.iter_p
      (fun socket ->
        let%lwt actual = read_response socket in
        check response "waited too long" too_many actual ;
        let waited = Unix.gettimeofday () -. started_at in
        if waited < 1.5 then failf "waited for %.1f s" waited ;
        Lwt_unix.close socket )
      [late; late_app]
  in
  let%lwt () = wait_for "nobody waits" 10 0 in
  let%lwt _, in_time = start ~sends:enough large in
  let%lwt () = wait_for "one waits" 10 1 in
  let%lwt () = Lwt_unix.sleep 1. in
  Lwt.wakeup wake () ;
  let%lwt () = finish_all "gets its turn" (in_time :: holding) in
  check_nothing_left ()

(* an app needs two turns, but doesn't wait twice as long *)
let test_waiting_twice () =
  is_large_enough
  @@ fun () ->
  set Incoming_file.max_wait 2.
  @@ fun () ->
  let%lwt own = start_many 7 in
  let%lwt () = wait_for "the owner" 7 0 in
  let%lwt app = start_many ~app:"x" 3 in
  let%lwt () = wait_for "both" 10 0 in
  let started_at = Unix.gettimeofday () in
  let%lwt late, _ = start ~app:"x" ~sends:enough large in
  let%lwt () = wait_for "waits for one of the app" 10 1 in
  let%lwt () = Lwt_unix.sleep 1. in
  (* someone else is next then *)
  let%lwt more = start_many 1 in
  let%lwt () = wait_for "another one waits" 10 2 in
  let%lwt () = finish_all "one of the app" [List.hd app] in
  let%lwt actual = read_response late in
  check response "waited too long" too_many actual ;
  let waited = Unix.gettimeofday () -. started_at in
  if waited > 2.7 then failf "waited for %.1f s" waited ;
  let%lwt () = Lwt_unix.close late in
  let%lwt () = finish_all "all" (List.tl app @ own @ more) in
  check_nothing_left ()

let test_full_disk () =
  let no_space =
    ( 500
    , {|{"error":"InternalServerError","message":"this server doesn't have enough disk space for the file right now"}|}
    )
  in
  set Util.Temp_file.spare_space (1 lsl 60)
  @@ fun () ->
  (* it's known before any of it arrives *)
  let%lwt socket = connect () in
  let%lwt () = write socket (head (with_length (2 * mb))) in
  let%lwt actual = read_response socket in
  check response "with a length" no_space actual ;
  let%lwt () = Lwt_unix.close socket in
  let%lwt () = check_nothing_left () in
  let%lwt actual = send ~chunks:true (content (2 * mb)) in
  check response "in chunks" no_space actual ;
  let%lwt () = check_nothing_left () in
  let%lwt () =
    Lwt_list.iter_s
      (fun size ->
        let%lwt actual = send (content size) in
        check response (string_of_int size) no_space actual ;
        let%lwt actual = send ~chunks:true (content size) in
        check response (string_of_int size ^ " in chunks") no_space actual ;
        check_nothing_left () )
      [1; 1000; 900_000]
  in
  (* the ones for another server can stay in memory *)
  set stays_here false (fun () ->
      let small = content 1000 in
      let%lwt () = check_sent "for another server" small in
      let%lwt actual = send (content 900_000) in
      check response "large for another server" no_space actual ;
      check_nothing_left () )

let () =
  Dream.initialize_log ~enable:false () ;
  Lwt.async (fun () ->
      Util.Http.serve ~interface:"127.0.0.1" ~port
        (Dream.router [Dream.post "/:owner" receive]) ) ;
  Lwt_main.run
    (let rec wait () =
       try%lwt Lwt.bind (connect ()) Lwt_unix.close
       with Unix.Unix_error (ECONNREFUSED, _, _) ->
         let%lwt () = Lwt_unix.sleep 0.01 in
         wait ()
     in
     wait () ) ;
  let test name f =
    test_case name `Quick (fun () ->
        let before = open_files () in
        Lwt_main.run
          (Lwt_unix.with_timeout 20. (fun () ->
               let%lwt () = f () in
               eventually
                 (fun () ->
                   Printf.sprintf "%d files left open" (open_files () - before) )
                 (fun () -> open_files () <= before) ) ) )
  in
  run "incoming files"
    [ ( "files"
      , [ test "sizes" test_sizes
        ; test "too large" test_too_large
        ; test "clients that leave" test_clients_that_leave
        ; test "slow clients" test_slow_clients
        ; test "turns" test_turns
        ; test "waiting" test_waiting
        ; test "waiting for both turns" test_waiting_twice
        ; test "many are waiting" test_many_waiting
        ; test "full disk" test_full_disk ] ) ]
