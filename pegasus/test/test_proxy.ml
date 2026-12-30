(* requests that are passed on to another service, from clients that are slow or
   leave, and files that are somewhere else. unlike in the other tests, those can be
   on this machine *)

open Alcotest
open Pegasus

let () = Sys.(set_signal sigpipe Signal_ignore)

let did = "did:plc:proxytest"

let service = "did:web:service.invalid"

let time_limit = 0.3

(* bodies the service got *)
let received = ref []

let services_routes =
  Dream.router
    [ Dream.post "/xrpc/**" (fun req ->
          Util.Http.allow_body req ~max_size:Env.blob_upload_limit ;
          let%lwt body = Dream.body req in
          received := body :: !received ;
          Dream.json ~status:`Accepted (string_of_int (String.length body)) )
    ; Dream.get "/xrpc/**" (fun req -> Dream.respond (Dream.target req)) ]

let set_service did port =
  `Assoc
    [ ("id", `String did)
    ; ( "service"
      , `List
          [ `Assoc
              [ ("id", `String "#test_service")
              ; ("type", `String "TestService")
              ; ( "serviceEndpoint"
                , `String (Printf.sprintf "http://127.0.0.1:%d" port) ) ] ] ) ]
  |> Id_resolver.Did.Document.of_yojson |> Result.get_ok
  |> Ttl_cache.String_cache.set Id_resolver.Did.cache did

let free_port () =
  let socket = Unix.socket PF_INET SOCK_STREAM 0 in
  Unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) ;
  let port =
    match Unix.getsockname socket with ADDR_INET (_, port) -> port | _ -> 0
  in
  Unix.close socket ; port

let connect port =
  let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
  let%lwt () =
    Lwt_unix.connect socket (ADDR_INET (Unix.inet_addr_loopback, port))
  in
  Lwt.return socket

let serve routes =
  let port = free_port () in
  Lwt.async (fun () -> Util.Http.serve ~interface:"127.0.0.1" ~port routes) ;
  let rec wait () =
    try%lwt Lwt.bind (connect port) Lwt_unix.close
    with Unix.Unix_error (ECONNREFUSED, _, _) ->
      let%lwt () = Lwt_unix.sleep 0.01 in
      wait ()
  in
  let%lwt () = wait () in
  Lwt.return port

let write socket data =
  let%lwt n = Lwt_unix.write_string socket data 0 (String.length data) in
  check int "sent" (String.length data) n ;
  Lwt.return_unit

let read_response socket =
  let buffer = Bytes.create 10_000 in
  let%lwt n = Lwt_unix.read socket buffer 0 10_000 in
  Lwt.return (Bytes.sub_string buffer 0 n)

let contains = Util.str_contains

let request ?(meth = "POST") ?(headers = []) ?(service = service) () =
  String.concat "\r\n"
    ( [ meth ^ " /xrpc/app.example.doThing?a=b HTTP/1.1"
      ; "Host: localhost"
      ; "Authorization: Bearer " ^ fst (Jwt.generate_jwt did)
      ; "Content-Type: application/json"
      ; "atproto-proxy: " ^ service ^ "#test_service" ]
    @ headers @ ["\r\n"] )

let half = String.make 500 'a'

let whole = half ^ half

let with_length = request ~headers:["Content-Length: 1000"]

let chunked = request ~headers:["Transfer-Encoding: chunked"]

let half_chunked = "1f4\r\n" ^ half ^ "\r\n"

let test_get port =
  let%lwt socket = connect port in
  let%lwt () = write socket (request ~meth:"GET" ()) in
  let%lwt response = read_response socket in
  check bool response true
    (contains response ~affix:"/xrpc/app.example.doThing?a=b") ;
  Lwt_unix.close socket

let test_whole parts port =
  received := [] ;
  let%lwt socket = connect port in
  let%lwt () =
    Lwt_list.iter_s
      (fun part ->
        let%lwt () = write socket part in
        Lwt_unix.sleep (time_limit /. 10.) )
      parts
  in
  let%lwt response = read_response socket in
  check bool response true (String.starts_with response ~prefix:"HTTP/1.1 202") ;
  check (list string) "passed on" [whole] !received ;
  Lwt_unix.close socket

(* services can also take files *)
let test_file port =
  received := [] ;
  let file = String.make 10_000_000 'a' in
  let%lwt socket = connect port in
  let output = Lwt_io.of_fd ~mode:Output ~close:Lwt.return socket in
  let%lwt () =
    Lwt_io.write output (request ~headers:["Content-Length: 10000000"] () ^ file)
  in
  let%lwt () = Lwt_io.flush output in
  let%lwt response = read_response socket in
  check bool response true (String.starts_with response ~prefix:"HTTP/1.1 202") ;
  check bool "passed on" true (!received = [file]) ;
  Lwt_unix.close socket

(* some of these leave before the time limit, and some are still there then *)
let test_cut_short data port =
  received := [] ;
  let leave how after =
    let%lwt socket = connect port in
    let%lwt () = write socket data in
    let%lwt () = Lwt_unix.sleep after in
    if how = `Reset then Lwt_unix.setsockopt_optint socket SO_LINGER (Some 0) ;
    Lwt_unix.close socket
  in
  let%lwt () =
    Lwt.join
      (List.concat_map
         (fun after -> [leave `Close after; leave `Reset after])
         [0.; 0.05; time_limit; time_limit +. 0.1] )
  in
  let%lwt () = Lwt_unix.sleep (time_limit +. 0.3) in
  check (list string) "passed on" [] !received ;
  Lwt.return_unit

let test_too_slow data rest port =
  received := [] ;
  let%lwt socket = connect port in
  let%lwt () = write socket data in
  let%lwt response = read_response socket in
  check bool response true
    (contains response ~affix:"it took too long to get the request body") ;
  let%lwt () = write socket rest in
  let%lwt () = Lwt_unix.sleep 0.2 in
  check (list string) "passed on" [] !received ;
  Lwt_unix.close socket

let read_until_closed socket =
  let buffer = Bytes.create 10_000 in
  let rec go received =
    match%lwt Lwt_unix.read socket buffer 0 10_000 with
    | 0 ->
        Lwt.return received
    | n ->
        go (received ^ Bytes.sub_string buffer 0 n)
    | exception Unix.Unix_error (ECONNRESET, _, _) ->
        Lwt.return received
  in
  go ""

(* a client that gets the service's answer can tell whether that's all of it *)
let test_answer answer ~is_complete port =
  let service_port = free_port () in
  let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
  Lwt_unix.setsockopt socket SO_REUSEADDR true ;
  let%lwt () =
    Lwt_unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, service_port))
  in
  Lwt_unix.listen socket 1 ;
  let server =
    let%lwt connection, _ = Lwt_unix.accept socket in
    let%lwt _ = read_response connection in
    let%lwt () = write connection answer in
    let%lwt () = Lwt_unix.close connection in
    Lwt_unix.close socket
  in
  let service = "did:web:answers.invalid" in
  set_service service service_port ;
  let%lwt client = connect port in
  let%lwt () = write client (request ~meth:"GET" ~service ()) in
  let%lwt () = write client "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n" in
  let hook = !Lwt.async_exception_hook in
  Lwt.async_exception_hook := ignore ;
  let%lwt response =
    Lwt.finalize
      (fun () -> Lwt_unix.with_timeout 5. (fun () -> read_until_closed client))
      (fun () ->
        Lwt.async_exception_hook := hook ;
        Lwt.return_unit )
  in
  let%lwt () = server in
  check bool response true
    (String.starts_with response ~prefix:"HTTP/1.1 200 OK") ;
  check bool response true (contains response ~affix:half) ;
  (* the next request on the same connection is only answered after a whole response *)
  check bool response is_complete (contains response ~affix:"healthy") ;
  Lwt_unix.close client

(* like a PDS that keeps its blobs behind a cdn *)
let test_redirected_blob _port =
  let module Remote = Api.Account_.Migrate.Remote in
  let answer = ref (fun () -> Dream.respond "file") in
  let%lwt cdn_port =
    serve
      (Dream.router
         [ Dream.get "/again" (fun req ->
               Dream.redirect req ~code:301 "/blobs/abc?a=b" )
         ; Dream.get "/blobs/abc" (fun req ->
               check (option string) "query" (Some "b") (Dream.query req "a") ;
               !answer () ) ] )
  in
  let target = ref "" in
  let%lwt pds_port =
    serve
      (Dream.router
         [ Dream.get "/xrpc/com.atproto.sync.getBlob" (fun _ ->
               Dream.respond ~status:`Found ~headers:[("Location", !target)] "" )
         ] )
  in
  let client =
    Hermes.make_client
      ~service:(Printf.sprintf "http://127.0.0.1:%d" pds_port)
      ()
  in
  let fetch path =
    target := Printf.sprintf "http://127.0.0.1:%d%s" cdn_port path ;
    Blob_store.with_new_file ~did
    @@ fun file ->
    match%lwt Remote.fetch_blob ~did ~cid:"abc" client file with
    | Ok mimetype ->
        let%lwt data = Util.Temp_file.read_at file 0 in
        Lwt.return
          ( Bytes.to_string data
          ^ Option.fold mimetype ~none:"" ~some:(fun type' -> " " ^ type') )
    | Error (Unavailable e) ->
        Lwt.return e
    | Error Too_large ->
        Lwt.return "too large"
    | Error (Wait_until time) ->
        Lwt.return (Printf.sprintf "wait %.0f" (time -. Unix.gettimeofday ()))
  in
  let check name expected path =
    let%lwt actual = fetch path in
    check string name expected actual ;
    Lwt.return_unit
  in
  let%lwt () = check "redirected" "file" "/blobs/abc?a=b" in
  let%lwt () = check "redirected again" "file" "/again" in
  let%lwt () =
    check "not there"
      "Failed to fetch blob abc. Your current PDS answered with an error (404)."
      "/other"
  in
  (answer :=
     fun () ->
       Dream.respond ~status:`Too_Many_Requests
         ~headers:[("Retry-After", "100")]
         "" ) ;
  check "too many requests" "wait 100" "/blobs/abc?a=b"

let start () =
  let path = Filename.temp_file "pegasus-proxy-test" ".db" in
  at_exit (fun () ->
      List.iter
        (fun suffix -> try Sys.remove (path ^ suffix) with Sys_error _ -> ())
        [""; "-wal"; "-shm"] ) ;
  let%lwt db =
    Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
  in
  let%lwt () = Migrations.run_migrations Data_store db in
  let%lwt () =
    Data_store.create_actor db ~did ~handle:"proxy-test.invalid"
      ~email:"test@example.invalid" ~password:"test-only"
      ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
      ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  let%lwt service_port = serve services_routes in
  set_service service service_port ;
  Xrpc.proxy_timeout := time_limit ;
  let handler = Xrpc.service_proxy_handler db in
  serve
    (Dream.router
       [ Dream.get "/xrpc/**" handler
       ; Dream.post "/xrpc/**" handler
       ; Dream.get "/health" (fun _ ->
             Dream.respond ~headers:[("Connection", "close")] "healthy" ) ] )

let () =
  Dream.initialize_log ~enable:false () ;
  let port = Lwt_main.run (start ()) in
  let test name f =
    test_case name `Quick (fun () ->
        Lwt_main.run (Lwt_unix.with_timeout 10. (fun () -> f port)) )
  in
  run "proxy"
    [ ( "passed on"
      , [ test "get" test_get
        ; test "post" (test_whole [with_length () ^ whole])
        ; test "in parts" (test_whole [with_length (); half; half])
        ; test "in chunks"
            (test_whole [chunked (); half_chunked; half_chunked; "0\r\n\r\n"])
        ; test "a file" test_file ] )
    ; ( "not passed on"
      , [ test "no body" (test_cut_short (with_length ()))
        ; test "half a body" (test_cut_short (with_length () ^ half))
        ; test "some chunks" (test_cut_short (chunked () ^ half_chunked))
        ; test "too slow" (test_too_slow (with_length () ^ half) half)
        ; test "chunks that are too slow"
            (test_too_slow (chunked () ^ half_chunked) "0\r\n\r\n") ] )
    ; ( "answers"
      , List.map
          (fun (name, header, body, is_complete) ->
            test name
              (test_answer ~is_complete
                 ("HTTP/1.1 200 OK\r\n" ^ header ^ "\r\n\r\n" ^ body) ) )
          [ ("whole", "Content-Length: 1000", whole, true)
          ; ("half", "Content-Length: 1000", half, false)
          ; ( "whole, in chunks"
            , "Transfer-Encoding: chunked"
            , half_chunked ^ "0\r\n\r\n"
            , true )
          ; ("some chunks", "Transfer-Encoding: chunked", half_chunked, false)
          ; ( "an error between chunks"
            , "Transfer-Encoding: chunked"
            , half_chunked ^ "HTTP/1.1 500 Error\r\n\r\n"
            , false )
          ; ("until it's closed", "Connection: close", half, true) ] )
    ; ("somewhere else", [test "blob" test_redirected_blob]) ]
