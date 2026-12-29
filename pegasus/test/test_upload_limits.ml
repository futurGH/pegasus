(* the largest files and repos, with lower limits than usual (they're set in the dune
   file) *)

open Alcotest
open Pegasus

let did = "did:plc:uploadtest"

let service = "did:web:service.invalid"

let content size = String.init size (fun i -> Char.chr (i * 7 mod 251))

let free_port () =
  let socket = Unix.socket PF_INET SOCK_STREAM 0 in
  Unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) ;
  let port =
    match Unix.getsockname socket with ADDR_INET (_, port) -> port | _ -> 0
  in
  Unix.close socket ; port

let with_connection port f =
  let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
  Lwt.finalize
    (fun () ->
      let%lwt () =
        Lwt_unix.connect socket (ADDR_INET (Unix.inet_addr_loopback, port))
      in
      f socket )
    (fun () -> Lwt_unix.close socket)

let serve routes =
  let port = free_port () in
  Lwt.async (fun () ->
      Util.Http.serve ~interface:"127.0.0.1" ~port (Dream.router routes) ) ;
  let rec wait () =
    try%lwt with_connection port (fun _ -> Lwt.return_unit)
    with Unix.Unix_error (ECONNREFUSED, _, _) ->
      let%lwt () = Lwt_unix.sleep 0.01 in
      wait ()
  in
  let%lwt () = wait () in
  Lwt.return port

type encoding = With_length | Chunked

let in_chunks body =
  let rec go pos =
    let size = min 60_000 (String.length body - pos) in
    let chunk = Printf.sprintf "%x\r\n%s\r\n" size (String.sub body pos size) in
    if size = 0 then [chunk] else chunk :: go (pos + size)
  in
  String.concat "" (go 0)

(* the status and body of the response *)
let send ?(encoding = With_length) ?(headers = []) port meth path body =
  with_connection port (fun socket ->
      let encoding, body =
        match encoding with
        | With_length ->
            (Printf.sprintf "Content-Length: %d" (String.length body), body)
        | Chunked ->
            ("Transfer-Encoding: chunked", in_chunks body)
      in
      let head =
        [meth ^ " /xrpc/" ^ path ^ " HTTP/1.1"; "Host: localhost"]
        @ [ "Authorization: Bearer " ^ fst (Jwt.generate_jwt did)
          ; "Connection: close"
          ; encoding ]
        @ headers @ ["\r\n"]
      in
      let output = Lwt_io.of_fd ~mode:Output ~close:Lwt.return socket in
      let%lwt () = Lwt_io.write output (String.concat "\r\n" head ^ body) in
      let%lwt () = Lwt_io.flush output in
      let%lwt response =
        Lwt_io.read (Lwt_io.of_fd ~mode:Input ~close:Lwt.return socket)
      in
      let start =
        Str.search_forward (Str.regexp_string "\r\n\r\n") response 0
      in
      Lwt.return
        ( int_of_string (String.sub response 9 3)
        , Str.string_after response (start + 4) ) )

let refused =
  (413, {|{"error":"PayloadTooLarge","message":"request entity too large"}|})

let check_refused what response = check (pair int string) what refused response

let encodings = [("with a length", With_length); ("in chunks", Chunked)]

let test_files port =
  let upload encoding size =
    send port "POST" "com.atproto.repo.uploadBlob" (content size) ~encoding
      ~headers:["Content-Type: video/mp4"]
  in
  Lwt_list.iter_s
    (fun (what, encoding) ->
      let%lwt status, body = upload encoding Env.blob_upload_limit in
      check int body 200 status ;
      let size =
        Yojson.Safe.Util.(
          Yojson.Safe.from_string body
          |> member "blob" |> member "size" |> to_int )
      in
      check int what Env.blob_upload_limit size ;
      let%lwt response = upload encoding (Env.blob_upload_limit + 1) in
      check_refused what response ;
      Lwt.return_unit )
    encodings

(* the start of a car file with a header of 10 MB, which is never complete *)
let car size = "\x80\xad\xe2\x04" ^ String.make (size - 4) '\x00'

let test_repos port =
  let import encoding size =
    send port "POST" "com.atproto.repo.importRepo" (car size) ~encoding
      ~headers:["Content-Type: application/vnd.ipld.car"]
  in
  Lwt_list.iter_s
    (fun (what, encoding) ->
      let%lwt status, body = import encoding Env.max_repo_import_size in
      check int body 400 status ;
      let%lwt response = import encoding (Env.max_repo_import_size + 1) in
      check_refused what response ;
      Lwt.return_unit )
    encodings

let test_passed_on port =
  let pass_on encoding size =
    send port "POST" "app.example.upload" (content size) ~encoding
      ~headers:["atproto-proxy: " ^ service ^ "#test_service"]
  in
  Lwt_list.iter_s
    (fun (what, encoding) ->
      let%lwt response = pass_on encoding Env.blob_upload_limit in
      check (pair int string) what
        (202, string_of_int Env.blob_upload_limit)
        response ;
      let%lwt response = pass_on encoding (Env.blob_upload_limit + 1) in
      check_refused what response ;
      Lwt.return_unit )
    encodings

let test_described port =
  let%lwt status, body =
    send port "GET" "com.atproto.server.describeServer" ""
  in
  check int body 200 status ;
  let limit =
    Yojson.Safe.Util.(
      Yojson.Safe.from_string body |> member "blobUploadLimit" |> to_int )
  in
  check int "limit" Env.blob_upload_limit limit ;
  Lwt.return_unit

(* what the migration page copies from another server *)
let test_moves _port =
  let module Remote = Api.Account_.Migrate.Remote in
  let size = ref 0 and requests = ref 0 in
  let answer content_type _ =
    incr requests ;
    Dream.stream
      ~headers:[("Content-Type", content_type)]
      (fun stream ->
        let%lwt () = Dream.write stream (content (!size / 2)) in
        Dream.write stream (content (!size - (!size / 2))) )
  in
  let%lwt port =
    serve
      [ Dream.get "/xrpc/com.atproto.sync.getBlob" (answer "video/mp4")
      ; Dream.get "/xrpc/com.atproto.sync.getRepo"
          (answer "application/vnd.ipld.car") ]
  in
  let client =
    Hermes.make_client ~service:(Printf.sprintf "http://127.0.0.1:%d" port) ()
  in
  let fetch_blob () =
    match%lwt Remote.fetch_blob ~did ~cid:"abc" client with
    | Ok (data, _) ->
        Lwt.return (string_of_int (Bytes.length data))
    | Error Too_large ->
        Lwt.return "too large"
    | Error (Unavailable e) ->
        Lwt.return e
    | Error (Wait_until _) ->
        Lwt.return "wait"
  in
  let fetch_repo () =
    match%lwt Remote.fetch_repo ~did client with
    | Error e ->
        Lwt.return e
    | Ok stream -> (
      try%lwt
        let%lwt size =
          Lwt_seq.fold_left
            (fun size chunk -> size + Bytes.length chunk)
            0 stream
        in
        Lwt.return (string_of_int size)
      with Failure e -> Lwt.return e )
  in
  let check_limit what fetch limit expected =
    size := limit ;
    let%lwt result = fetch () in
    check string what (string_of_int limit) result ;
    size := limit + 1 ;
    let%lwt result = fetch () in
    check string (what ^ ", too large") expected result ;
    Lwt.return_unit
  in
  let%lwt () =
    check_limit "file" fetch_blob Env.blob_upload_limit "too large"
  in
  check_limit "repo" fetch_repo Env.max_repo_import_size
    "it's larger than this server allows. Its admin can raise the limit."

let test_settings _port =
  let name = "PDS_TEST_SIZE" in
  let read value =
    Unix.putenv name value ;
    match Env.size name ~default:1000 with
    | size ->
        string_of_int size
    | exception Failure e ->
        e
  in
  let invalid = name ^ " has to be a number of bytes, like 1000" in
  List.iter
    (fun (value, expected) -> check string value expected (read value))
    [ ("", "1000")
    ; ("5000", "5000")
    ; ("0", invalid)
    ; ("-1", invalid)
    ; ("1.5", invalid)
    ; ("300MB", invalid)
    ; ("unlimited", invalid) ] ;
  Lwt.return_unit

let start () =
  let path = Filename.temp_file "pegasus-upload-test" ".db" in
  at_exit (fun () ->
      List.iter
        (fun suffix -> try Sys.remove (path ^ suffix) with Sys_error _ -> ())
        [""; "-wal"; "-shm"] ) ;
  let%lwt db =
    Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
  in
  let%lwt () = Migrations.run_migrations Data_store db in
  let%lwt () =
    Data_store.create_actor db ~did ~handle:"upload-test.invalid"
      ~email:"test@example.invalid" ~password:"test-only"
      ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
      ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  Data_store.pool := Some db ;
  Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
  let%lwt _ = User_store.connect ~create:true did in
  let%lwt service_port =
    serve
      [ Dream.post "/xrpc/**" (fun req ->
            Util.Http.allow_body req ~max_size:max_int ;
            let%lwt body = Dream.body req in
            Dream.respond ~status:`Accepted (string_of_int (String.length body)) )
      ]
  in
  `Assoc
    [ ("id", `String service)
    ; ( "service"
      , `List
          [ `Assoc
              [ ("id", `String "#test_service")
              ; ("type", `String "TestService")
              ; ( "serviceEndpoint"
                , `String (Printf.sprintf "http://127.0.0.1:%d" service_port) )
              ] ] ) ]
  |> Id_resolver.Did.Document.of_yojson |> Result.get_ok
  |> Ttl_cache.String_cache.set Id_resolver.Did.cache service ;
  let xrpc handler req = handler ({req; db} : Xrpc.init) in
  serve
    [ Dream.post "/xrpc/com.atproto.repo.uploadBlob"
        (xrpc Api.Repo.UploadBlob.handler)
    ; Dream.post "/xrpc/com.atproto.repo.importRepo"
        (xrpc Api.Repo.ImportRepo.handler)
    ; Dream.get "/xrpc/com.atproto.server.describeServer"
        (xrpc Api.Server.DescribeServer.handler)
    ; Dream.post "/xrpc/**" (Xrpc.service_proxy_handler db) ]

let () =
  Dream.initialize_log ~enable:false () ;
  let port = Lwt_main.run (start ()) in
  let test name f =
    test_case name `Quick (fun () ->
        Lwt_main.run (Lwt_unix.with_timeout 20. (fun () -> f port)) )
  in
  run "upload limits"
    [ ( "requests"
      , [ test "files" test_files
        ; test "repos" test_repos
        ; test "passed on" test_passed_on ] )
    ; ("moves", [test "from another server" test_moves])
    ; ( "settings"
      , [test "described" test_described; test "values" test_settings] ) ]
