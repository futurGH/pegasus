(* the largest files and repos, with lower limits than usual (they're set in the dune
   file) *)

open Alcotest
open Pegasus

let did = "did:plc:uploadtest"

let moving_did = "did:plc:movingtest"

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

(* makes it known where to send requests for [service] *)
let add_service service port =
  `Assoc
    [ ("id", `String service)
    ; ( "service"
      , `List
          [ `Assoc
              [ ("id", `String "#test_service")
              ; ("type", `String "TestService")
              ; ( "serviceEndpoint"
                , `String (Printf.sprintf "http://127.0.0.1:%d" port) ) ] ] ) ]
  |> Id_resolver.Did.Document.of_yojson |> Result.get_ok
  |> Ttl_cache.String_cache.set Id_resolver.Did.cache service

let create_account db did =
  let name = Str.last_chars did 10 in
  let%lwt () =
    Data_store.create_actor db ~did ~handle:(name ^ ".invalid")
      ~email:(name ^ "@example.invalid")
      ~password:"test-only"
      ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
      ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
  User_store.connect ~create:true did |> Lwt.map ignore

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

(* the start of a car file with a block of 2 MB, which is never complete *)
let car size =
  let header =
    Dag_cbor.encode
      (`Map
         (Dag_cbor.String_map.of_list
            [ ("version", `Integer 1L)
            ; ("roots", `Array [|`Link (Cid.create Dcbor Bytes.empty)|]) ] ) )
    |> Bytes.to_string
  in
  let start =
    String.make 1 (Char.chr (String.length header))
    ^ header ^ "\x80\x80\x80\x01"
  in
  start ^ String.make (size - String.length start) '\x00'

(* a post is deleted while its picture is uploaded again for the next one *)
let test_posted_again port =
  let request ?headers method_ path body =
    send ?headers port method_ path body
  in
  let post nsid body =
    let%lwt status, body =
      request "POST" nsid
        (Yojson.Safe.to_string (`Assoc (("repo", `String did) :: body)))
        ~headers:["Content-Type: application/json"]
    in
    check int (nsid ^ ": " ^ body) 200 status ;
    Lwt.return_unit
  in
  let collection = ("collection", `String "com.example.post") in
  let create rkey picture =
    post "com.atproto.repo.createRecord"
      [ collection
      ; ("rkey", `String rkey)
      ; ("validate", `Bool false)
      ; ("record", `Assoc [("picture", picture)]) ]
  in
  let delete rkey =
    post "com.atproto.repo.deleteRecord" [collection; ("rkey", `String rkey)]
  in
  let picture = "a picture" in
  let upload () =
    let%lwt status, body =
      request "POST" "com.atproto.repo.uploadBlob" picture
        ~headers:["Content-Type: text/plain"]
    in
    check int body 200 status ;
    Lwt.return Yojson.Safe.(Util.member "blob" (from_string body))
  in
  let download what expected =
    let cid = Cid.to_string (Cid.create Raw (Bytes.of_string picture)) in
    let%lwt status, body =
      request "GET"
        (Printf.sprintf "com.atproto.sync.getBlob?did=%s&cid=%s" did cid)
        ""
    in
    check (option string) what expected
      (if status = 200 then Some body else None) ;
    Lwt.return_unit
  in
  let%lwt repo = Repository.load did in
  let%lwt _ = Repository.put_initial_commit repo in
  let%lwt blob = upload () in
  let%lwt () = create "one" blob in
  let%lwt () = download "posted" (Some picture) in
  let%lwt blob = upload () in
  let%lwt () = delete "one" in
  let%lwt () = download "deleted" None in
  let%lwt () = create "two" blob in
  let%lwt () = download "posted again" (Some picture) in
  let%lwt () = delete "two" in
  download "deleted again" None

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

(* these can be as large as json, even if files can't *)
let test_passed_on port =
  let limit = 5 * 1024 * 1024 in
  check bool "files are smaller" true (Env.blob_upload_limit < limit) ;
  let pass_on encoding size =
    send port "POST" "app.example.upload" (content size) ~encoding
      ~headers:["atproto-proxy: " ^ service ^ "#test_service"]
  in
  Lwt_list.iter_s
    (fun (what, encoding) ->
      let%lwt () =
        Lwt_list.iter_s
          (fun size ->
            let%lwt status, hash = pass_on encoding size in
            let what = Printf.sprintf "%s, %d" what size in
            check int what 202 status ;
            check string what
              (Digest.to_hex (Digest.string (content size)))
              hash ;
            Lwt.return_unit )
          [ 0
          ; 1
          ; !Util.Temp_file.max_in_memory
          ; !Util.Temp_file.max_in_memory + 1
          ; limit ]
      in
      let%lwt response = pass_on encoding (limit + 1) in
      check_refused what response ;
      Lwt.return_unit )
    encodings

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
  Data_store.pool := Some db ;
  let%lwt () = Lwt_list.iter_s (create_account db) [did; moving_did] in
  let%lwt service_port =
    serve
      [ Dream.post "/xrpc/**" (fun req ->
            Util.Http.allow_body req ~max_size:max_int ;
            let%lwt body = Dream.body req in
            Dream.respond ~status:`Accepted (Digest.to_hex (Digest.string body)) )
      ]
  in
  add_service service service_port ;
  let xrpc handler req = handler ({req; db} : Xrpc.init) in
  serve
    [ Dream.post "/xrpc/com.atproto.repo.uploadBlob"
        (xrpc Api.Repo.UploadBlob.handler)
    ; Dream.post "/xrpc/com.atproto.repo.createRecord"
        (xrpc Api.Repo.CreateRecord.handler)
    ; Dream.post "/xrpc/com.atproto.repo.deleteRecord"
        (xrpc Api.Repo.DeleteRecord.handler)
    ; Dream.get "/xrpc/com.atproto.sync.getBlob" (xrpc Api.Sync.GetBlob.handler)
    ; Dream.post "/xrpc/com.atproto.repo.importRepo"
        (xrpc Api.Repo.ImportRepo.handler)
    ; Dream.get "/xrpc/com.atproto.server.describeServer"
        (xrpc Api.Server.DescribeServer.handler)
    ; Dream.post "/xrpc/**" (Xrpc.service_proxy_handler db) ]

let () =
  Dream.initialize_log ~enable:false () ;
  List.iter
    (fun name ->
      Rate_limiter.Shared.register ~name ~duration_ms:Util.Time.day
        ~points:1_000_000 )
    ["repo-write-hour"; "repo-write-day"] ;
  let port = Lwt_main.run (start ()) in
  let test name f =
    test_case name `Quick (fun () ->
        Lwt_main.run (Lwt_unix.with_timeout 20. (fun () -> f port)) )
  in
  run "upload limits"
    [ ( "requests"
      , [ test "files" test_files
        ; test "posted again" test_posted_again
        ; test "repos" test_repos
        ; test "passed on" test_passed_on
        ] )
    ]
