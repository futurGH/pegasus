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

let open_files () = Array.length (Sys.readdir "/dev/fd")

(* nothing stays open after [f] *)
let check_open_files f =
  let before = open_files () in
  let%lwt () = f () in
  let rec wait remaining =
    if open_files () > before && remaining > 0 then
      let%lwt () = Lwt_unix.sleep 0.01 in
      wait (remaining - 1)
    else Lwt.return_unit
  in
  let%lwt () = wait 200 in
  check int "files left open" 0 (max 0 (open_files () - before)) ;
  check int "turns" 0 (List.length Incoming_file.turns.running) ;
  Lwt.return_unit

(* the whole file is there, with the type that the client or its start says *)
let test_stored_files port =
  let png size =
    let start = "\x89PNG\r\n\x1a\n" in
    start ^ content (max 0 (size - String.length start))
  in
  let check_stored what ~encoding ?mimetype data expected_type =
    let%lwt us = User_store.connect did in
    let cid = Cid.create Raw (Bytes.of_string data) in
    let%lwt () = User_store.delete_blob us cid in
    let%lwt status, body =
      send port "POST" "com.atproto.repo.uploadBlob" data ~encoding
        ~headers:(List.map (( ^ ) "Content-Type: ") (Option.to_list mimetype))
    in
    check int (what ^ body) 200 status ;
    let member = Yojson.Safe.Util.member in
    let blob = Yojson.Safe.from_string body |> member "blob" in
    check string (what ^ "cid")
      (Yojson.Safe.to_string (Cid.to_yojson cid))
      (Yojson.Safe.to_string (member "ref" blob)) ;
    check int (what ^ "size") (String.length data)
      (Yojson.Safe.Util.to_int (member "size" blob)) ;
    check string (what ^ "type") expected_type
      (Yojson.Safe.Util.to_string (member "mimeType" blob)) ;
    let%lwt stored = User_store.get_blob us cid in
    let stored = Option.get stored in
    check bool (what ^ "contents") true (Bytes.to_string stored.data = data) ;
    check string (what ^ "stored type") expected_type stored.mimetype ;
    Lwt.return_unit
  in
  check_open_files (fun () ->
      Lwt_list.iter_s
        (fun size ->
          Lwt_list.iter_s
            (fun (how, encoding) ->
              let what = Printf.sprintf "%d %s: " size how in
              let%lwt () =
                check_stored what ~encoding ~mimetype:"video/mp4" (content size)
                  "video/mp4"
              in
              check_stored (what ^ "png, ") ~encoding (png size) "image/png" )
            encodings )
        [ 0
        ; 1
        ; 65_536
        ; !Util.Temp_file.max_in_memory
        ; !Util.Temp_file.max_in_memory + 1
        ; Env.blob_upload_limit ] )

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

(* a service that answers before it has all of the body, or not at all. [after] is what it
   does once it has read the headers *)
let with_impatient_service after f =
  let port = free_port () in
  let%lwt server =
    Lwt_io.establish_server_with_client_socket
      (ADDR_INET (Unix.inet_addr_loopback, port))
      (fun _ socket ->
        let input = Lwt_io.of_fd ~mode:Input ~close:Lwt.return socket in
        let rec read_head () =
          match%lwt Lwt_io.read_line input with
          | "" ->
              Lwt.return_unit
          | _ ->
              read_head ()
        in
        let%lwt () = read_head () in
        try%lwt after socket with Unix.Unix_error _ -> Lwt.return_unit )
  in
  let name = "did:web:impatient.invalid" in
  add_service name port ;
  let%lwt () = f name in
  Lwt_io.shutdown_server server

let test_early_answers port =
  let limit = 5 * 1024 * 1024 in
  let answer =
    "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 4\r\n\r\nlate"
  in
  let write socket =
    Lwt_unix.write_string socket answer 0 (String.length answer)
    |> Lwt.map ignore
  in
  let buffer = Bytes.create 65_536 in
  let rec read_rest socket =
    match%lwt Lwt_unix.read socket buffer 0 65_536 with
    | 0 ->
        Lwt.return_unit
    | _ ->
        read_rest socket
  in
  let check_answer name expected after =
    check_open_files (fun () ->
        with_impatient_service after (fun service ->
            let%lwt response =
              send port "POST" "app.example.upload" (content limit)
                ~headers:["atproto-proxy: " ^ service ^ "#test_service"]
            in
            check (pair int string) name expected response ;
            Lwt.return_unit ) )
  in
  let answered = (429, "late") in
  let%lwt () =
    check_answer "reads the rest" answered (fun socket ->
        let%lwt () = write socket in
        read_rest socket )
  in
  let%lwt () =
    check_answer "stops reading" answered (fun socket ->
        let%lwt () = write socket in
        Lwt_unix.sleep 0.5 )
  in
  let before = !Xrpc.proxy_timeout in
  Xrpc.proxy_timeout := 0.5 ;
  let timed_out =
    ( 500
    , {|{"error":"InternalServerError","message":"proxy request timed out"}|} )
  in
  let%lwt () =
    check_answer "never answers" timed_out (fun socket ->
        let%lwt () = read_rest socket in
        Lwt_unix.sleep 1. )
  in
  let%lwt () =
    check_answer "never reads it" timed_out (fun _ -> Lwt_unix.sleep 1.)
  in
  Xrpc.proxy_timeout := before ;
  Lwt.return_unit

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

module Migrate = Api.Account_.Migrate
module Remote = Migrate.Remote

(* another server, whose responses have [size] bytes, unless they never end. it doesn't
   close connections by itself *)
type other =
  { mutable size: int
  ; mutable encoding: encoding
  ; mutable repo_type: string
  ; mutable is_endless: bool
  ; mutable is_silent: bool  (** only sends the headers *)
  ; mutable requests: int
  ; mutable connections: int }

let answer other socket =
  let input = Lwt_io.of_fd ~mode:Input ~close:Lwt.return socket in
  let output = Lwt_io.of_fd ~mode:Output ~close:Lwt.return socket in
  let rec read_head lines =
    match%lwt Lwt_io.read_line input with
    | "" ->
        Lwt.return (List.rev lines)
    | line ->
        read_head (line :: lines)
  in
  let%lwt head = read_head [] in
  other.requests <- other.requests + 1 ;
  let is_repo =
    String.starts_with ~prefix:"GET /xrpc/com.atproto.sync.getRepo"
      (List.hd head)
  in
  let%lwt () =
    Lwt_io.write output
      (Printf.sprintf "HTTP/1.1 200 OK\r\nContent-Type: %s\r\n%s\r\n\r\n"
         (if is_repo then other.repo_type else "video/mp4")
         ( match other.encoding with
         | With_length ->
             Printf.sprintf "Content-Length: %d" other.size
         | Chunked ->
             "Transfer-Encoding: chunked" ) )
  in
  let send data =
    let%lwt () =
      Lwt_io.write output
        ( match other.encoding with
        | With_length ->
            data
        | Chunked ->
            Printf.sprintf "%x\r\n%s\r\n" (String.length data) data )
    in
    Lwt_io.flush output
  in
  let whole = if other.is_silent then "" else content other.size in
  let rec go pos =
    let size = min 10_000 (other.size - pos) in
    if other.is_endless then
      let%lwt () = send (String.make 1000 'a') in
      let%lwt () = Lwt_unix.sleep 0.001 in
      go 0
    else if size > 0 then
      let%lwt () = send (String.sub whole pos size) in
      go (pos + size)
    else if other.encoding = Chunked then send ""
    else Lwt.return_unit
  in
  let%lwt () = if other.is_silent then Lwt_io.flush output else go 0 in
  Lwt_io.read input |> Lwt.map ignore

let start_other () =
  let other =
    { size= 0
    ; encoding= With_length
    ; repo_type= "application/vnd.ipld.car"
    ; is_endless= false
    ; is_silent= false
    ; requests= 0
    ; connections= 0 }
  in
  let port = free_port () in
  let%lwt _ =
    Lwt_io.establish_server_with_client_socket
      (ADDR_INET (Unix.inet_addr_loopback, port))
      (fun _ socket ->
        other.connections <- other.connections + 1 ;
        Lwt.finalize
          (fun () ->
            try%lwt answer other socket
            with Unix.Unix_error _ | End_of_file -> Lwt.return_unit )
          (fun () ->
            other.connections <- other.connections - 1 ;
            Lwt.return_unit ) )
  in
  Lwt.return
    ( other
    , Hermes.make_client ~service:(Printf.sprintf "http://127.0.0.1:%d" port) ()
    )

let check_closed what other =
  let rec wait remaining =
    if other.connections > 0 && remaining > 0 then
      let%lwt () = Lwt_unix.sleep 0.01 in
      wait (remaining - 1)
    else Lwt.return_unit
  in
  let%lwt () = wait 200 in
  check int (what ^ ", connections") 0 other.connections ;
  Lwt.return_unit

let fetch_blob client =
  Blob_store.with_new_file ~did
  @@ fun file ->
  match%lwt Remote.fetch_blob ~did ~cid:"abc" client file with
  | Ok _ ->
      Lwt.return (string_of_int file.size)
  | Error Too_large ->
      Lwt.return "too large"
  | Error (Unavailable e) ->
      Lwt.return e
  | Error (Wait_until _) ->
      Lwt.return "wait"

let fetch_repo client =
  match%lwt Remote.fetch_repo ~did client with
  | Error e ->
      Lwt.return e
  | Ok (stream, close) ->
      Lwt.finalize
        (fun () ->
          try%lwt
            Lwt_seq.fold_left
              (fun size chunk -> size + Bytes.length chunk)
              0 stream
            |> Lwt.map string_of_int
          with Failure e -> Lwt.return ("Failed to import repository: " ^ e) )
        close

let test_moves _port =
  let%lwt other, client = start_other () in
  let check_limit what fetch limit expected =
    Lwt_list.iter_s
      (fun (how, encoding) ->
        let what = what ^ " " ^ how in
        other.encoding <- encoding ;
        other.is_endless <- false ;
        other.size <- limit ;
        let%lwt result = fetch client in
        check string what (string_of_int limit) result ;
        let%lwt () = check_closed what other in
        let what = what ^ ", too large" in
        other.size <- limit + 1 ;
        let%lwt result = fetch client in
        check string what expected result ;
        let%lwt () = check_closed what other in
        other.is_endless <- true ;
        let%lwt result = fetch client in
        check string (what ^ ", endless") expected result ;
        check_closed (what ^ ", endless") other )
      encodings
  in
  let%lwt () =
    check_limit "file" fetch_blob Env.blob_upload_limit "too large"
  in
  let repo_too_large =
    "Failed to import repository: it's larger than this PDS allows. The \
     administrator of this PDS can raise the limit."
  in
  let%lwt () =
    check_limit "repo" fetch_repo Env.max_repo_import_size repo_too_large
  in
  (* it doesn't have to arrive if its size is known *)
  other.is_endless <- false ;
  other.is_silent <- true ;
  other.encoding <- With_length ;
  other.size <- 1_000_000_000_000 ;
  Lwt_list.iter_s
    (fun (what, fetch, expected) ->
      let%lwt result = fetch client in
      check string what expected result ;
      check_closed what other )
    [ ("size of a file", fetch_blob, "too large")
    ; ("size of a repo", fetch_repo, repo_too_large) ]

(* also if the rest of it isn't needed for another reason *)
let test_stopped_moves _port =
  let%lwt other, client = start_other () in
  other.is_endless <- true ;
  other.encoding <- Chunked ;
  let did = moving_did in
  let db = Option.get !Data_store.pool in
  let%lwt () = Data_store.deactivate_actor did db in
  let state =
    `Assoc
      [ ("did", `String did)
      ; ("handle", `String "movingtest.invalid")
      ; ("old_pds", `String "https://old.invalid")
      ; ("session", `Null)
      ; ("email", `String "movingtest@example.invalid")
      ; ("blobs_imported", `Int 0)
      ; ("blobs_failed", `Int 0)
      ; ("blobs_cursor", `String "")
      ; ("plc_requested", `Bool false) ]
    |> Migrate.State.of_yojson |> Result.get_ok
  in
  let sync what repo_type =
    other.repo_type <- repo_type ;
    other.requests <- 0 ;
    let%lwt result = Migrate.Ops.sync_repo ~address:"1.2.3.4" state client db in
    check bool what true (Result.is_error result) ;
    check int (what ^ ", requests") 1 other.requests ;
    check_closed what other
  in
  let%lwt () = sync "not a repo" "application/vnd.ipld.car" in
  sync "a page" "text/html"

(* the ones that are too large are counted, and asked for once *)
let test_missing_files _port =
  let%lwt other, client = start_other () in
  let cid data = Cid.create Raw (Bytes.of_string data) in
  let file = cid (content Env.blob_upload_limit) in
  (* it's still here if the tests have run before *)
  let%lwt us = User_store.connect moving_did in
  let%lwt () = User_store.delete_blob us file in
  (* another tool can have activated it already *)
  let%lwt db = Data_store.connect () in
  let%lwt () = Data_store.activate_actor moving_did db in
  let import size =
    other.size <- size ;
    other.requests <- 0 ;
    let%lwt {imported; too_large; problem; _} =
      Migrate.Ops.import_blobs_batch ~address:"1.2.3.4" ~did:moving_did
        ~cids:(List.map Cid.to_string [file; cid "not here"])
        client
    in
    check bool "no other problem" true (problem = None) ;
    Lwt.return (imported, too_large, other.requests)
  in
  let check = check (triple int int int) in
  let%lwt result = import (Env.blob_upload_limit + 1) in
  check "too large" (0, 2, 2) result ;
  let%lwt result = import Env.blob_upload_limit in
  check "not too large" (1, 0, 2) result ;
  (* it's for records that are moving here too, not for a new one *)
  let%lwt {is_new_upload; _} = User_store.get_blob_usage us file in
  Alcotest.check bool "for a new record" false is_new_upload ;
  Lwt.return_unit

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
  let refused value =
    Printf.sprintf
      "%s has to be a number of bytes, like 1000, but it's set to %s" name value
  in
  List.iter
    (fun (value, expected) -> check string value expected (read value))
    [ ("", "1000")
    ; ("5000", "5000")
    ; ("0", refused "0")
    ; ("-1", refused "-1")
    ; ("1.5", refused "1.5")
    ; ("300MB", refused "300MB")
    ; ("\"5000\"", refused "\"5000\"" ^ ". leave out the quotes")
    ; ("unlimited", refused "unlimited") ] ;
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
        ; test "stored files" test_stored_files
        ; test "posted again" test_posted_again
        ; test "repos" test_repos
        ; test "passed on" test_passed_on
        ; test "early answers" test_early_answers ] )
    ; ( "moves"
      , [ test "limits" test_moves
        ; test "stopped" test_stopped_moves
        ; test "missing files" test_missing_files ] )
    ; ( "settings"
      , [test "described" test_described; test "values" test_settings] ) ]
