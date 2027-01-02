open Alcotest
open Pegasus
open Lwt.Infix
module S3 = Util.S3_client

(* a server that does [receive] with each connection. [f] gets its endpoint, and what
   [receive] returns *)
let with_connections receive f () =
  Lwt_main.run
    (let connections = Queue.create () in
     let socket = Lwt_unix.(socket PF_INET SOCK_STREAM 0) in
     let%lwt () =
       Lwt_unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0))
     in
     let port =
       match Lwt_unix.getsockname socket with
       | ADDR_INET (_, port) ->
           port
       | ADDR_UNIX _ ->
           assert false
     in
     Lwt_unix.setsockopt_int socket SO_RCVBUF 65_536 ;
     Lwt_unix.listen socket 10 ;
     let rec accept () =
       let%lwt client, _ = Lwt_unix.accept socket in
       Queue.add (receive client) connections ;
       accept ()
     in
     let endpoint =
       Aws_s3.Region.(
         endpoint ~inet:`V4 ~scheme:`Http
           (vendor ~region_name:"test" ~port ~host:"127.0.0.1" ()) )
     in
     Lwt.finalize
       (fun () ->
         Lwt.pick
           [ accept ()
           ; Lwt_unix.with_timeout 10. (fun () -> f endpoint connections) ] )
       (fun () -> Lwt_unix.close socket) )

(* one that remembers what it received, and sends [answer] as soon as it gets something.
   a connection ends once the client has closed it, and is only read from after [wait] *)
let with_server ?(answer = "") ?(wait = Lwt.return_unit) =
  with_connections (fun client ->
      let received = Buffer.create 100 in
      let buffer = Bytes.create 4096 in
      let rec go () =
        let%lwt length =
          try%lwt Lwt_unix.read client buffer 0 4096
          with Unix.Unix_error _ -> Lwt.return 0
        in
        match length with
        | 0 ->
            let%lwt () = Lwt_unix.close client in
            Lwt.return (Buffer.contents received)
        | length ->
            Buffer.add_subbytes received buffer 0 length ;
            let%lwt _ =
              Lwt_result.catch (fun () ->
                  Lwt_unix.write_string client answer 0 (String.length answer) )
            in
            go ()
      in
      let%lwt () = wait in
      go () )

(* the server can take a moment to notice a connection *)
let rec next connections =
  match Queue.take_opt connections with
  | Some connection ->
      connection
  | None ->
      let%lwt () = Lwt_unix.sleep 0.005 in
      next connections

let credentials = Aws_s3.Credentials.make ~access_key:"a" ~secret_key:"b" ()

let delete endpoint () =
  S3.delete ~credentials ~endpoint ~bucket:"test" ~key:"a" ()

let sha256 data = Digestif.SHA256.(to_raw_string (digest_string data))

(* in parts, like a file. [closed] is how often it was closed. it can't be read after that *)
let contents_of ?(closed = ref 0) ?(read_late = ref false) ?size data :
    Util.Contents.t =
  let offset = ref 0 in
  let read () =
    if !closed > 0 then read_late := true ;
    let length = min Util.Contents.chunk_size (String.length data - !offset) in
    if length = 0 then Lwt.return_none
    else
      let part = String.sub data !offset length in
      offset := !offset + length ;
      (* others also get a turn while a file is read *)
      let%lwt () = Lwt.pause () in
      Lwt.return_some part
  in
  { size= Option.value size ~default:(String.length data)
  ; read
  ; close= (fun () -> incr closed ; Lwt.return_unit) }

(* data that's in memory, and a file *)
let put ~timeout endpoint data () =
  S3.with_timeout timeout
    (S3.put ~credentials ~endpoint ~bucket:"test" ~key:"a" ~data)
  |> Lwt_result.map ignore

let put_file ~timeout endpoint data () =
  let closed = ref 0 and read_late = ref false in
  let%lwt result =
    S3.put_contents ~credentials ~endpoint ~bucket:"test" ~key:"a" ~timeout
      ~sha256:(sha256 data)
      (contents_of ~closed ~read_late data)
  in
  check bool "closed" true (!closed > 0) ;
  let%lwt () = Lwt_unix.sleep 0.02 in
  check bool "read after that" false !read_late ;
  Lwt.return result

(* more than what fits into the buffers of both sockets *)
let large_file = String.make 50_000_000 'x'

let result = Alcotest.result unit string

let error_to_string result = Lwt_result.map_error S3.error_to_string result

let test_answer =
  with_server ~answer:"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n"
    (fun endpoint connections ->
      let%lwt actual =
        S3.with_timeout 5. (delete endpoint) |> error_to_string
      in
      check result "deleted" (Ok ()) actual ;
      let%lwt received = next connections in
      check bool "request" true
        (String.starts_with ~prefix:"DELETE /test/a HTTP/1.1\r\n" received) ;
      Lwt.return_unit )

let test_no_answer =
  with_server (fun endpoint connections ->
      let%lwt actual =
        S3.with_timeout 0.1 (delete endpoint) |> error_to_string
      in
      check result "gives up" (Error "timed out") actual ;
      (* only returns once the connection is closed *)
      let%lwt received = next connections in
      check bool "request" true (String.starts_with ~prefix:"DELETE" received) ;
      check bool "one connection" true (Queue.is_empty connections) ;
      Lwt.return_unit )

(* what's left of an upload isn't sent after we gave up on it, or it could end up in s3
   after its file was deleted *)
let test_unfinished_upload () =
  List.iter
    (fun (put, data) ->
      let started, start = Lwt.wait () in
      with_server ~wait:started
        (fun endpoint connections ->
          let%lwt actual =
            put ~timeout:0.2 endpoint data () |> error_to_string
          in
          check result "gives up" (Error "timed out") actual ;
          let%lwt () = Lwt_unix.sleep 0.05 in
          Lwt.wakeup_later start () ;
          let%lwt received = next connections in
          check bool "incomplete" true
            (String.length received < String.length data) ;
          Lwt.return_unit )
        () )
    (* the system has all of the second one already, but the server doesn't *)
    [ (put, large_file)
    ; (put, String.make 1_000_000 'x')
    ; (put_file, large_file)
    ; (put_file, String.make 1_000_000 'x') ]

(* it doesn't have to be sent if the answer doesn't depend on it either *)
let test_early_answer () =
  List.iter
    (fun put ->
      with_server ~answer:"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"
        ~wait:(Lwt_unix.sleep 0.05)
        (fun endpoint connections ->
          let%lwt actual =
            put ~timeout:5. endpoint large_file () |> error_to_string
          in
          check result "refused" (Error "forbidden") actual ;
          let%lwt received = next connections in
          check bool "incomplete" true
            (String.length received < String.length large_file) ;
          Lwt.return_unit )
        () )
    [put; put_file]

(* for a body that's sent somewhere else *)
let test_streams () =
  let read ?size data =
    let closed = ref 0 in
    let%lwt parts =
      contents_of ~closed ?size data
      |> Util.Contents.to_stream |> Lwt_stream.to_list |> Lwt_result.ok
      |> fun parts -> Lwt.catch (fun () -> parts) Lwt.return_error
    in
    Lwt.return (Result.map (String.concat "") parts, !closed)
  in
  let run f = Lwt_main.run f in
  let data = String.init 200_000 (fun i -> Char.chr (i mod 256)) in
  List.iter
    (fun data ->
      let result, closed = run (read data) in
      check bool "the same" true (result = Ok data) ;
      check int "closed at the end" 1 closed )
    [""; "a"; data] ;
  List.iter
    (fun size ->
      let result, _ = run (read ~size data) in
      check bool "wrong size" true (result = Error Util.Contents.Wrong_size) )
    [0; 100; 199_999; 200_001]

let answer ?(body = "<Error><Code>Some</Code><Message>x</Message></Error>")
    status =
  Printf.sprintf "HTTP/1.1 %s\r\nContent-Length: %d\r\n\r\n%s" status
    (String.length body) body

(* only an answer means that nothing will happen later *)
let test_refusals () =
  let check_all expected answers =
    List.iter
      (fun answer ->
        with_server ~answer
          (fun endpoint _ ->
            match%lwt S3.with_timeout 0.2 (delete endpoint) with
            | Ok () ->
                fail "should have failed"
            | Error e ->
                check bool (String.escaped answer) expected (S3.is_refusal e) ;
                Lwt.return_unit )
          () )
      answers
  in
  check_all true
    [ answer "403 Forbidden"
    ; answer "404 Not Found"
    ; answer "429 Too Many Requests"
    ; answer "500 Internal Server Error"
    ; answer "503 Slow Down" ] ;
  check_all false
    [ ""
    ; "HTTP/1.1 503"
    ; "nonsense\r\n\r\n"
    ; answer "502 Bad Gateway"
    ; answer "504 Gateway Timeout"
    ; answer ~body:"<html>" "502 Bad Gateway"
    ; answer ~body:"<html>" "504 Gateway Timeout" ]

(* s3 always says which version of a file it has now *)
let test_upload_answers () =
  List.iter
    (fun (answer, expected, is_refusal) ->
      with_server ~answer
        (fun endpoint _ ->
          let%lwt actual = put_file ~timeout:5. endpoint "hello" () in
          ( match actual with
          | Error e ->
              check bool "refused" is_refusal (S3.is_refusal e)
          | Ok () ->
              () ) ;
          let%lwt actual = error_to_string (Lwt.return actual) in
          check result (String.escaped answer) expected actual ;
          Lwt.return_unit )
        () )
    [ ( "HTTP/1.1 200 OK\r\nETag: \"a\"\r\nContent-Length: 0\r\n\r\n"
      , Ok ()
      , false )
    ; ( answer ~body:"" "200 OK"
      , Error {|failed: Failure("didn't say that it has the file")|}
      , false )
    ; (answer "403 Forbidden", Error "forbidden", true)
    ; (answer "400 Bad Request", Error "unknown error 400: Some", true)
    ; ( answer ~body:"" "301 Moved Permanently"
      , Error "unknown error 301: Moved Permanently"
      , true )
    ; ( answer ~body:"<html>" "502 Bad Gateway"
      , Error "unknown error 502: Bad Gateway"
      , false ) ]

(* looking up the host and connecting can take longer than the timeout *)
let test_connected_too_late =
  with_server (fun endpoint connections ->
      let request = S3.{is_abandoned= true; abort= ignore} in
      let%lwt actual =
        Lwt.with_value S3.Io.current (Some request) (delete endpoint)
        |> error_to_string
      in
      check result "fails" (Error "timed out") actual ;
      let%lwt received = next connections in
      check string "nothing is sent" "" received ;
      Lwt.return_unit )

(* s3 calculates the signature from what it received *)
let check_signature request =
  let lines = Str.split (Str.regexp_string "\r\n") request in
  let meth, path =
    Scanf.sscanf (List.hd lines) "%s %s" (fun meth path -> (meth, path))
  in
  let header name =
    List.find_map
      (fun line ->
        match String.index_opt line ':' with
        | Some i when String.lowercase_ascii (String.sub line 0 i) = name ->
            Some (String.trim (Str.string_after line (i + 1)))
        | _ ->
            None )
      lines
    |> Option.get
  in
  let authorization = header "authorization" in
  let signed_names =
    let start = "SignedHeaders=" in
    let pos = Str.search_forward (Str.regexp_string start) authorization 0 in
    Str.string_after authorization (pos + String.length start)
    |> String.split_on_char ',' |> List.hd |> String.split_on_char ';'
  in
  let sent_at = header "x-amz-date" in
  let date = String.sub sent_at 0 8 and time = String.sub sent_at 9 6 in
  let open Aws_s3.Authorization in
  let scope = make_scope ~date ~region:"test" ~service:"s3" in
  let signature, signed_headers =
    make_signature ~date ~time ~verb:meth ~path ~query:[] ~scope
      ~headers:
        (List.fold_left
           (fun headers key ->
             Aws_s3__Headers.add ~key ~value:(header key) headers )
           Aws_s3__Headers.empty signed_names )
      ~payload_sha:(header "x-amz-content-sha256")
      ~signing_key:
        (make_signing_key ~date ~region:"test" ~credentials ~service:"s3" ())
  in
  check bool "signs where it goes" true (List.mem "host" signed_names) ;
  check string "signature"
    (make_auth_header ~credentials ~scope ~signed_headers ~signature)
    authorization

(* closes it too *)
let read_all (contents : Util.Contents.t) : string Lwt.t =
  Lwt.finalize
    (fun () -> Util.Contents.to_bytes contents >|= Bytes.to_string)
    contents.close

(* what each of the blob store's requests makes of an answer *)
let test_blob_store () =
  let connect endpoint =
    Blob_store.connect_s3
      { blobs_enabled= true
      ; backups_enabled= false
      ; backup_interval_s= 0.
      ; endpoint= None
      ; region= "test"
      ; bucket= "test"
      ; access_key= "a"
      ; secret_key= "b"
      ; cdn_url= None
      ; credentials_obj= credentials
      ; endpoint_obj= endpoint }
  in
  let show f = function
    | Ok result ->
        f result
    | Error (Blob_store.Not_allowed _) ->
        "not allowed"
    | Error (Refused _) ->
        "refused"
    | Error (No_answer _) ->
        "no answer"
  in
  let check_all answer expected =
    let check_one name expected request =
      with_server ~answer
        (fun endpoint connections ->
          let%lwt actual = request (connect endpoint) in
          check string
            (name ^ ": " ^ List.hd (String.split_on_char '\r' answer))
            expected actual ;
          next connections >|= ignore )
        ()
    in
    let put, get, delete, exists, list = expected in
    let get_size =
      match get with
      | "missing" | "not allowed" | "refused" | "no answer" ->
          get
      | contents ->
          string_of_int (String.length contents)
    in
    check_one "put" put (fun s3 ->
        s3.put ~key:"a" ~sha256:(sha256 "data") (contents_of "data")
        >|= show (fun () -> "done") ) ;
    check_one "get" get (fun s3 ->
        match%lwt s3.get ~key:"a" with
        | Ok (Some contents) ->
            read_all contents
        | answer ->
            Lwt.return (show (fun _ -> "missing") answer) ) ;
    check_one "size" get_size (fun s3 ->
        s3.size ~key:"a"
        >|= show (Option.fold ~none:"missing" ~some:string_of_int) ) ;
    check_one "delete" delete (fun s3 ->
        s3.delete ~key:"a" >|= show (fun () -> "done") ) ;
    check_one "exists" exists (fun s3 ->
        s3.exists ~key:"a" >|= show Bool.to_string ) ;
    check_one "list" list (fun s3 ->
        s3.list ~prefix:"a" >|= show (String.concat ",") )
  in
  let refused = ("refused", "refused", "refused", "refused", "refused") in
  let no_answer =
    ("no answer", "no answer", "no answer", "no answer", "no answer")
  in
  let files ?(storage_class = "STANDARD") keys =
    let file key =
      Printf.sprintf
        "<Contents><Key>%s</Key><Size>1</Size><ETag>\"a\"</ETag><LastModified>2026-01-01T00:00:00.000Z</LastModified><StorageClass>%s</StorageClass></Contents>"
        key storage_class
    in
    Printf.sprintf
      "<ListBucketResult><Name>test</Name><Prefix>a</Prefix><KeyCount>%d</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>%s</ListBucketResult>"
      (List.length keys)
      (String.concat "" (List.map file keys))
  in
  List.iter
    (fun (storage_class, keys) ->
      let body = files ~storage_class keys in
      check_all
        (Printf.sprintf
           "HTTP/1.1 200 OK\r\nETag: a\r\nContent-Length: %d\r\n\r\n%s"
           (String.length body) body )
        ( "done"
        , body
        , "done"
        , "true"
        , String.concat "," (List.filter (String.starts_with ~prefix:"a") keys)
        ) )
    [ ("STANDARD", [])
    ; ("STANDARD", ["a/b"])
    ; ("STANDARD", ["a/b"; "a/c"])
    ; ("STANDARD", ["a/b"; "b/a"])
    ; (* one that aws-s3 doesn't know *)
      ("INTELLIGENT_TIERING", ["a/b"]) ] ;
  let list = files ["a/b"; "a/c"] in
  let cut_off = String.sub list 0 (String.length list - 30) in
  List.iter
    (fun body ->
      check_all (answer ~body "200 OK")
        ("no answer", body, "done", "true", "no answer") )
    ["<html>"; cut_off] ;
  check_all (answer "404 Not Found")
    ("refused", "missing", "done", "false", "refused") ;
  check_all (answer "403 Forbidden")
    ("not allowed", "not allowed", "not allowed", "not allowed", "not allowed") ;
  check_all (answer "500 Internal Server Error") refused ;
  (* there's no first byte in an empty file *)
  check_all
    (answer "416 Range Not Satisfiable")
    ("refused", "refused", "refused", "true", "refused") ;
  check_all (answer "504 Gateway Timeout") no_answer ;
  let check_request ?(is_ours = false) name expected request =
    with_server ~answer:(answer "404 Not Found")
      (fun endpoint connections ->
        let%lwt _ = request (connect endpoint) in
        let%lwt received = next connections in
        check bool
          (name ^ ": " ^ received)
          true
          (Util.str_contains ~affix:expected received) ;
        if is_ours then check_signature received ;
        Lwt.return_unit )
      ()
  in
  check_request "only reads one byte" "bytes=0-0" (fun s3 -> s3.exists ~key:"a") ;
  (* the same way in all requests *)
  let key = "blobs/did:web:localhost%3A80/a" in
  let sent_key = " /test/blobs/did:web:localhost:80/a HTTP/1.1" in
  check_request "puts" ("PUT" ^ sent_key) ~is_ours:true (fun s3 ->
      s3.put ~key ~sha256:(sha256 "data") (contents_of "data") ) ;
  check_request "gets" ("GET" ^ sent_key) ~is_ours:true (fun s3 -> s3.get ~key) ;
  check_request "asks for the size" ("HEAD" ^ sent_key) ~is_ours:true (fun s3 ->
      s3.size ~key ) ;
  (* this is where the other requests put its files *)
  check_request "decodes did:webs with a port"
    "prefix=blobs/did:web:localhost:80/ " (fun s3 ->
      s3.list ~prefix:"blobs/did:web:localhost%3A80/" )

(* files *)

let () = S3.first_pause := 0.01

let file = String.init 300_000 (fun i -> Char.chr (i * i / 7 mod 256))

let head ?(headers = []) status length =
  String.concat "\r\n"
    ( ("HTTP/1.1 " ^ status)
    :: Printf.sprintf "Content-Length: %d" length
    :: headers )
  ^ "\r\n\r\n"

(* sends what [answer] returns for each request. after that it hangs up if [hangs_up], or
   only once the client has. both get the number of the request. [f] gets the client's
   contents and a function that waits for all requests, with how much of each answer was
   sent *)
let with_file ?(hangs_up = fun _ -> true) answer f =
  let count = ref 0 in
  with_connections
    (fun client ->
      incr count ;
      let buffer = Bytes.create 4096 in
      let%lwt length = Lwt_unix.read client buffer 0 4096 in
      let request = Bytes.sub_string buffer 0 length in
      let n = !count in
      let answer = answer n request in
      let rec send sent =
        if sent = String.length answer then Lwt.return sent
        else
          match%lwt
            Lwt_unix.write_string client answer sent
              (min 10_000 (String.length answer - sent))
          with
          | length ->
              send (sent + length)
          | exception Unix.Unix_error _ ->
              Lwt.return sent
      in
      let%lwt sent = send 0 in
      let%lwt () =
        if hangs_up n then Lwt.return_unit
        else
          try%lwt Lwt_unix.read client buffer 0 1 >|= ignore
          with Unix.Unix_error _ -> Lwt.return_unit
      in
      let%lwt () = Lwt_unix.close client in
      Lwt.return (request, sent) )
    (fun endpoint connections ->
      let requests () =
        Lwt_list.map_s (fun _ -> next connections) (List.init !count ignore)
      in
      let get () =
        S3.get_contents ~credentials ~endpoint ~bucket:"test" ~key:"a"
          ~timeout:0.5 ~max_size:1_000_000
          ~temp_dir:(Filename.get_temp_dir_name ())
          ()
        |> error_to_string
      in
      f get requests )

let open_file get =
  get () >|= function Ok contents -> contents | Error e -> fail e

let test_file () =
  List.iter
    (fun size ->
      let file = String.sub file 0 size in
      with_file
        (fun _ _ -> head "200 OK" size ^ file)
        (fun get requests ->
          let%lwt contents = open_file get in
          check int "size" size contents.size ;
          let%lwt actual = read_all contents in
          check bool "contents" true (file = actual) ;
          let%lwt requests = requests () in
          check int "requests" 1 (List.length requests) ;
          let request = fst (List.hd requests) in
          check bool "request" true
            (String.starts_with ~prefix:"GET /test/a HTTP/1.1\r\n" request) ;
          check_signature request ;
          Lwt.return_unit )
        () )
    [0; 1; String.length file]

let () =
  Sys.(set_signal sigpipe Signal_ignore) ;
  run "s3 client"
    [ ( "timeouts"
      , [ test_case "answer" `Quick test_answer
        ; test_case "no answer" `Quick test_no_answer
        ; test_case "unfinished upload" `Quick test_unfinished_upload
        ; test_case "early answer" `Quick test_early_answer
        ; test_case "refusals" `Quick test_refusals
        ; test_case "answers to uploads" `Quick test_upload_answers
        ; test_case "connected too late" `Quick test_connected_too_late ] )
    ; ( "files"
      , [ test_case "sent" `Quick test_streams
        ; test_case "whole files" `Quick test_file ] )
    ; ("blob store", [test_case "answers" `Quick test_blob_store]) ]
