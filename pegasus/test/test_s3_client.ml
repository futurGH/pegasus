open Alcotest
open Pegasus
open Lwt.Infix
module S3 = Util.S3_client

(* a server that remembers what it received, and sends [answer] as soon as it gets
   something. [f] gets its endpoint and connections, which end once the client has
   closed them. it only starts to read from one after [wait] *)
let with_server ?(answer = "") ?(wait = Lwt.return_unit) f () =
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
     let receive client =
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
       go ()
     in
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

let put endpoint data () =
  S3.put ~credentials ~endpoint ~bucket:"test" ~key:"a" ~data ()
  |> Lwt_result.map ignore

(* more than what fits into the buffers of both sockets *)
let large_file = String.make 50_000_000 'x'

let result = Alcotest.result unit string

let error_to_string = Lwt_result.map_error S3.error_to_string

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
    (fun data ->
      let started, start = Lwt.wait () in
      with_server ~wait:started
        (fun endpoint connections ->
          let%lwt actual =
            S3.with_timeout 0.2 (put endpoint data) |> error_to_string
          in
          check result "gives up" (Error "timed out") actual ;
          let%lwt () = Lwt_unix.sleep 0.05 in
          Lwt.wakeup_later start () ;
          let%lwt received = next connections in
          check bool "incomplete" true
            (String.length received < String.length data) ;
          Lwt.return_unit )
        () )
    [ large_file
    ; (* the system has all of this one already, but the server doesn't *)
      String.make 1_000_000 'x' ]

(* it doesn't have to be sent if the answer doesn't depend on it either *)
let test_early_answer =
  with_server ~answer:"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"
    ~wait:(Lwt_unix.sleep 0.05) (fun endpoint connections ->
      let%lwt actual =
        S3.with_timeout 5. (put endpoint large_file) |> error_to_string
      in
      check result "refused" (Error "forbidden") actual ;
      let%lwt received = next connections in
      check bool "incomplete" true
        (String.length received < String.length large_file) ;
      Lwt.return_unit )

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
    check_one "put" put (fun s3 ->
        s3.put ~key:"a" "data" >|= show (fun () -> "done") ) ;
    check_one "get" get (fun s3 ->
        s3.get ~key:"a" >|= show (Option.value ~default:"missing") ) ;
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
  let check_request name expected request =
    with_server ~answer:(answer "404 Not Found")
      (fun endpoint connections ->
        let%lwt _ = request (connect endpoint) in
        let%lwt received = next connections in
        check bool
          (name ^ ": " ^ received)
          true
          (Util.str_contains ~affix:expected received) ;
        Lwt.return_unit )
      ()
  in
  check_request "only reads one byte" "bytes=0-0" (fun s3 -> s3.exists ~key:"a") ;
  (* this is where the other requests put its files *)
  check_request "decodes did:webs with a port"
    "prefix=blobs/did:web:localhost:80/ " (fun s3 ->
      s3.list ~prefix:"blobs/did:web:localhost%3A80/" )

let () =
  Sys.(set_signal sigpipe Signal_ignore) ;
  run "s3 client"
    [ ( "timeouts"
      , [ test_case "answer" `Quick test_answer
        ; test_case "no answer" `Quick test_no_answer
        ; test_case "unfinished upload" `Quick test_unfinished_upload
        ; test_case "early answer" `Quick test_early_answer
        ; test_case "refusals" `Quick test_refusals
        ; test_case "connected too late" `Quick test_connected_too_late ] )
    ; ("blob store", [test_case "answers" `Quick test_blob_store]) ]
