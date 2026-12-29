open Alcotest
open Pegasus
module S3 = Util.S3_client

(* a server that remembers what it received, and sends [answer] as soon as it gets
   something. [f] gets its endpoint and connections, which end once the client has
   closed them *)
let with_server ?(answer = "") f () =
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
               Lwt_unix.write_string client answer 0 (String.length answer)
             in
             go ()
       in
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
      (* the upload doesn't fit into the socket's buffers *)
      let data = String.make 1_000_000 'x' in
      let%lwt actual =
        S3.with_timeout 0.1
          (S3.put ~credentials ~endpoint ~bucket:"test" ~key:"a" ~data)
        |> Lwt_result.map ignore |> error_to_string
      in
      check result "gives up on an upload" (Error "timed out") actual ;
      let%lwt _ = next connections in
      Lwt.return_unit )

(* looking up the host and connecting can take longer than the timeout *)
let test_connected_too_late =
  with_server (fun endpoint connections ->
      let request = S3.{is_abandoned= true; close= ignore} in
      let%lwt actual =
        Lwt.with_value S3.Io.current (Some request) (delete endpoint)
        |> error_to_string
      in
      check result "fails" (Error "timed out") actual ;
      let%lwt received = next connections in
      check string "nothing is sent" "" received ;
      Lwt.return_unit )

let () =
  run "s3 client"
    [ ( "timeouts"
      , [ test_case "answer" `Quick test_answer
        ; test_case "no answer" `Quick test_no_answer
        ; test_case "connected too late" `Quick test_connected_too_late ] ) ]
