open Alcotest
open Lwt.Syntax
open Test_support

let run_lwt f = Lwt_main.run (f ())

(* helpers *)
let test_string = testable Fmt.string String.equal

let test_bytes =
  testable
    (Fmt.of_to_string (fun b -> String.sub (Bytes.to_string b) 0 10))
    Bytes.equal

(** query tests *)

let test_query_success () =
  run_lwt
  @@ fun () ->
  let response =
    Mock_http.json_response
      (`Assoc
         [("did", `String "did:plc:123"); ("handle", `String "test.bsky.social")]
      )
  in
  let* result, requests =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        C.query client "com.atproto.identity.resolveHandle"
          (`Assoc [("handle", `String "test.bsky.social")])
          (fun json ->
            let open Yojson.Safe.Util in
            Ok (json |> member "did" |> to_string) ) )
  in
  check test_string "result" "did:plc:123" result ;
  check int "request count" 1 (List.length requests) ;
  let req = List.hd requests in
  Test_utils.assert_request_path "/xrpc/com.atproto.identity.resolveHandle" req ;
  Test_utils.assert_request_method `GET req ;
  Test_utils.assert_request_query_param "handle" "test.bsky.social" req ;
  Lwt.return_unit

let test_query_with_multiple_params () =
  run_lwt
  @@ fun () ->
  let response = Mock_http.json_response (`Assoc [("followers", `List [])]) in
  let* _, requests =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        C.query client "app.bsky.graph.getFollowers"
          (`Assoc
             [ ("actor", `String "did:plc:123")
             ; ("limit", `Int 50)
             ; ("cursor", `String "abc123") ] )
          (fun _ -> Ok ()) )
  in
  let req = List.hd requests in
  Test_utils.assert_request_query_param "actor" "did:plc:123" req ;
  Test_utils.assert_request_query_param "limit" "50" req ;
  Test_utils.assert_request_query_param "cursor" "abc123" req ;
  Lwt.return_unit

let test_query_error_response () =
  run_lwt
  @@ fun () ->
  let response =
    Mock_http.error_response ~status:`Bad_request ~error:"InvalidHandle"
      ~message:"Handle not found" ()
  in
  let* () =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        Lwt.catch
          (fun () ->
            let* _ =
              C.query client "com.atproto.identity.resolveHandle"
                (`Assoc [("handle", `String "invalid")])
                (fun _ -> Ok ())
            in
            fail "should have raised Xrpc_error" )
          (function
            | Hermes.Xrpc_error {status; error; message} ->
                check int "status" 400 status ;
                check test_string "error" "InvalidHandle" error ;
                check (option test_string) "message" (Some "Handle not found")
                  message ;
                Lwt.return_unit
            | e ->
                Lwt.reraise e ) )
    |> Lwt.map fst
  in
  Lwt.return_unit

let test_query_empty_response () =
  run_lwt
  @@ fun () ->
  let response = Mock_http.empty_response () in
  let* result, _ =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        C.query client "some.endpoint" (`Assoc []) (fun _ -> Ok "empty") )
  in
  check test_string "result" "empty" result ;
  Lwt.return_unit

let test_query_bytes () =
  run_lwt
  @@ fun () ->
  let response =
    Mock_http.bytes_response ~content_type:"image/jpeg" "fake-image-data"
  in
  let* (data, content_type), requests =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        C.query_bytes client "com.atproto.sync.getBlob"
          (`Assoc [("did", `String "did:plc:123"); ("cid", `String "bafyabc")]) )
  in
  check test_bytes "data" (Bytes.of_string "fake-image-data") data ;
  check test_string "content_type" "image/jpeg" content_type ;
  let req = List.hd requests in
  Test_utils.assert_request_has_header "accept" "*/*" req ;
  Lwt.return_unit

let test_query_stream () =
  run_lwt
  @@ fun () ->
  let response =
    Mock_http.bytes_response ~content_type:"application/vnd.ipld.car"
      "chunked-car-data"
  in
  let* (body, content_type), requests =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        C.query_stream client "com.atproto.sync.getRepo"
          (`Assoc [("did", `String "did:plc:123")]) )
  in
  let* data = Cohttp_lwt.Body.to_string body in
  check test_string "data" "chunked-car-data" data ;
  check test_string "content_type" "application/vnd.ipld.car" content_type ;
  let req = List.hd requests in
  Test_utils.assert_request_has_header "accept" "*/*" req ;
  Lwt.return_unit

(* the caller sends the request, with everything that belongs to it *)
let test_query_stream_with () =
  let sent = ref [] in
  let query status =
    run_lwt
    @@ fun () ->
    let get ~headers uri =
      sent := (Uri.path_and_query uri, headers) :: !sent ;
      Mock_http.bytes_response ~status ~content_type:"image/png" "file"
      |> Mock_http.make_cohttp_response |> Lwt.return
    in
    let* result, requests =
      Test_utils.with_mock_responses [] (fun (module C) client ->
          C.set_session client (Test_utils.make_test_session ()) ;
          Lwt.catch
            (fun () ->
              let* body, _ =
                C.query_stream ~get client "some.endpoint"
                  (`Assoc [("a", `String "b c")])
              in
              let* body = Cohttp_lwt.Body.to_string body in
              Lwt.return_ok body )
            (function
              | Hermes.Xrpc_error {status; _} ->
                  Lwt.return_error status
              | e ->
                  Lwt.reraise e ) )
    in
    Alcotest.(check int) "isn't sent twice" 0 (List.length requests) ;
    Lwt.return result
  in
  let check = Alcotest.(check (result string int)) in
  check "the body" (Ok "file") (query `OK) ;
  check "an error" (Error 404) (query `Not_found) ;
  match !sent with
  | [_; (target, headers)] ->
      Alcotest.(check string) "target" "/xrpc/some.endpoint?a=b%20c" target ;
      Alcotest.(check bool)
        "with the session" true
        (Cohttp.Header.mem headers "authorization") ;
      Alcotest.(check (option string))
        "accept" (Some "*/*")
        (Cohttp.Header.get headers "accept")
  | _ ->
      fail "expected two requests"

(* the body is somewhere else, which the session isn't for *)
let test_query_stream_redirected () =
  let query ?get_redirected ?(headers = [("Location", "/files/abc?a=b")]) () =
    run_lwt
    @@ fun () ->
    let response =
      Mock_http.json_response ~status:`Found ~headers (`Assoc [])
    in
    let* result, _ =
      Test_utils.with_mock_responses [response] (fun (module C) client ->
          C.set_session client
            { access_jwt= "secret"
            ; refresh_jwt= "secret"
            ; did= "did:plc:123"
            ; handle= "test.bsky.social"
            ; pds_uri= None
            ; email= None
            ; email_confirmed= None
            ; email_auth_factor= None
            ; active= None
            ; status= None } ;
          Lwt.catch
            (fun () ->
              let* body, content_type =
                C.query_stream ?get_redirected client "some.endpoint" (`Assoc [])
              in
              let* body = Cohttp_lwt.Body.to_string body in
              Lwt.return_ok (body, content_type) )
            (function
              | Hermes.Xrpc_error {status; _} ->
                  Lwt.return_error status
              | e ->
                  Lwt.reraise e ) )
    in
    Lwt.return result
  in
  let requests = ref [] in
  let get_redirected status ~headers uri =
    requests := (Uri.path_and_query uri, headers) :: !requests ;
    Mock_http.bytes_response ~status ~content_type:"image/png" "file"
    |> Mock_http.make_cohttp_response |> Lwt.return
  in
  let check = check (result (pair string string) int) in
  check "without permission" (Error 302) (query ()) ;
  check "without a target" (Error 302)
    (query ~headers:[] ~get_redirected:(get_redirected `OK) ()) ;
  Alcotest.(check int) "not followed" 0 (List.length !requests) ;
  check "followed"
    (Ok ("file", "image/png"))
    (query ~get_redirected:(get_redirected `OK) ()) ;
  let target, headers = List.hd !requests in
  Alcotest.(check string) "target" "/files/abc?a=b" target ;
  Alcotest.(check (option string))
    "no session" None
    (Cohttp.Header.get headers "authorization") ;
  Alcotest.(check (option string))
    "other headers" (Some "*/*")
    (Cohttp.Header.get headers "accept") ;
  check "an error there" (Error 404)
    (query ~get_redirected:(get_redirected `Not_found) ()) ;
  check "can't be reached" (Error 0)
    (query ~get_redirected:(fun ~headers:_ _ -> Lwt.fail Not_found) ())

(** procedure tests *)

let test_procedure_success () =
  run_lwt
  @@ fun () ->
  let response =
    Mock_http.json_response
      (`Assoc [("uri", `String "at://did:plc:123/app.bsky.feed.post/abc")])
  in
  let* result, requests =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        C.procedure client "com.atproto.repo.createRecord" (`Assoc [])
          (Some
             (`Assoc
                [ ("repo", `String "did:plc:123")
                ; ("collection", `String "app.bsky.feed.post")
                ; ( "record"
                  , `Assoc [("text", `String "This post was sent from PDSls")]
                  ) ] ) )
          (fun json ->
            let open Yojson.Safe.Util in
            Ok (json |> member "uri" |> to_string) ) )
  in
  check test_string "uri" "at://did:plc:123/app.bsky.feed.post/abc" result ;
  let req = List.hd requests in
  Test_utils.assert_request_method `POST req ;
  Test_utils.assert_request_path "/xrpc/com.atproto.repo.createRecord" req ;
  Test_utils.assert_request_has_header "content-type" "application/json" req ;
  Test_utils.assert_request_body_contains "This post was sent from PDSls" req ;
  Lwt.return_unit

let test_procedure_no_input () =
  run_lwt
  @@ fun () ->
  let response = Mock_http.empty_response () in
  let* _, requests =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        C.procedure client "com.atproto.server.deleteSession" (`Assoc []) None
          (fun _ -> Ok () ) )
  in
  let req = List.hd requests in
  Test_utils.assert_request_method `POST req ;
  check (option test_string) "body" (Some "") req.body ;
  Lwt.return_unit

let test_procedure_bytes () =
  run_lwt
  @@ fun () ->
  let response = Mock_http.empty_response () in
  let* result, requests =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        C.procedure_bytes client "com.atproto.repo.importRepo" (`Assoc [])
          (Some (Bytes.of_string "fake-car-data"))
          ~content_type:"application/vnd.ipld.car" )
  in
  check (option (pair test_bytes test_string)) "result" None result ;
  let req = List.hd requests in
  Test_utils.assert_request_has_header "content-type" "application/vnd.ipld.car"
    req ;
  Test_utils.assert_request_has_header "accept" "*/*" req ;
  check (option test_string) "body" (Some "fake-car-data") req.body ;
  Lwt.return_unit

let test_procedure_blob () =
  run_lwt
  @@ fun () ->
  let response =
    Mock_http.json_response
      (`Assoc
         [ ( "blob"
           , `Assoc
               [ ("$type", `String "blob")
               ; ("ref", `Assoc [("$link", `String "bafyabc")])
               ; ("mimeType", `String "image/jpeg")
               ; ("size", `Int 1234) ] ) ] )
  in
  let* result, requests =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        C.procedure_blob client "com.atproto.repo.uploadBlob" (`Assoc [])
          (Bytes.of_string "fake-image-bytes") ~content_type:"image/jpeg"
          (fun json ->
            let open Yojson.Safe.Util in
            Ok (json |> member "blob" |> member "mimeType" |> to_string) ) )
  in
  check test_string "mimeType" "image/jpeg" result ;
  let req = List.hd requests in
  Test_utils.assert_request_has_header "content-type" "image/jpeg" req ;
  check (option test_string) "body" (Some "fake-image-bytes") req.body ;
  Lwt.return_unit

(** authentication tests *)

let test_auth_header_added () =
  run_lwt
  @@ fun () ->
  let response = Mock_http.json_response (`Assoc []) in
  let* _, requests =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        let session = Test_utils.make_test_session () in
        C.set_session client session ;
        C.query client "some.endpoint" (`Assoc []) (fun _ -> Ok ()) )
  in
  let req = List.hd requests in
  Test_utils.assert_request_has_auth_header req ;
  Lwt.return_unit

let test_session_can_be_cleared () =
  run_lwt
  @@ fun () ->
  let response = Mock_http.json_response (`Assoc []) in
  let* _, requests =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        let session = Test_utils.make_test_session () in
        C.set_session client session ;
        C.clear_session client ;
        C.query client "some.endpoint" (`Assoc []) (fun _ -> Ok ()) )
  in
  let req = List.hd requests in
  let has_auth = Cohttp.Header.get req.headers "authorization" in
  check (option test_string) "no auth header" None has_auth ;
  Lwt.return_unit

(** error handling tests *)

let test_401_unauthorized () =
  run_lwt
  @@ fun () ->
  let response =
    Mock_http.error_response ~status:`Unauthorized ~error:"AuthRequired"
      ~message:"Authentication required" ()
  in
  let* () =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        Lwt.catch
          (fun () ->
            let* _ =
              C.query client "some.protected.endpoint" (`Assoc []) (fun _ ->
                  Ok () )
            in
            fail "should have raised" )
          (function
            | Hermes.Xrpc_error {status= 401; error= "AuthRequired"; _} ->
                Lwt.return_unit
            | e ->
                Lwt.reraise e ) )
    |> Lwt.map fst
  in
  Lwt.return_unit

let test_429_rate_limited () =
  let limited_for headers =
    run_lwt
    @@ fun () ->
    let response =
      Mock_http.json_response ~status:`Too_many_requests ~headers (`Assoc [])
    in
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        let* () =
          Lwt.catch
            (fun () ->
              let* _ = C.query_stream client "some.endpoint" (`Assoc []) in
              fail "should have raised" )
            (function
              | Hermes.Xrpc_error {status= 429; _} ->
                  Lwt.return_unit
              | e ->
                  Lwt.reraise e )
        in
        Lwt.return
          (Option.map
             (fun time -> Float.round (time -. Unix.gettimeofday ()))
             (C.get_rate_limited_until client) ) )
    |> Lwt.map fst
  in
  let check = check (option (float 1.5)) in
  let reset = Printf.sprintf "%.0f" (Unix.gettimeofday () +. 100.) in
  check "unix time" (Some 100.) (limited_for [("RateLimit-Reset", reset)]) ;
  check "seconds" (Some 100.) (limited_for [("RateLimit-Reset", "100")]) ;
  check "retry-after" (Some 100.)
    (limited_for [("Retry-After", "100"); ("RateLimit-Reset", "5")]) ;
  check "a date" None
    (limited_for [("Retry-After", "Tue, 29 Dec 2026 07:28:00 GMT")]) ;
  check "neither" None (limited_for [])

let test_500_server_error () =
  run_lwt
  @@ fun () ->
  let response =
    Mock_http.error_response ~status:`Internal_server_error
      ~error:"InternalServerError" ()
  in
  let* () =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        Lwt.catch
          (fun () ->
            let* _ =
              C.query client "some.endpoint" (`Assoc []) (fun _ -> Ok ())
            in
            fail "Should have raised" )
          (function
            | Hermes.Xrpc_error {status= 500; _} ->
                Lwt.return_unit
            | e ->
                Lwt.reraise e ) )
    |> Lwt.map fst
  in
  Lwt.return_unit

let test_malformed_error_response () =
  run_lwt
  @@ fun () ->
  let response =
    { Mock_http.status= `Bad_request
    ; headers= [("content-type", "application/json")]
    ; body= "not valid json" }
  in
  let* () =
    Test_utils.with_mock_responses [response] (fun (module C) client ->
        Lwt.catch
          (fun () ->
            let* _ =
              C.query client "some.endpoint" (`Assoc []) (fun _ -> Ok ())
            in
            fail "should have raised" )
          (function
            | Hermes.Xrpc_error {status= 400; error= "UnknownError"; _} ->
                Lwt.return_unit
            | e ->
                Lwt.reraise e ) )
    |> Lwt.map fst
  in
  Lwt.return_unit

(** client creation tests *)

let test_make_client () =
  let client = Hermes.make_client ~service:"https://api.bsky.app" () in
  let service = Hermes.get_service client in
  check (option test_string) "host" (Some "api.bsky.app") (Uri.host service)

let test_client_service_urls () =
  let urls =
    [ "https://bsky.social"
    ; "https://api.bsky.app"
    ; "http://localhost:3000"
    ; "https://pds.example.com:8080" ]
  in
  List.iter
    (fun url ->
      let client = Hermes.make_client ~service:url () in
      let service = Hermes.get_service client in
      check bool "service set" true (String.length (Uri.to_string service) > 0) )
    urls

let test_get_session_unauthenticated () =
  let client = Hermes.make_client ~service:"https://example.com" () in
  check (option reject) "no session" None (Hermes.get_session client)

(** tests *)

let query_tests =
  [ ("query success", `Quick, test_query_success)
  ; ("query with multiple params", `Quick, test_query_with_multiple_params)
  ; ("query error response", `Quick, test_query_error_response)
  ; ("query empty response", `Quick, test_query_empty_response)
  ; ("query bytes", `Quick, test_query_bytes)
  ; ("query stream", `Quick, test_query_stream)
  ; ("query stream redirected", `Quick, test_query_stream_redirected)
  ; ("query stream with another client", `Quick, test_query_stream_with) ]

let procedure_tests =
  [ ("procedure success", `Quick, test_procedure_success)
  ; ("procedure no input", `Quick, test_procedure_no_input)
  ; ("procedure bytes", `Quick, test_procedure_bytes)
  ; ("procedure blob", `Quick, test_procedure_blob) ]

let auth_tests =
  [ ("auth header added", `Quick, test_auth_header_added)
  ; ("session can be cleared", `Quick, test_session_can_be_cleared) ]

let error_tests =
  [ ("401 unauthorized", `Quick, test_401_unauthorized)
  ; ("429 rate limited", `Quick, test_429_rate_limited)
  ; ("500 server error", `Quick, test_500_server_error)
  ; ("malformed error response", `Quick, test_malformed_error_response) ]

let creation_tests =
  [ ("make_client", `Quick, test_make_client)
  ; ("service URLs", `Quick, test_client_service_urls)
  ; ("get_session unauthenticated", `Quick, test_get_session_unauthenticated) ]

let () =
  run "Client"
    [ ("query", query_tests)
    ; ("procedure", procedure_tests)
    ; ("auth", auth_tests)
    ; ("errors", error_tests)
    ; ("creation", creation_tests) ]
