(* records, lexicons and apps from another server. unlike in most tests, that one can
   be on this machine *)

open Alcotest
open Pegasus

let did = "did:web:records.invalid"

let nested levels = String.make levels '[' ^ String.make levels ']'

(* the name of a record says what it's like *)
let value rkey =
  match String.split_on_char '-' rkey with
  | [("size" | "chunked"); size] ->
      Printf.sprintf {|{"text":"%s"}|} (String.make (int_of_string size) 'x')
  | ["depth"; levels] ->
      nested (int_of_string levels)
  | _ ->
      {|{"text":"short"}|}

let whole_record rkey =
  Printf.sprintf {|{"uri":"at://%s/com.example.record/%s","value":%s}|} did rkey
    (value rkey)

let client_path = "/client-metadata.json"

let routes =
  Dream.router
    [ Dream.get client_path (fun req ->
          let host = Option.get (Dream.header req "Host") in
          Dream.json
            (Printf.sprintf
               {|{"client_id":"http://%s%s","redirect_uris":["https://app.invalid/"],"scope":"atproto"}|}
               host client_path ) )
    ; Dream.get "/xrpc/com.atproto.repo.getRecord" (fun req ->
          let rkey = Option.get (Dream.query req "rkey") in
          let answer = String.split_on_char '-' rkey in
          let json = whole_record rkey in
          match answer with
          | ["chunked"; _] ->
              Dream.stream (fun stream ->
                  let rec write i =
                    if i >= String.length json then Lwt.return_unit
                    else
                      let length = min 50_000 (String.length json - i) in
                      let%lwt () =
                        Dream.write stream (String.sub json i length)
                      in
                      let%lwt () = Dream.flush stream in
                      write (i + length)
                  in
                  write 0 )
          | ["page"; size] ->
              Dream.html ("<p>" ^ String.make (int_of_string size) 'x')
          | ["error"; size] ->
              Dream.json ~status:`Bad_Request
                (Printf.sprintf {|{"error":"RecordNotFound","message":"%s"}|}
                   (String.make (int_of_string size) 'x') )
          | ["half"] ->
              Dream.json (String.sub json 0 20)
          | _ ->
              Dream.json json ) ]

let serve () =
  let socket = Unix.socket PF_INET SOCK_STREAM 0 in
  Unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) ;
  let port =
    match Unix.getsockname socket with ADDR_INET (_, port) -> port | _ -> 0
  in
  Unix.close socket ;
  Lwt.async (fun () -> Util.Http.serve ~interface:"127.0.0.1" ~port routes) ;
  let endpoint = Printf.sprintf "http://127.0.0.1:%d" port in
  let rec wait () =
    try%lwt
      Lwt.map ignore
        (Util.Http.fetch
           (Uri.of_string
              (endpoint ^ "/xrpc/com.atproto.repo.getRecord?rkey=a") ) )
    with _ ->
      let%lwt () = Lwt_unix.sleep 0.01 in
      wait ()
  in
  let%lwt () = wait () in
  Lwt.return endpoint

let cache_did did endpoint =
  `Assoc
    [ ("id", `String did)
    ; ( "service"
      , `List
          [ `Assoc
              [ ("id", `String "#atproto_pds")
              ; ("type", `String "AtprotoPersonalDataServer")
              ; ("serviceEndpoint", `String endpoint) ] ] ) ]
  |> Id_resolver.Did.Document.of_yojson |> Result.get_ok
  |> Ttl_cache.String_cache.set Id_resolver.Did.cache did

let works f =
  match%lwt f () with _ -> Lwt.return_true | exception _ -> Lwt.return_false

let fetches ~max_size ~pds ~did ~collection rkey =
  works (fun () ->
      Remote_record.fetch_up_to ~max_size ~pds ~did ~collection ~rkey )

(* whether the connection is closed instead of ending the response like a complete one *)
let is_cut_off response =
  match Dream.field response Util.Http.response_failed with
  | Some failed ->
      not (Lwt.is_sleeping failed)
  | None ->
      false

(* only has this part of the response *)
exception Cut_off of string

(* what getRecord answers for a record on the other server *)
let get_record db rkey =
  let target =
    Printf.sprintf
      "/xrpc/com.atproto.repo.getRecord?repo=%s&collection=com.example.record&rkey=%s"
      did rkey
  in
  let%lwt response =
    Api.Repo.GetRecord.handler ({req= Dream.request ~target ""; db} : Xrpc.init)
  in
  let%lwt body = Dream.body response in
  let content_type = Dream.header response "Content-Type" in
  if is_cut_off response then raise (Cut_off body) ;
  Lwt.return (Dream.status_to_int (Dream.status response), content_type, body)

let has_lexicon ~did nsid =
  Lwt.map Result.is_ok (Lexicon_resolver.fetch_lexicon ~did ~nsid)

let check_all name f expected =
  Lwt_list.iter_s
    (fun (rkey, is_ok) ->
      let%lwt result = f rkey in
      check bool (name ^ ": " ^ rkey) is_ok result ;
      Lwt.return_unit )
    expected

let open_db () =
  let path = Filename.temp_file "pegasus-records-test" ".db" in
  at_exit (fun () ->
      List.iter
        (fun suffix -> try Sys.remove (path ^ suffix) with Sys_error _ -> ())
        [""; "-wal"; "-shm"] ) ;
  let%lwt db =
    Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
  in
  let%lwt () = Migrations.run_migrations Data_store db in
  Data_store.pool := Some db ;
  Lwt.return db

let test_other_server pds () =
  let%lwt () =
    check_all "record"
      (fetches ~max_size:200_000 ~pds ~did ~collection:"com.example.record")
      [ ("short", true)
      ; ("size-190000", true)
      ; ("size-210000", false)
      ; ("depth-256", true)
      ; ("depth-4999", true)
      ; ("depth-5001", false) ]
  in
  let%lwt () =
    check_all "lexicon" (has_lexicon ~did)
      [ ("short", true)
      ; ("size-500000", true)
      ; ("size-600000", false)
      ; ("depth-2000000", false)
      ; ("short", true) ]
  in
  let%lwt db = open_db () in
  let%lwt () =
    Lwt_list.iter_s
      (fun rkey ->
        let%lwt status, content_type, body = get_record db rkey in
        check int (rkey ^ ": status") 200 status ;
        check (option string) (rkey ^ ": type") (Some Dream.application_json)
          content_type ;
        (* too long to print *)
        check bool (rkey ^ ": body") true (body = whole_record rkey) ;
        Lwt.return_unit )
      [ "short"
      ; "size-100000"
      ; "size-131072"
      ; "size-1000000"
      ; "size-5000000"
      ; "chunked-10"
      ; "chunked-100000"
      ; "chunked-1000000"
      ; "chunked-5000000"
      ; "depth-4999" ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun rkey ->
        let%lwt status, _, body = get_record db rkey in
        check int (rkey ^ ": status") 500 status ;
        check string (rkey ^ ": error") "RecordNotFound"
          Yojson.Safe.(from_string body |> Util.member "error" |> Util.to_string) ;
        Lwt.return_unit )
      [ "size-6000000"
      ; "depth-5001"
      ; "page-10"
      ; "page-1000000"
      ; "error-10"
      ; "error-1000000"
      ; "half" ]
  in
  (* it isn't known at the start that this is too large *)
  match%lwt get_record db "chunked-6000000" with
  | exception Cut_off body ->
      check bool "never whole" true
        ( String.length body < 5 * 1024 * 1024
        && body.[String.length body - 1] = 'x' ) ;
      Lwt.return_unit
  | _ ->
      fail "too large, but it isn't cut off"

let () =
  Dream.initialize_log ~enable:false () ;
  let endpoint = Lwt_main.run (serve ()) in
  cache_did did endpoint ;
  let test name f =
    test_case name `Quick (fun () ->
        Lwt_main.run (Lwt_unix.with_timeout 20. (f endpoint)) )
  in
  run "remote records"
    [ ( "limits"
      , [ test "another server" test_other_server
        ] )
    ]
