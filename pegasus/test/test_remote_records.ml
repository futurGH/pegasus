(* records, lexicons and apps from another server. unlike in most tests, that one can
   be on this machine *)

open Alcotest
open Pegasus

let did = "did:web:records.invalid"

let own_did = "did:plc:remoterecordstest"

let lexicon_collection = "com.atproto.lexicon.schema"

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

(* a server that sends [responses] as they are, by the name of the record, and then waits
   for the other side to close the connection. counts those that are still open *)
let serve_raw responses =
  let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
  let%lwt () = Lwt_unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) in
  Lwt_unix.listen socket 10 ;
  let is_open = ref 0 in
  let handle client =
    incr is_open ;
    let buffer = Bytes.create 10_000 in
    (* all of the request, because it's so short *)
    let%lwt length = Lwt_unix.read client buffer 0 10_000 in
    let request = Bytes.sub_string buffer 0 length in
    let _, response =
      List.find
        (fun (rkey, _) ->
          Util.str_contains request ~affix:(Printf.sprintf "rkey=%s " rkey) )
        responses
    in
    let rec write from =
      if from < String.length response then
        let%lwt n =
          Lwt_unix.write_string client response from
            (String.length response - from)
        in
        write (from + n)
      else Lwt.return_unit
    in
    let%lwt () = try%lwt write 0 with Unix.Unix_error _ -> Lwt.return_unit in
    let%lwt _ =
      try%lwt Lwt_unix.read client buffer 0 1
      with Unix.Unix_error _ -> Lwt.return 0
    in
    decr is_open ; Lwt_unix.close client
  in
  let rec accept () =
    let%lwt client, _ = Lwt_unix.accept socket in
    Lwt.async (fun () -> handle client) ;
    accept ()
  in
  Lwt.async accept ;
  match Lwt_unix.getsockname socket with
  | ADDR_INET (_, port) ->
      Lwt.return (Printf.sprintf "http://127.0.0.1:%d" port, is_open)
  | _ ->
      fail "no port"

(* large responses are passed on without parsing them, but only if they're records *)
let test_not_records _ () =
  let text = String.make 500_000 'x' in
  let record =
    Printf.sprintf {|{"uri":"at://a","cid":null,"value":{"a":"%s"}}|}
  in
  let whole = record text in
  let answer ?(status = "200 OK") ?length body =
    Printf.sprintf
      "HTTP/1.1 %s\r\n\
       Content-Type: application/json\r\n\
       Content-Length: %d\r\n\
       \r\n\
       %s"
      status
      (Option.value length ~default:(String.length body))
      body
  in
  let chunked body =
    Printf.sprintf
      "HTTP/1.1 200 OK\r\n\
       Transfer-Encoding: chunked\r\n\
       \r\n\
       %x\r\n\
       %s\r\n\
       0\r\n\
       \r\n"
      (String.length body) body
  in
  let good = [("good", answer whole); ("good-chunked", chunked whole)] in
  (* these are noticed before anything is sent *)
  let bad =
    [ ("status", answer whole ~status:"400 Bad Request")
    ; ("too-large", answer whole ~length:6_000_000)
    ; ("html", answer ("<p>" ^ text))
    ; ("object-html", answer ("{<p>" ^ text))
    ; ("array", answer (Printf.sprintf {|["%s"]|} text))
    ; ("depth", answer (record "" ^ nested 100_000))
    ; ("nested", answer ({|{"uri":"a","value":|} ^ nested 100_000 ^ "}"))
    ; ("number", answer (Printf.sprintf {|{"uri":1,"value":"%s"}|} text)) ]
  in
  (* and these while they are *)
  let ends_badly =
    [ ("half", answer (String.sub whole 0 300_000))
    ; ("half-chunked", chunked (String.sub whole 0 300_000))
    ; ("half-at-once", answer (String.sub whole 0 140_000))
    ; ("no-uri", answer (Printf.sprintf {|{"value":"%s"}|} text))
    ; ("no-value", answer (Printf.sprintf {|{"uri":"%s"}|} text))
    ; ("after-text", answer (whole ^ "text"))
    ; ("after-zero", chunked (whole ^ "\000"))
    ; ("after-another", answer (whole ^ "{}"))
    ; ("line-break", answer (record (text ^ "\n"))) ]
  in
  let%lwt pds, is_open = serve_raw (good @ bad @ ends_badly) in
  cache_did did pds ;
  let%lwt db = open_db () in
  let all_closed rkey =
    let rec wait left =
      if !is_open = 0 then Lwt.return_unit
      else if left = 0 then failf "%s: the connection is still open" rkey
      else
        let%lwt () = Lwt_unix.sleep 0.01 in
        wait (left - 1)
    in
    wait 200
  in
  let is_json body =
    match Yojson.Safe.from_string body with _ -> true | exception _ -> false
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (rkey, _) ->
        let%lwt status, _, body = get_record db rkey in
        check int (rkey ^ ": status") 200 status ;
        check bool (rkey ^ ": body") true (body = whole) ;
        all_closed rkey )
      good
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (rkey, _) ->
        let%lwt status, _, body = get_record db rkey in
        check int (rkey ^ ": status") 500 status ;
        check bool (rkey ^ ": body") true (is_json body) ;
        all_closed rkey )
      bad
  in
  Lwt_list.iter_s
    (fun (rkey, _) ->
      match%lwt get_record db rkey with
      | exception Cut_off body ->
          check bool (rkey ^ " isn't whole") false (is_json body) ;
          (* with a length, a client can only tell if some of it is missing *)
          let _, response =
            List.find (fun (name, _) -> name = rkey) ends_badly
          in
          check bool (rkey ^ " is shorter") false
            (body <> "" && String.ends_with response ~suffix:body) ;
          all_closed rkey
      | _ ->
          failf "%s isn't cut off" rkey )
    ends_badly

let create_account db ~did ~name =
  let signing_key, _ = Kleidos.K256.generate_keypair () in
  let%lwt () =
    Data_store.create_actor db ~did ~handle:(name ^ ".invalid")
      ~email:(name ^ "@example.invalid")
      ~password:"test-only"
      ~signing_key:(Kleidos.K256.privkey_to_multikey signing_key)
      ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
  let%lwt _ = User_store.connect ~create:true did in
  Lwt.return_unit

let test_own_account _ () =
  let%lwt db = open_db () in
  let%lwt () = create_account db ~did:own_did ~name:"records-test" in
  cache_did own_did Env.host_endpoint ;
  let%lwt repo = Repository.load own_did in
  let%lwt _ = Repository.put_initial_commit repo in
  let%lwt _ =
    Repository.apply_writes repo
      (List.map
         (fun rkey : Repository.repo_write ->
           Create
             { type'= "com.atproto.repo.applyWrites#create"
             ; collection= lexicon_collection
             ; rkey= Some rkey
             ; value=
                 Yojson.Safe.from_string (value rkey)
                 |> Repository.Lex.repo_record_of_yojson |> Result.get_ok } )
         ["short"; "size-500000"; "size-600000"; "size-600001"] )
      None
  in
  let%lwt () =
    check_all "lexicon" (has_lexicon ~did:own_did)
      [ ("short", true)
      ; ("size-500000", true)
      ; ("size-600000", false)
      ; ("missing", false) ]
  in
  check_all "record"
    (fetches ~max_size:600_048 ~pds:Env.host_endpoint ~did:own_did
       ~collection:lexicon_collection )
    [("short", true); ("size-600000", true); ("size-600001", false)]

(* an app can ask for one of the accounts that someone is signed in with *)
let test_login_hint endpoint () =
  let first = "did:plc:loginhintfirst" and second = "did:plc:loginhintsecond" in
  let%lwt db = open_db () in
  let%lwt () = create_account db ~did:first ~name:"first" in
  let%lwt () = create_account db ~did:second ~name:"second" in
  let client_id = endpoint ^ client_path in
  (* the account on the page, and the website's one after it *)
  let authorize login_hint =
    let request_id = "req-" ^ Option.value login_hint ~default:"none" in
    let now = Util.Time.now_ms () in
    let%lwt () =
      Oauth.Queries.insert_par_request db
        { request_id
        ; client_id
        ; request_data=
            Yojson.Safe.to_string
              (Oauth.Types.par_request_to_yojson
                 { client_id
                 ; response_type= "code"
                 ; response_mode= None
                 ; redirect_uri= "https://app.invalid/"
                 ; scope= "atproto"
                 ; state= "state"
                 ; code_challenge= "challenge"
                 ; code_challenge_method= "S256"
                 ; login_hint
                 ; dpop_jkt= None
                 ; client_assertion_type= None
                 ; client_assertion= None } )
        ; dpop_jkt= None
        ; client_auth= None
        ; expires_at= now + Util.Time.hour
        ; created_at= now }
    in
    let target =
      Uri.with_query'
        (Uri.of_string "/oauth/authorize")
        [ ("client_id", client_id)
        ; ("request_uri", Oauth.Constants.request_uri_prefix ^ request_id) ]
      |> Uri.to_string
    in
    let current = ref None in
    let%lwt response =
      Dream.set_secret "test-only"
        (Dream.memory_sessions (fun req ->
             let%lwt () = Session.log_in_did req first in
             let%lwt () = Session.log_in_did req second in
             let%lwt response =
               Api.Oauth_.Authorize.get_handler ({req; db} : Xrpc.init)
             in
             let%lwt () =
               Lwt.map (( := ) current) (Session.Raw.get_current_did req)
             in
             Lwt.return response ) )
        (Dream.request ~target "")
    in
    let%lwt body = Dream.body response in
    check int "status" 200 (Dream.status_to_int (Dream.status response)) ;
    let is_for did =
      Util.str_contains body
        ~affix:(Printf.sprintf {|name="did" value="%s"|} did)
    in
    Lwt.return
      ( ( match (is_for first, is_for second) with
        | true, false ->
            "first"
        | false, true ->
            "second"
        | _ ->
            body )
      , !current = Some second )
  in
  Lwt_list.iter_s
    (fun (hint, expected) ->
      let%lwt result = authorize hint in
      check (pair string bool)
        (Option.value hint ~default:"no hint")
        (expected, true) result ;
      Lwt.return_unit )
    [ (None, "second")
    ; (Some first, "first")
    ; (Some second, "second")
    ; (Some "did:plc:someoneelse", "second") ]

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
        ; test "an account on this one" test_own_account ] )
    ; ("answers", [test "not records" test_not_records])
    ; ("apps", [test "login hint" test_login_hint]) ]
