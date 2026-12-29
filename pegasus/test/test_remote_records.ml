(* records and lexicons from another server. unlike in most tests, that one can be on
   this machine *)

open Alcotest
open Pegasus

let did = "did:web:records.invalid"

let own_did = "did:plc:remoterecordstest"

let lexicon_collection = "com.atproto.lexicon.schema"

let nested levels = String.make levels '[' ^ String.make levels ']'

(* the name of a record says what it's like *)
let value rkey =
  match String.split_on_char '-' rkey with
  | ["size"; size] ->
      Printf.sprintf {|{"text":"%s"}|} (String.make (int_of_string size) 'x')
  | ["depth"; levels] ->
      nested (int_of_string levels)
  | _ ->
      {|{"text":"short"}|}

let routes =
  Dream.router
    [ Dream.get "/xrpc/com.atproto.repo.getRecord" (fun req ->
          let rkey = Option.get (Dream.query req "rkey") in
          Dream.json
            (Printf.sprintf
               {|{"uri":"at://%s/com.example.record/%s","value":%s}|} did rkey
               (value rkey) ) ) ]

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

let fetches ~pds ~did ~collection rkey =
  works (fun () -> Remote_record.fetch ~pds ~did ~collection ~rkey)

let has_lexicon ~did nsid =
  Lwt.map Result.is_ok (Lexicon_resolver.fetch_lexicon ~did ~nsid)

let check_all name f expected =
  Lwt_list.iter_s
    (fun (rkey, is_ok) ->
      let%lwt result = f rkey in
      check bool (name ^ ": " ^ rkey) is_ok result ;
      Lwt.return_unit )
    expected

let test_other_server pds () =
  let%lwt () =
    check_all "record"
      (fetches ~pds ~did ~collection:"com.example.record")
      [ ("short", true)
      ; ("size-1000000", true)
      ; ("size-6000000", false)
      ; ("depth-256", true)
      ; ("depth-4999", true)
      ; ("depth-5001", false)
      ; ("depth-2000000", false) ]
  in
  check_all "lexicon" (has_lexicon ~did)
    [ ("short", true)
    ; ("size-500000", true)
    ; ("size-600000", false)
    ; ("depth-2000000", false)
    ; ("short", true) ]

let test_own_account _ () =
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
  let signing_key, _ = Kleidos.K256.generate_keypair () in
  let%lwt () =
    Data_store.create_actor db ~did:own_did ~handle:"records-test.invalid"
      ~email:"test@example.invalid" ~password:"test-only"
      ~signing_key:(Kleidos.K256.privkey_to_multikey signing_key)
      ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  Util.mkfile_p (Util.Constants.user_db_filepath own_did) ~perm:0o644 ;
  let%lwt _ = User_store.connect ~create:true own_did in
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
         ["short"; "size-500000"; "size-600000"] )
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
    (fetches ~pds:Env.host_endpoint ~did:own_did ~collection:lexicon_collection)
    [("short", true); ("size-600000", true)]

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
        ; test "an account on this one" test_own_account ] ) ]
