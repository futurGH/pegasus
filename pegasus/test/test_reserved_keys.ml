open Alcotest
open Pegasus

let did = "did:plc:reservedkeystest"

let did_key_of (key : Kleidos.key) =
  key |> Kleidos.derive_pubkey |> Kleidos.pubkey_to_did_key

(* the key of the host that a did moves here from *)
let old_host_key =
  let privkey, _ = Kleidos.K256.generate_keypair () in
  (privkey, (module Kleidos.K256 : Kleidos.CURVE))

(* a did document in the resolver's cache, so nothing is fetched *)
let cache_did did =
  let did_key = did_key_of old_host_key in
  `Assoc
    [ ("id", `String did)
    ; ( "verificationMethod"
      , `List
          [ `Assoc
              [ ("id", `String (did ^ "#atproto"))
              ; ("type", `String "Multikey")
              ; ("controller", `String did)
              ; ( "publicKeyMultibase"
                , `String (String.sub did_key 8 (String.length did_key - 8)) )
              ] ] ) ]
  |> Id_resolver.Did.Document.of_yojson |> Result.get_ok
  |> Ttl_cache.String_cache.set Id_resolver.Did.cache did

let connect path =
  Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))

let with_db_file f () =
  let path = Filename.temp_file "pegasus-reserved-keys-test" ".db" in
  Lwt_main.run
    (Lwt.finalize
       (fun () -> f path)
       (fun () ->
         List.iter
           (fun suffix ->
             try Sys.remove (path ^ suffix) with Sys_error _ -> () )
           [""; "-wal"; "-shm"] ;
         Lwt.return_unit ) )

(* repositories always use the main database, so this takes its place *)
let with_db f =
  with_db_file (fun path ->
      let%lwt db = connect path in
      Data_store.pool := Some db ;
      Lwt.finalize
        (fun () ->
          let%lwt () = Migrations.run_migrations Data_store db in
          f db )
        (fun () ->
          Data_store.pool := None ;
          Util.Sqlite.close db ) )

let query db request params =
  Util.Sqlite.use_pool db (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.collect_list request params )

let exec db sql =
  Util.Sqlite.use_pool db (fun conn -> Migrations.execute_raw conn sql)

(* did, purpose, public key and private key *)
let reserved_keys db =
  query db
    Caqti_request.Infix.(
      Caqti_type.(unit ->* t4 (option string) string string string)
        ~oneshot:true
        "SELECT did, purpose, key_did, private_key FROM reserved_keys ORDER BY \
         rowid" )
    ()

(* requests come from a new address by default, since there's a rate limit *)
let next_ip = ref 0

let post db ?ip ?(content_type = Some "application/json") ?token ~body nsid
    handler =
  let ip =
    match ip with
    | Some ip ->
        ip
    | None ->
        incr next_ip ;
        Printf.sprintf "10.0.%d.%d" (!next_ip / 256) (!next_ip mod 256)
  in
  let headers =
    List.filter_map
      (fun (name, value) -> Option.map (fun value -> (name, value)) value)
      [ ("X-Forwarded-For", Some ip)
      ; ("Content-Type", content_type)
      ; ("Authorization", Option.map (( ^ ) "Bearer ") token) ]
  in
  let req =
    Dream.request ~method_:`POST ~target:("/xrpc/" ^ nsid) ~headers body
  in
  let%lwt response = handler ({req; db} : Xrpc.init) in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), body)

let endpoints =
  [ ( "com.atproto.server.reserveSigningKey"
    , "signingKey"
    , Api.Server.ReserveSigningKey.handler )
  ; ( "com.atproto.server.reserveKemKey"
    , "kemKey"
    , Api.Server.ReserveKemKey.handler ) ]

let reserve db ?ip ?content_type (nsid, _, handler) body =
  post db ?ip ?content_type ~body nsid handler

let did_body did = Yojson.Safe.to_string (`Assoc [("did", `String did)])

let key_in body field =
  Yojson.Safe.(from_string body |> Util.member field |> Util.to_string)

let reserve_ok db ((_, field, _) as endpoint) did =
  let%lwt status, body = reserve db endpoint (did_body did) in
  check int body 200 status ;
  Lwt.return (key_in body field)

let reserve_both db did =
  match%lwt
    Lwt_list.map_s (fun endpoint -> reserve_ok db endpoint did) endpoints
  with
  | [signing_key; kem_key] ->
      Lwt.return (signing_key, kem_key)
  | _ ->
      assert false

let keys = pair string string

(* the public halves of an account's keys *)
let account_keys db did =
  match%lwt Data_store.get_actor_by_identifier did db with
  | Some {signing_key; kem_key= Some kem_key; _} ->
      Lwt.return
        Plc.(did_key_of_multikey signing_key, did_key_of_multikey kem_key)
  | _ ->
      fail "expected an account with both keys"

let create_account db ?(did = did) ?(name = "moving") ?(email = name) () =
  cache_did did ;
  let nsid = "com.atproto.server.createAccount" in
  let%lwt invite_code =
    Api.Server.CreateInviteCode.create_invite_code ~db ~did:"admin" ~use_count:1
  in
  let%lwt status, body =
    post db nsid Api.Server.CreateAccount.handler
      ~token:
        (Jwt.generate_service_jwt ~did ~aud:Env.did ~lxm:nsid
           ~signing_key:old_host_key )
      ~body:
        (Yojson.Safe.to_string
           (`Assoc
              [ ("handle", `String (name ^ ".invalid"))
              ; ("email", `String (email ^ "@example.invalid"))
              ; ("password", `String "test-only")
              ; ("inviteCode", `String invite_code)
              ; ("did", `String did) ] ) )
  in
  check int body 200 status ; Lwt.return_unit

(* the endpoints *)

let test_reserve db =
  let%lwt signing_key, kem_key = reserve_both db did in
  check bool "signing key is K-256" true
    (String.starts_with ~prefix:"did:key:zQ3s" signing_key) ;
  check bool "KEM key is P-256" true
    (String.starts_with ~prefix:"did:key:zDna" kem_key) ;
  let%lwt again = reserve_both db did in
  check keys "the same keys again" (signing_key, kem_key) again ;
  let%lwt others = reserve_both db "did:web:other.invalid" in
  check bool "another did has its own" true
    (fst others <> signing_key && snd others <> kem_key) ;
  let%lwt rows = reserved_keys db in
  check
    (list (triple (option string) string string))
    "stored once each"
    [ (Some did, "signing", signing_key)
    ; (Some did, "kem", kem_key)
    ; (Some "did:web:other.invalid", "signing", fst others)
    ; (Some "did:web:other.invalid", "kem", snd others) ]
    (List.map (fun (did, purpose, key, _) -> (did, purpose, key)) rows) ;
  List.iter
    (fun (_, _, public, private_key) ->
      check string "stored with its private half" public
        (Plc.did_key_of_multikey private_key) )
    rows ;
  Lwt.return_unit

let test_bad_input db =
  let%lwt () =
    Lwt_list.iter_s
      (fun ((nsid, _, _) as endpoint) ->
        let%lwt () =
          Lwt_list.iter_s
            (fun bad_did ->
              let%lwt status, body = reserve db endpoint (did_body bad_did) in
              check (pair int string)
                (nsid ^ ": " ^ String.escaped bad_did)
                (400, {|{"error":"InvalidRequest","message":"invalid did"}|})
                (status, body) ;
              Lwt.return_unit )
            [ ""
            ; " "
            ; "did"
            ; "did:"
            ; "did:plc"
            ; "did:plc:"
            ; "did:PLC:abc"
            ; "plc:abc"
            ; "alice.example.invalid"
            ; "at://did:plc:abc"
            ; " did:plc:abc"
            ; "did:plc:abc "
            ; "did:plc:abc\n"
            ; "did:plc:abc\000"
            ; "did:plc:abc/../x"
            ; "did:plc:abc#atproto"
            ; "did:plc:' OR 1=1 --"
            ; "did:plc:\xc3\xa9"
            ; "did:plc:\xff"
            ; "did:plc:" ^ String.make 237 'a' ]
        in
        let%lwt () =
          Lwt_list.iter_s
            (fun (content_type, body) ->
              let%lwt result = reserve db ~content_type endpoint body in
              check (pair int string)
                (nsid ^ ": no did in " ^ body)
                (400, {|{"error":"InvalidRequest","message":"did is required"}|})
                result ;
              Lwt.return_unit )
            [ (Some "application/json", "{}")
            ; (Some "application/json", {|{"did":null}|})
            ; (Some "application/json", {|{"DID":"did:plc:abc"}|})
            ; (Some "application/x-www-form-urlencoded", did_body did)
            ; (Some "text/plain", did_body did)
            ; (None, did_body did)
            ; (None, "") ]
        in
        Lwt_list.iter_s
          (fun body ->
            let%lwt status, response = reserve db endpoint body in
            check int (nsid ^ ": " ^ body ^ " gives " ^ response) 400 status ;
            Lwt.return_unit )
          [ ""
          ; "{"
          ; "[]"
          ; "null"
          ; {|"did:plc:abc"|}
          ; {|{"did":1}|}
          ; {|{"did":true}|}
          ; {|{"did":["did:plc:abc"]}|}
          ; {|{"did":{"a":1}}|} ] )
      endpoints
  in
  let%lwt rows = reserved_keys db in
  check int "nothing was reserved" 0 (List.length rows) ;
  let longest = "did:plc:" ^ String.make 236 'a' in
  let%lwt first = reserve_both db longest in
  let%lwt again = reserve_both db longest in
  check keys "the longest did" first again ;
  Lwt.return_unit

let test_rate_limit db =
  Lwt_list.iter_s
    (fun ((nsid, _, _) as endpoint) ->
      let reserve ip = reserve db ~ip endpoint (did_body did) in
      let%lwt statuses =
        Lwt_list.map_s
          (fun _ -> Lwt.map fst (reserve "192.0.2.1"))
          (List.init 101 Fun.id)
      in
      check (list int) nsid (List.init 100 (fun _ -> 200) @ [429]) statuses ;
      let%lwt status, _ = reserve "192.0.2.2" in
      check int "someone else" 200 status ;
      Lwt.return_unit )
    endpoints

(* creating the account *)

let test_create_account db =
  let other = "did:web:other.invalid" in
  let%lwt reserved = reserve_both db did in
  let%lwt others = reserve_both db other in
  let%lwt () = create_account db () in
  let%lwt used = account_keys db did in
  check keys "has the reserved keys" reserved used ;
  let%lwt actor =
    Data_store.get_actor_by_identifier did db |> Lwt.map Option.get
  in
  check
    (list (pair string string))
    "and says to publish them"
    [("atproto", fst reserved); ("atproto_kem", snd reserved)]
    (Plc.get_recommended_credentials ~signing_key:actor.signing_key
       ~kem_key:actor.kem_key ~handle:actor.handle () )
      .verification_methods ;
  let%lwt () = Data_store.activate_actor did db in
  let%lwt rows = reserved_keys db in
  check
    (list (option string))
    "only the other did's are left" [Some other; Some other]
    (List.map (fun (did, _, _, _) -> did) rows) ;
  (* someone whose request timed out would try again *)
  let%lwt again = reserve_both db did in
  check keys "reserving afterwards gives the account's keys" reserved again ;
  let%lwt () = create_account db ~did:other ~name:"other" () in
  let%lwt () = Data_store.activate_actor other db in
  let%lwt used = account_keys db other in
  check keys "the other did's are still good" others used ;
  let%lwt rows = reserved_keys db in
  check int "none left" 0 (List.length rows) ;
  Lwt.return_unit

let test_create_account_without_keys db =
  let%lwt () = create_account db () in
  let%lwt first = account_keys db did in
  (* only one of them was reserved *)
  Lwt_list.iteri_s
    (fun i ((_, field, _) as endpoint) ->
      let did = Printf.sprintf "did:web:one%d.invalid" i in
      let%lwt reserved = reserve_ok db endpoint did in
      let%lwt () = create_account db ~did ~name:(Printf.sprintf "one%d" i) () in
      let%lwt signing_key, kem_key = account_keys db did in
      check string field reserved
        (if field = "kemKey" then kem_key else signing_key) ;
      check bool "keys aren't shared" true
        (signing_key <> fst first && kem_key <> snd first) ;
      Lwt.return_unit )
    endpoints

let test_migration_page db =
  let%lwt reserved = reserve_both db did in
  cache_did did ;
  let%lwt invite_code =
    Api.Server.CreateInviteCode.create_invite_code ~db ~did:"admin" ~use_count:1
  in
  let%lwt () =
    match%lwt
      Api.Account_.Migrate.create_account ~email:"moving@example.invalid"
        ~handle:"moving.invalid" ~password:"test-only" ~did
        ~invite_code:(String.uppercase_ascii invite_code)
        ~service_auth_token:
          (Jwt.generate_service_jwt ~did ~aud:Env.did
             ~lxm:"com.atproto.server.createAccount" ~signing_key:old_host_key )
        db
    with
    | Ok signing_key ->
        check string "returns the signing key" (fst reserved) signing_key ;
        Lwt.return_unit
    | Error e ->
        fail e
  in
  let%lwt invite = Data_store.get_invite ~code:invite_code db in
  check int "uses the invite" 0 (Option.get invite).remaining ;
  let%lwt used = account_keys db did in
  check keys "has the reserved keys" reserved used ;
  let%lwt rows = reserved_keys db in
  check int "still reserved" 2 (List.length rows) ;
  let%lwt () = Data_store.activate_actor did db in
  let%lwt rows = reserved_keys db in
  check int "none left once it's active" 0 (List.length rows) ;
  Lwt.return_unit

let create_actor db ~did ~name =
  Data_store.create_migrating_actor ~did ~handle:(name ^ ".invalid")
    ~email:(name ^ "@example.invalid")
    ~password:"test-only" db

let test_failed_creation db =
  let%lwt _ = create_actor db ~did:"did:web:taken.invalid" ~name:"taken" in
  let%lwt reserved = reserve_both db did in
  let%lwt () =
    match%lwt create_actor db ~did ~name:"taken" with
    | _ ->
        fail "expected the handle to be taken"
    | exception Caqti_error.Exn _ ->
        Lwt.return_unit
  in
  let%lwt actor = Data_store.get_actor_by_identifier did db in
  check bool "no account" true (actor = None) ;
  let%lwt again = reserve_both db did in
  check keys "keys are still reserved" reserved again ;
  let%lwt _ = create_actor db ~did ~name:"moving" in
  let%lwt used = account_keys db did in
  check keys "and used by the next attempt" reserved used ;
  Lwt.return_unit

(* accounts that are already here *)

let test_existing_account db =
  let signing_key, signing_did_key = Data_store.generate_key Signing in
  let kem_key, kem_did_key = Data_store.generate_key Kem in
  let%lwt () =
    Data_store.create_actor db ~did ~handle:"old.invalid"
      ~email:"old@example.invalid" ~password:"test-only" ~signing_key ~kem_key
  in
  let%lwt reserved = reserve_both db did in
  check keys "gives the keys it has" (signing_did_key, kem_did_key) reserved ;
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt reserved = reserve_both db did in
  check keys "also if it's deactivated" (signing_did_key, kem_did_key) reserved ;
  let%lwt () = exec db "UPDATE actors SET kem_key = NULL" in
  let%lwt () =
    Lwt_list.iter_s
      (fun ((nsid, _, _) as endpoint) ->
        let%lwt status, body = reserve db endpoint (did_body did) in
        check int body
          (if nsid = "com.atproto.server.reserveKemKey" then 400 else 200)
          status ;
        Lwt.return_unit )
      endpoints
  in
  let%lwt actor =
    Data_store.get_actor_by_identifier did db |> Lwt.map Option.get
  in
  check (option string) "wasn't given one" None actor.kem_key ;
  let%lwt rows = reserved_keys db in
  check int "nothing was reserved" 0 (List.length rows) ;
  Lwt.return_unit

let test_deleted_account db =
  let%lwt first = reserve_both db did in
  let%lwt _ = create_actor db ~did ~name:"moving" in
  let%lwt () = Data_store.delete_actor did db in
  let%lwt second = reserve_both db did in
  check keys "the same keys if it was never active" first second ;
  let%lwt _ = create_actor db ~did ~name:"moving" in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt () = Data_store.delete_actor did db in
  let%lwt second = reserve_both db did in
  check bool "new keys if it comes back" true
    (fst first <> fst second && snd first <> snd second) ;
  let%lwt () = Data_store.delete_reserved_keys_by_did ~did db in
  let%lwt rows = reserved_keys db in
  check int "both are deleted with the account" 0 (List.length rows) ;
  Lwt.return_unit

(* a pool has one connection, so it takes several to get in each other's way *)
let with_connections path f =
  let%lwt db = connect path in
  let%lwt () = Migrations.run_migrations Data_store db in
  let%lwt others = Lwt_list.map_s (fun _ -> connect path) [(); (); ()] in
  Lwt.finalize
    (fun () -> f (db :: others))
    (fun () -> Lwt_list.iter_s Util.Sqlite.close (db :: others))

let test_simultaneous_requests path =
  with_connections path (fun dbs ->
      let%lwt reserved =
        Lwt_list.map_p
          (fun i -> reserve_both (List.nth dbs (i mod List.length dbs)) did)
          (List.init 40 Fun.id)
      in
      check (list keys) "all get the same keys"
        [List.hd reserved]
        (List.sort_uniq compare reserved) ;
      let%lwt rows = reserved_keys (List.hd dbs) in
      check int "one of each" 2 (List.length rows) ;
      Lwt.return_unit )

(* whatever a request was given, the account has to have *)
let test_reserving_during_creation path =
  with_connections path (fun dbs ->
      Lwt_list.iter_s
        (fun i ->
          let did = Printf.sprintf "did:web:racing%d.invalid" i in
          let reserved = ref [] in
          let reserve db =
            let%lwt keys = reserve_both db did in
            reserved := keys :: !reserved ;
            Lwt.return_unit
          in
          let%lwt () =
            Lwt_list.iteri_p
              (fun j db ->
                if j = i mod List.length dbs then
                  let%lwt _ =
                    create_actor db ~did ~name:(Printf.sprintf "racing%d" i)
                  in
                  let%lwt () = Data_store.activate_actor did db in
                  reserve db
                else
                  let%lwt () = reserve db in
                  reserve db )
              dbs
          in
          let%lwt used = account_keys (List.hd dbs) did in
          check (list keys) did [used] (List.sort_uniq compare !reserved) ;
          let%lwt rows = reserved_keys (List.hd dbs) in
          check int "none left" 0 (List.length rows) ;
          Lwt.return_unit )
        (List.init 12 Fun.id) )

(* upgrading *)

let test_upgrade path =
  let%lwt db = connect path in
  Lwt.finalize
    (fun () ->
      let%lwt () = Migrations.run_migrations Data_store db in
      (* back to how it was before *)
      let%lwt () =
        exec db
          {|DROP TABLE reserved_keys;
            CREATE TABLE reserved_keys (
              key_did TEXT PRIMARY KEY,
              did TEXT,
              private_key TEXT NOT NULL,
              created_at INTEGER NOT NULL
            );
            CREATE INDEX reserved_keys_did_idx ON reserved_keys(did);
            DELETE FROM schema_migrations WHERE id = 13;|}
      in
      let generated = List.init 8 (fun _ -> Data_store.generate_key Signing) in
      let public i = snd (List.nth generated i) in
      let%lwt () =
        Lwt_list.iteri_s
          (fun i did ->
            let private_key, key_did = List.nth generated i in
            exec db
              (Printf.sprintf
                 "INSERT INTO reserved_keys VALUES ('%s', %s, '%s', %d)" key_did
                 did private_key i ) )
          [ "'did:plc:one'"
          ; "'did:plc:two'"
          ; "NULL"
          ; "'did:plc:two'"
          ; "''"
          ; "NULL"
          ; "'did:plc:two'"
          ; "''" ]
      in
      let%lwt () = Migrations.run_migrations Data_store db in
      let%lwt rows = reserved_keys db in
      check
        (list (triple (option string) string string))
        "no key is lost"
        (List.mapi
           (fun i did -> (did, "signing", public i))
           [ Some "did:plc:one"
           ; Some "did:plc:two"
           ; None
           ; None
           ; None
           ; None
           ; None
           ; None ] )
        (List.map (fun (did, purpose, key, _) -> (did, purpose, key)) rows) ;
      let%lwt signing, _ = reserve_both db "did:plc:two" in
      check string "the first one counts" (public 1) signing ;
      Lwt.return_unit )
    (fun () -> Util.Sqlite.close db)

let () =
  Mirage_crypto_rng_unix.use_default () ;
  run "reserved keys"
    [ ( "reserving"
      , [ ("with a did", `Quick, with_db test_reserve)
        ; ("bad input", `Quick, with_db test_bad_input)
        ; ("rate limit", `Quick, with_db test_rate_limit)
        ; ( "simultaneous requests"
          , `Quick
          , with_db_file test_simultaneous_requests ) ] )
    ; ( "creating the account"
      , [ ("uses the keys", `Quick, with_db test_create_account)
        ; ( "without reserved keys"
          , `Quick
          , with_db test_create_account_without_keys )
        ; ("on the migration page", `Quick, with_db test_migration_page)
        ; ("fails", `Quick, with_db test_failed_creation)
        ; ( "while reserving"
          , `Quick
          , with_db_file test_reserving_during_creation ) ] )
    ; ( "existing accounts"
      , [ ("have keys already", `Quick, with_db test_existing_account)
        ; ("can be deleted", `Quick, with_db test_deleted_account) ] )
    ; ("upgrade", [("keeps the keys", `Quick, with_db_file test_upgrade)]) ]
