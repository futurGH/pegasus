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

let () =
  Mirage_crypto_rng_unix.use_default () ;
  run "reserved keys"
    [ ( "reserving"
      , [ ("with a did", `Quick, with_db test_reserve)
        ; ( "simultaneous requests"
          , `Quick
          , with_db_file test_simultaneous_requests ) ] )
    ; ( "creating the account"
      , [ ("uses the keys", `Quick, with_db test_create_account)
        ; ("on the migration page", `Quick, with_db test_migration_page)
        ] )
    ]
