open Alcotest
open Pegasus

let handle = "kem-test.invalid"

let did = "did:plc:kemkeytest"

let new_keys () =
  let signing_key, signing_pubkey = Kleidos.K256.generate_keypair () in
  let kem_key, kem_pubkey = Kleidos.P256.generate_keypair () in
  ( Kleidos.K256.privkey_to_multikey signing_key
  , Kleidos.K256.pubkey_to_did_key signing_pubkey
  , Kleidos.P256.privkey_to_multikey kem_key
  , Kleidos.P256.pubkey_to_did_key kem_pubkey )

let genesis () =
  let _, signing_did_key, _, kem_did_key = new_keys () in
  let did, op =
    Plc.create_did Env.rotation_key signing_did_key ~kem_did_key handle
  in
  (did, op, signing_did_key, kem_did_key)

let methods_of = function
  | Plc.Operation {verification_methods; _} ->
      verification_methods
  | Plc.Tombstone _ ->
      fail "expected an operation"

let string_pairs = list (pair string string)

let result_unit = result unit string

let test_genesis () =
  let did, op, signing_did_key, kem_did_key = genesis () in
  check string_pairs "publishes both keys"
    [("atproto", signing_did_key); ("atproto_kem", kem_did_key)]
    (methods_of op) ;
  check bool "KEM key is P-256" true
    (String.starts_with ~prefix:"did:key:zDna" kem_did_key) ;
  check string "did commits to the whole operation" did
    (Plc.did_of_operation op) ;
  (* the signature has to cover the KEM key *)
  match op with
  | Tombstone _ ->
      fail "expected an operation"
  | Operation o ->
      let msg =
        Plc.unsigned_operation_to_yojson
          (Operation
             { type'= o.type'
             ; rotation_keys= o.rotation_keys
             ; verification_methods= o.verification_methods
             ; also_known_as= o.also_known_as
             ; services= o.services
             ; prev= o.prev } )
        |> Dag_cbor.encode_yojson
      in
      let signature =
        Base64.decode_exn ~pad:false ~alphabet:Base64.uri_safe_alphabet
          o.signature
        |> Bytes.of_string
      in
      check bool "signature is valid" true
        (Util.sig_matches_some_did_key ~did_keys:o.rotation_keys ~signature ~msg)

let test_recommended_credentials () =
  let signing_key, signing_did_key, kem_key, kem_did_key = new_keys () in
  let methods kem_key =
    (Plc.get_recommended_credentials ~signing_key ~kem_key ~handle ())
      .verification_methods
  in
  check string_pairs "account with a KEM key"
    [("atproto", signing_did_key); ("atproto_kem", kem_did_key)]
    (methods (Some kem_key)) ;
  check string_pairs "account without a KEM key"
    [("atproto", signing_did_key)]
    (methods None)

let test_validate () =
  let _, signing_did_key, kem_key, kem_did_key = new_keys () in
  let _, _, _, other_did_key = new_keys () in
  let op verification_methods : Plc.signed_operation =
    Operation
      { type'= "plc_operation"
      ; rotation_keys= []
      ; verification_methods
      ; also_known_as= []
      ; services= []
      ; prev= Some "prev"
      ; signature= "" }
  in
  let signing = ("atproto", signing_did_key) in
  let with_kem key = [signing; ("atproto_kem", key)] in
  let validate ~kem_key ~published methods =
    Plc.validate_kem_key ~kem_key ~published_methods:published (op methods)
  in
  let incorrect = Error "incorrect KEM key" in
  let held = Some kem_key in
  check result_unit "publishing the held key" (Ok ())
    (validate ~kem_key:held ~published:[signing] (with_kem kem_did_key)) ;
  check result_unit "keeping the held key" (Ok ())
    (validate ~kem_key:held ~published:(with_kem kem_did_key)
       (with_kem kem_did_key) ) ;
  check result_unit "publishing a different key" incorrect
    (validate ~kem_key:held ~published:[signing] (with_kem other_did_key)) ;
  check result_unit "publishing a key when none is held"
    (Error
       "this server has no KEM key for the account, so the operation can't \
        include atproto_kem" )
    (validate ~kem_key:None ~published:[signing] (with_kem other_did_key)) ;
  check result_unit "dropping the published key"
    (Error "operation would remove the KEM key")
    (validate ~kem_key:held ~published:(with_kem kem_did_key) [signing]) ;
  check result_unit "leaving out a key that isn't published" (Ok ())
    (validate ~kem_key:held ~published:[signing] [signing]) ;
  check result_unit "dropping a previous host's key" (Ok ())
    (validate ~kem_key:held ~published:(with_kem other_did_key) [signing]) ;
  check result_unit "account that predates the key" (Ok ())
    (validate ~kem_key:None ~published:[signing] [signing])

let with_db f () =
  let path = Filename.temp_file "pegasus-kem-test" ".db" in
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     Lwt.finalize
       (fun () ->
         let%lwt () = Migrations.run_migrations Data_store db in
         f db )
       (fun () ->
         let%lwt () = Caqti_lwt_unix.Pool.drain db in
         List.iter
           (fun suffix ->
             try Sys.remove (path ^ suffix) with Sys_error _ -> () )
           [""; "-wal"; "-shm"] ;
         Lwt.return_unit ) )

let get_kem_key db did =
  match%lwt Data_store.get_actor_by_identifier did db with
  | Some actor ->
      Lwt.return actor.kem_key
  | None ->
      fail "actor not found"

let test_store db =
  let signing_key, _, kem_key, _ = new_keys () in
  let%lwt () =
    Data_store.create_actor db ~did ~handle ~email:"kem@example.invalid"
      ~password:"test-only" ~signing_key ~kem_key
  in
  let%lwt stored = get_kem_key db did in
  check (option string) "stored with the account" (Some kem_key) stored ;
  (* a row as it looks after migrating a database that predates the column *)
  let%lwt () =
    Util.Sqlite.use_pool db (fun conn ->
        Migrations.execute_raw conn
          {|INSERT INTO actors
              (did, handle, email, password_hash, signing_key, preferences, created_at)
            VALUES
              ('did:plc:old', 'old.invalid', 'old@example.invalid', '', '', '[]', 0)|} )
  in
  let%lwt stored = get_kem_key db "did:plc:old" in
  check (option string) "existing account has none" None stored ;
  let%lwt () = Data_store.add_kem_key db ~did:"did:plc:old" ~kem_key in
  let%lwt stored = get_kem_key db "did:plc:old" in
  check (option string) "given one" (Some kem_key) stored ;
  let _, _, other_kem_key, _ = new_keys () in
  let%lwt () =
    Data_store.add_kem_key db ~did:"did:plc:old" ~kem_key:other_kem_key
  in
  let%lwt stored = get_kem_key db "did:plc:old" in
  check (option string) "never replaced" (Some kem_key) stored ;
  Lwt.return_unit

let test_duplicate_keys () =
  let parse methods services =
    Printf.sprintf
      {|{"type": "plc_operation", "rotationKeys": [], "alsoKnownAs": [],
         "verificationMethods": {%s}, "services": {%s}, "prev": null,
         "sig": ""}|}
      methods services
    |> Yojson.Safe.from_string |> Plc.signed_operation_of_yojson |> Result.is_ok
  in
  let service = {|"a": {"type": "x", "endpoint": "https://x.invalid"}|} in
  check bool "unique" true (parse {|"a": "1", "b": "2"|} service) ;
  check bool "methods" false (parse {|"a": "1", "a": "2"|} service) ;
  check bool "services" false (parse {|"a": "1"|} (service ^ "," ^ service))

(* stands in for the plc directory; never talks to the real one *)
let with_fake_plc f () =
  let received = ref [] in
  let callback _conn req body =
    let path = Cohttp.Request.uri req |> Uri.path in
    match Cohttp.Request.meth req with
    | `POST ->
        let%lwt body = Cohttp_lwt.Body.to_string body in
        received := (path, Yojson.Safe.from_string body) :: !received ;
        Cohttp_lwt_unix.Server.respond_string ~status:`OK ~body:"" ()
    | _ -> (
      match String.split_on_char '/' path with
      | [""; did; "data"] when List.mem_assoc ("/" ^ did) !received ->
          let op = List.assoc ("/" ^ did) !received in
          Cohttp_lwt_unix.Server.respond_string ~status:`OK
            ~body:(Yojson.Safe.to_string op) ()
      | _ ->
          Cohttp_lwt_unix.Server.respond_string ~status:`Not_found
            ~body:"not registered" () )
  in
  Lwt_main.run
    (let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
     let%lwt () =
       Lwt_unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0))
     in
     Lwt_unix.listen socket 5 ;
     let port =
       match Lwt_unix.getsockname socket with
       | ADDR_INET (_, port) ->
           port
       | ADDR_UNIX _ ->
           fail "expected an inet socket"
     in
     let stop, stopper = Lwt.wait () in
     let server =
       Cohttp_lwt_unix.Server.create ~stop
         ~mode:(`TCP (`Socket socket))
         (Cohttp_lwt_unix.Server.make ~callback ())
     in
     Lwt.finalize
       (fun () ->
         f ~endpoint:(Printf.sprintf "http://127.0.0.1:%d" port) received )
       (fun () -> Lwt.wakeup stopper () ; server) )

let test_submit_genesis ~endpoint received =
  let _, signing_did_key, _, kem_did_key = new_keys () in
  let expected = [("atproto", signing_did_key); ("atproto_kem", kem_did_key)] in
  match%lwt
    Plc.submit_genesis ~endpoint Env.rotation_key signing_did_key ~kem_did_key
      handle
  with
  | Error e ->
      fail e
  | Ok did -> (
      let sent = List.assoc ("/" ^ did) !received in
      check string_pairs "submitted operation has both keys" expected
        Yojson.Safe.Util.(
          sent
          |> member "verificationMethods"
          |> to_assoc
          |> List.map (fun (k, v) -> (k, to_string v))
          |> List.sort compare ) ;
      match%lwt Plc.get_data ~endpoint did with
      | Error e ->
          fail e
      | Ok data ->
          check string_pairs "reads back the published keys" expected
            (List.sort compare data.verification_methods) ;
          let%lwt missing = Plc.get_data ~endpoint "did:plc:missing" in
          check bool "an unknown did is an error" true (Result.is_error missing) ;
          Lwt.return_unit )

let () =
  Mirage_crypto_rng_unix.use_default () ;
  run "kem key"
    [ ( "plc"
      , [ ("genesis publishes both keys", `Quick, test_genesis)
        ; ("submit genesis", `Quick, with_fake_plc test_submit_genesis)
        ; ("recommended credentials", `Quick, test_recommended_credentials)
        ; ("validate operation", `Quick, test_validate)
        ; ("duplicate keys", `Quick, test_duplicate_keys) ] )
    ; ("storage", [("kem_key column", `Quick, with_db test_store)]) ]
