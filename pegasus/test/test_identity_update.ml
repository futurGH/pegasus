open Alcotest
open Pegasus

let did = "did:plc:identityupdatetest"

let handle = "identity-test.invalid"

let new_key () =
  Kleidos.K256.generate_keypair () |> snd |> Kleidos.K256.pubkey_to_did_key

let multikey did_key = String.sub did_key 8 (String.length did_key - 8)

let pds_key =
  Env.rotation_key |> Kleidos.derive_pubkey |> Kleidos.pubkey_to_did_key

(* moving to another host replaces this PDS's rotation key with that of the new
   one, but it's this PDS that has to sign that *)
let test_sign_without_own_key () =
  let new_host_key = new_key () in
  let unsigned : Plc.unsigned_operation =
    Operation
      { type'= "plc_operation"
      ; rotation_keys= [new_host_key]
      ; verification_methods= [("atproto", new_key ())]
      ; also_known_as= ["at://" ^ handle]
      ; services= []
      ; prev= Some "prev" }
  in
  match Plc.sign_operation Env.rotation_key unsigned with
  | Tombstone _ ->
      fail "expected an operation"
  | Operation {signature; rotation_keys; _} ->
      let msg =
        Plc.unsigned_operation_to_yojson unsigned |> Dag_cbor.encode_yojson
      in
      let signature =
        Base64.decode_exn ~pad:false ~alphabet:Base64.uri_safe_alphabet
          signature
        |> Bytes.of_string
      in
      check (list string) "keys are as asked" [new_host_key] rotation_keys ;
      check bool "signed by this PDS" true
        (Util.sig_matches_some_did_key ~did_keys:[pds_key] ~signature ~msg)

let test_can_sign_next () =
  let can_sign rotation_keys = Plc.can_sign_next ~rotation_keys in
  check bool "only key" true (can_sign [pds_key]) ;
  check bool "any position" true (can_sign [new_key (); pds_key]) ;
  check bool "other keys" false (can_sign [new_key ()]) ;
  check bool "no keys" false (can_sign [])

(* stands in for the plc directory; never talks to the real one *)
let with_directory callback f () =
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
       (fun () -> f ~endpoint:(Printf.sprintf "http://127.0.0.1:%d" port))
       (fun () -> Lwt.wakeup stopper () ; server) )

let with_audit_log ?(status = `OK) body =
  with_directory (fun _conn req _body ->
      let path = Cohttp.Request.uri req |> Uri.path in
      if path = "/" ^ did ^ "/log/audit" then
        Cohttp_lwt_unix.Server.respond_string ~status ~body ()
      else Cohttp_lwt_unix.Server.respond_string ~status:`Not_found ~body:"" () )

let entry ?(nullified = false) cid operation =
  `Assoc
    [ ("did", `String did)
    ; ("operation", operation)
    ; ("cid", `String cid)
    ; ("nullified", `Bool nullified)
    ; ("createdAt", `String "2026-12-28T00:00:00.000Z") ]

(* how accounts from before 2023 start *)
let create_operation key =
  `Assoc
    [ ("type", `String "create")
    ; ("signingKey", `String key)
    ; ("recoveryKey", `String (new_key ()))
    ; ("handle", `String handle)
    ; ("service", `String "https://old.invalid")
    ; ("prev", `Null)
    ; ("sig", `String "") ]

let operation ?(also_known_as = ["at://" ^ handle]) key =
  Plc.signed_operation_to_yojson
    (Operation
       { type'= "plc_operation"
       ; rotation_keys= [pds_key]
       ; verification_methods= [("atproto", key)]
       ; also_known_as
       ; services= []
       ; prev= Some "prev"
       ; signature= "" } )

let test_old_accounts () =
  let k1, k2, k3, undone = (new_key (), new_key (), new_key (), new_key ()) in
  let log =
    Yojson.Safe.to_string
      (`List
         [ entry "one" (create_operation k1)
         ; entry "two" (operation k2)
         ; entry "three" (operation k3)
         ; entry ~nullified:true "four" (operation undone) ] )
  in
  with_audit_log log
    (fun ~endpoint ->
      let%lwt latest = Plc.get_latest_operation ~endpoint did in
      ( match latest with
      | Error e ->
          fail e
      | Ok {cid; operation; _} ->
          check string "skips what was undone" "three" cid ;
          check
            (list (pair string string))
            "its keys"
            [("atproto", k3)]
            operation.verification_methods ) ;
      let%lwt keys = Plc.get_signing_keys ~endpoint did in
      check
        (result (list string) string)
        "every key the account had"
        (Ok (List.map multikey [k1; k2; k3] |> List.sort String.compare))
        keys ;
      let%lwt keys = Plc.get_signing_keys ~endpoint ~with_undone:true did in
      check
        (result (list string) string)
        "and the one that was undone"
        (Ok (List.map multikey [k1; k2; k3; undone] |> List.sort String.compare))
        keys ;
      Lwt.return_unit )
    ()

(* an account that's here may only be on its way, or have been here before *)
let test_has_lived_here () =
  let key, moved_away, undone, on_its_way =
    let generate () = Kleidos.K256.generate_keypair () |> fst in
    (generate (), generate (), generate (), generate ())
  in
  let did_key key =
    Plc.did_key_of_multikey (Kleidos.K256.privkey_to_multikey key)
  in
  let actor signing_key : Data_store.Types.actor =
    { id= 1
    ; did
    ; handle
    ; email= ""
    ; email_confirmed_at= None
    ; password_hash= ""
    ; signing_key= Kleidos.K256.privkey_to_multikey signing_key
    ; preferences= `List []
    ; created_at= 0
    ; deactivated_at= Some 0
    ; pending_email= None
    ; email_2fa_enabled= 0
    ; totp_secret= None
    ; totp_verified_at= None
    ; kem_key= None }
  in
  let ask ~endpoint key =
    (* it's looked up, because the database doesn't know this one *)
    let%lwt db = Data_store.connect ~create:true () in
    Api.Account_.Migrate.Ops.has_lived_here ~endpoint (actor key) db
  in
  with_audit_log
    (Yojson.Safe.to_string
       (`List
          [ entry "one" (create_operation (did_key key))
          ; entry "two" (operation (did_key moved_away))
          ; entry ~nullified:true "three" (operation (did_key undone)) ] ) )
    (fun ~endpoint ->
      Lwt_list.iter_s
        (fun (name, key, expected) ->
          let%lwt found = ask ~endpoint key in
          check (result bool string) name (Ok expected) found ;
          Lwt.return_unit )
        [ ("its first key", key, true)
        ; ("a later one", moved_away, true)
        ; ("one that was undone", undone, true)
        ; ("one that was never published", on_its_way, false) ] )
    () ;
  with_audit_log ~status:`Service_unavailable ""
    (fun ~endpoint ->
      let%lwt found = ask ~endpoint key in
      check (result bool string) "nobody knows"
        (Error
           "We couldn't look up the history of your account's identity. Please \
            try again in a moment." )
        found ;
      Lwt.return_unit )
    ()

let fails ?message ~endpoint () =
  let%lwt latest = Plc.get_latest_operation ~endpoint did in
  ( match (latest, message) with
  | Ok _, _ ->
      fail "expected an error"
  | Error e, Some message ->
      check string "says why" message e
  | Error _, None ->
      () ) ;
  Lwt.return_unit

let refuses ?status ?message body =
  with_audit_log ?status body (fun ~endpoint -> fails ?message ~endpoint ())

let test_unusual_answers () =
  refuses "[]" () ;
  refuses ~status:`Not_found "{}" () ;
  let not_a_log = "the PLC directory's answer isn't an audit log" in
  List.iter
    (fun body -> refuses ~message:not_a_log body ())
    [""; "<html>"; "null"; "{}"; "[1, 2]"] ;
  refuses {|[{"nullified": false, "cid": "x"}]|} () ;
  let unknown_format =
    "the latest operation isn't in a format this PDS knows"
  in
  let with_services services =
    match operation (new_key ()) with
    | `Assoc fields ->
        `Assoc (("services", services) :: List.remove_assoc "services" fields)
    | _ ->
        fail "expected an object"
  in
  List.iter
    (fun services ->
      refuses ~message:unknown_format
        (Yojson.Safe.to_string (`List [entry "one" (with_services services)]))
        () )
    [`Null; `Assoc [("atproto_pds", `Null)]; `Assoc [("a", `Assoc [])]] ;
  let entries = [entry "one" (operation (new_key ())); entry "two" `Null] in
  with_audit_log
    (Yojson.Safe.to_string (`List entries))
    (fun ~endpoint ->
      let%lwt () = fails ~endpoint () in
      (* one that isn't understood doesn't hide the others *)
      let%lwt keys = Plc.get_signing_keys ~endpoint did in
      check (result int string) "keys" (Ok 1) (Result.map List.length keys) ;
      Lwt.return_unit )
    ()

let test_unreachable () = Lwt_main.run (fails ~endpoint:"http://127.0.0.1:1" ())

let test_tombstone () =
  let tombstone =
    `Assoc
      [ ("type", `String "plc_tombstone")
      ; ("prev", `String "one")
      ; ("sig", `String "") ]
  in
  let log nullified =
    Yojson.Safe.to_string
      (`List
         [entry "one" (operation (new_key ())); entry ~nullified "two" tombstone]
      )
  in
  refuses ~message:"this identity has been deleted from the PLC directory"
    (log false) () ;
  with_audit_log (log true)
    (fun ~endpoint ->
      let%lwt latest = Plc.get_latest_operation ~endpoint did in
      check bool "undone" true (Result.is_ok latest) ;
      Lwt.return_unit )
    ()

let delete (repo : Repository.t) rkey =
  Repository.apply_writes repo
    [ Delete
        { type'= "com.atproto.repo.applyWrites#delete"
        ; collection= "app.example.note"
        ; rkey
        ; swap_record= None } ]
    None
  |> Lwt.map ignore

let write (repo : Repository.t) rkey =
  Repository.apply_writes repo
    [ Create
        { type'= "com.atproto.repo.applyWrites#create"
        ; collection= "app.example.note"
        ; rkey= Some rkey
        ; value=
            `Assoc [("$type", `String "app.example.note")]
            |> Repository.Lex.repo_record_of_yojson |> Result.get_ok } ]
    None
  |> Lwt.map ignore

let test_import () =
  Lwt_main.run
    (let%lwt db = Data_store.connect ~create:true () in
     let key () = Kleidos.K256.generate_keypair () in
     let old_key, old_public = key () in
     let own_key, own_public = key () in
     let _, other_public = key () in
     let multikey key =
       Kleidos.K256.pubkey_to_did_key key
       |> multikey |> Kleidos.parse_multikey_str
     in
     let%lwt () =
       Data_store.create_actor db ~did ~handle ~email:"identity@example.invalid"
         ~password:"test-only"
         ~signing_key:(Kleidos.K256.privkey_to_multikey own_key)
         ~kem_key:
           ( Kleidos.P256.generate_keypair ()
           |> fst |> Kleidos.P256.privkey_to_multikey )
     in
     Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
     Lwt.finalize
       (fun () ->
         let%lwt here = Repository.load ~create:true did in
         let there =
           { here with
             key=
               Kleidos.K256.privkey_to_multikey old_key
               |> Kleidos.parse_multikey_str }
         in
         let export () =
           let%lwt repo = Repository.load did in
           let%lwt stream = Repository.export_car repo in
           Car.collect_stream stream
         in
         let import ?(earlier = [multikey old_public]) ~current car =
           let%lwt repo = Repository.load did in
           Repository.import_car repo
             ~signing_keys:(fun _ ->
               Lwt.return
                 Repository.{current; earlier= (fun () -> Lwt.return earlier)} )
             (Lwt_seq.return car)
           |> Lwt.map
                (Result.fold
                   ~ok:(fun _ -> "imported")
                   ~error:(function Failure e -> e | e -> Printexc.to_string e) )
         in
         let check_records expected =
           let%lwt records = User_store.get_all_record_cids here.db in
           check (list string) "records" expected
             ( List.map (fun (path, _) -> Filename.basename path) records
             |> List.sort String.compare ) ;
           Lwt.return_unit
         in
         let older =
           "this repository is older than the one that's already here"
         in
         let%lwt _ = Repository.put_initial_commit there in
         let%lwt () = write there "one" in
         let%lwt saved = export () in
         let%lwt () = write there "three" in
         let%lwt () = delete there "three" in
         let%lwt before_move = export () in
         let%lwt () = delete here "one" in
         let%lwt result =
           import before_move ~current:(multikey own_public) ~earlier:[]
         in
         check string "key it never had"
           "repository commit signature is invalid" result ;
         let%lwt result = import before_move ~current:(multikey own_public) in
         check string "nothing here yet" "imported" result ;
         let%lwt result = import before_move ~current:(multikey own_public) in
         check string "the same copy again" "imported" result ;
         let%lwt result = import saved ~current:(multikey own_public) in
         check string "older, and nothing written since the move" older result ;
         let%lwt () = write here "two" in
         let%lwt after_move = export () in
         let%lwt result = import before_move ~current:(multikey own_public) in
         check string "written since the move" older result ;
         let%lwt () = check_records ["one"; "two"] in
         (* the account moved on, so what's here was signed with an earlier key *)
         let%lwt result =
           import before_move ~current:(multikey other_public)
             ~earlier:[multikey old_public; multikey own_public]
         in
         check string "moved on" "imported" result ;
         let%lwt () = check_records ["one"] in
         let%lwt result = import after_move ~current:(multikey own_public) in
         check string "current key" "imported" result ;
         let%lwt () = check_records ["one"; "two"] in
         (* the account was somewhere else for a while, and is back without what
            was written there *)
         let%lwt () = write there "four" in
         let%lwt newer = export () in
         let%lwt _ = import after_move ~current:(multikey own_public) in
         let%lwt () = check_records ["one"; "two"] in
         let%lwt result = import newer ~current:(multikey own_public) in
         check string "newer copy from another host" "imported" result ;
         check_records ["four"; "one"; "two"] )
       (fun () ->
         let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
         Lwt.return_unit ) )

(* names from elsewhere, which stay when the handle changes *)
let aliases = ["at://alias.invalid"; "https://blog." ^ Env.hostname]

(* a directory that keeps what it's sent. [delay] is how long it takes to answer *)
let with_handles f =
  let logs = Hashtbl.create 2 in
  let accepts = ref true in
  let delay = ref 0. in
  let respond status body =
    Cohttp_lwt_unix.Server.respond_string ~status ~body ()
  in
  let callback _conn req body =
    let path = Cohttp.Request.uri req |> Uri.path in
    match (Cohttp.Request.meth req, String.split_on_char '/' path) with
    | `GET, [""; did; "log"; "audit"] ->
        let log = Hashtbl.find logs did in
        let%lwt () = Lwt_unix.sleep !delay in
        respond `OK (Yojson.Safe.to_string (`List log))
    | `POST, [""; did] ->
        let%lwt body = Cohttp_lwt.Body.to_string body in
        let operation = Yojson.Safe.from_string body in
        let log = Hashtbl.find logs did in
        let last = Mist.Util.last log |> Option.get in
        let open Yojson.Safe.Util in
        if !accepts && member "prev" operation = member "cid" last then (
          let cid = Printf.sprintf "op%d" (List.length log) in
          Hashtbl.replace logs did (log @ [entry cid operation]) ;
          respond `OK "" )
        else respond `Bad_request "refused"
    | _ ->
        respond `Not_found ""
  in
  with_directory callback (fun ~endpoint ->
      let%lwt db = Data_store.connect ~create:true () in
      let dids = [did; did ^ "2"] in
      let%lwt () =
        Lwt_list.iteri_s
          (fun i did ->
            let signing_key, public = Kleidos.K256.generate_keypair () in
            let handle = Printf.sprintf "start%d.%s" i Env.hostname in
            Hashtbl.replace logs did
              [ entry "op0"
                  (operation
                     ~also_known_as:(("at://" ^ handle) :: aliases)
                     (Kleidos.K256.pubkey_to_did_key public) ) ] ;
            Data_store.create_actor db ~did ~handle
              ~email:(Printf.sprintf "mail%d@test.%s" i Env.hostname)
              ~password:"test-only"
              ~signing_key:(Kleidos.K256.privkey_to_multikey signing_key)
              ~kem_key:
                ( Kleidos.P256.generate_keypair ()
                |> fst |> Kleidos.P256.privkey_to_multikey ) )
          dids
      in
      let update ?(did = did) name =
        Identity_util.update_handle ~plc_endpoint:endpoint ~did
          ~handle:(name ^ "." ^ Env.hostname)
          db
        |> Lwt.map (function
          | Ok () ->
              "ok"
          | Error e ->
              Identity_util.update_handle_error_to_string e )
      in
      let check_names ?(did = did) message name =
        let handle = name ^ "." ^ Env.hostname in
        let%lwt actor = Data_store.get_actor_by_identifier did db in
        check string (message ^ ": here") handle (Option.get actor).handle ;
        let%lwt latest = Plc.get_latest_operation ~endpoint did in
        check (list string)
          (message ^ ": in the directory")
          (("at://" ^ handle) :: aliases)
          (Result.get_ok latest).operation.also_known_as ;
        Lwt.return_unit
      in
      let operations did = List.length (Hashtbl.find logs did) in
      Lwt.finalize
        (fun () -> f ~update ~check_names ~operations ~accepts ~delay)
        (fun () ->
          Lwt_list.iter_s
            (fun did ->
              let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
              Lwt.return_unit )
            dids ) )

let test_handles =
  with_handles (fun ~update ~check_names ~operations ~accepts ~delay ->
      let other = did ^ "2" in
      let%lwt result = update "first" in
      check string "changed" "ok" result ;
      let%lwt () = check_names "changed" "first" in
      let%lwt result = update ~did:other "first" in
      check string "someone else's" "handle already taken" result ;
      let before = operations did in
      let not_a_handle =
        "handle can only contain letters, numbers and hyphens, and can't start \
         or end with a hyphen"
      in
      let%lwt results = Lwt.both (update "mail0@test") (update "mail1@test") in
      check (pair string string) "email addresses"
        (not_a_handle, not_a_handle)
        results ;
      let%lwt result = update "First" in
      check string "their own handle" "ok" result ;
      check int "nothing is sent" before (operations did) ;
      let%lwt () = check_names "still the same" "first" in
      delay := 0.1 ;
      let%lwt results =
        Lwt.both (update "second")
          (let%lwt () = Lwt_unix.sleep 0.05 in
           update ~did:other "second" )
      in
      check (pair string string) "two people at once"
        ("ok", "handle already taken")
        results ;
      let%lwt () = check_names "the first one" "second" in
      let%lwt () = check_names ~did:other "the other one" "start1" in
      let third = update "third" in
      let%lwt results = Lwt.both third (update "fourth") in
      check (pair string string) "two changes at once" ("ok", "ok") results ;
      let%lwt () = check_names "the last one" "fourth" in
      let before = operations did in
      let%lwt results = Lwt.both (update "fifth") (update "fifth") in
      check (pair string string) "the same twice" ("ok", "ok") results ;
      check int "is sent once" (before + 1) (operations did) ;
      delay := 0. ;
      accepts := false ;
      let%lwt result = update "sixth" in
      check string "refused" "failed to submit plc operation: 400 refused"
        result ;
      accepts := true ;
      let%lwt result = update "sixth" in
      check string "tried again" "ok" result ;
      let%lwt () = check_names "tried again" "sixth" in
      check int "no locks are left" 0 (Hashtbl.length Plc.updating) ;
      Lwt.return_unit )

let test_failures () =
  let describe ?pds ?message status error =
    Api.Account_.Migrate.describe_failure ?pds "Failed"
      (Hermes.Xrpc_error {status; error; message})
  in
  List.iter
    (fun (expected, actual) -> check string expected expected actual)
    [ ( {|Failed. Your current PDS says: "Token is invalid".|}
      , describe 400 "InvalidToken" ~message:"Token is invalid" )
    ; ( {|Failed. Your current PDS says: "Token is invalid".|}
      , describe 400 "InvalidToken" ~message:"Token is invalid." )
    ; ( "Failed. Your current PDS answered with an error (400 InvalidToken)."
      , describe 400 "InvalidToken" )
    ; ( "Failed. Your current PDS answered with an error (400 InvalidToken)."
      , describe 400 "InvalidToken" ~message:" " )
    ; ( "Failed. Your current PDS answered with an error (404)."
      , describe 404 "UnknownError" ~message:"<html>not found</html>" )
    ; ( "Failed. Your current PDS answered with an error (503 Down). Try again \
         in a few minutes."
      , describe 503 "Down" ~message:"internal details" )
    ; ( "Failed. Your old PDS has had too many requests in a short time. Try \
         again in a few minutes."
      , describe 429 "RateLimitExceeded" ~pds:"old PDS"
          ~message:"Rate Limit Exceeded" )
    ; ( "Failed. Your current PDS answered with an error (400 a b)."
      , describe 400 "a\n\u{202e}b" )
    ; ( "Failed. Your current PDS answered with an error (400)."
      , describe 400 "\n" ) ]

let () =
  Mirage_crypto_rng_unix.use_default () ;
  run "identity update"
    [ ( "signing"
      , [ ( "an operation without this PDS's key"
          , `Quick
          , test_sign_without_own_key )
        ; ("only when the directory accepts it", `Quick, test_can_sign_next) ]
      )
    ; ( "history"
      , [ ("starting in the old format", `Quick, test_old_accounts)
        ; ("unusual answers", `Quick, test_unusual_answers)
        ; ("unreachable directory", `Quick, test_unreachable)
        ; ("deleted identity", `Quick, test_tombstone)
        ; ("who was here before", `Quick, test_has_lived_here) ] )
    ; ("repo", [("importing an older copy", `Quick, test_import)])
    ; ("handles", [("changing", `Quick, test_handles)])
    ; ("errors", [("of the old PDS", `Quick, test_failures)]) ]
