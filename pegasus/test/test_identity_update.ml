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
let with_audit_log ?(status = `OK) body f () =
  let callback _conn req _body =
    let path = Cohttp.Request.uri req |> Uri.path in
    if path = "/" ^ did ^ "/log/audit" then
      Cohttp_lwt_unix.Server.respond_string ~status ~body ()
    else Cohttp_lwt_unix.Server.respond_string ~status:`Not_found ~body:"" ()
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
       (fun () -> f ~endpoint:(Printf.sprintf "http://127.0.0.1:%d" port))
       (fun () -> Lwt.wakeup stopper () ; server) )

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

let operation key =
  Plc.signed_operation_to_yojson
    (Operation
       { type'= "plc_operation"
       ; rotation_keys= [pds_key]
       ; verification_methods= [("atproto", key)]
       ; also_known_as= ["at://" ^ handle]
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
         let%lwt _ = Repository.put_initial_commit there in
         let%lwt () = write there "one" in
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
         check string "nothing written since the move" "imported" result ;
         let%lwt () = write here "two" in
         let%lwt after_move = export () in
         let%lwt result = import before_move ~current:(multikey own_public) in
         check string "written since the move"
           "this repository is older than the one that's already here" result ;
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
         check_records ["one"; "two"] )
       (fun () ->
         let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
         Lwt.return_unit ) )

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
        ; ("deleted identity", `Quick, test_tombstone) ] )
    ; ("repo", [("importing an older copy", `Quick, test_import)]) ]
