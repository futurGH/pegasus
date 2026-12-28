open Alcotest
open Pegasus
module Ops = Api.Account_.Migrate.Ops
module State = Api.Account_.Migrate.State
module Queries = Data_store.Queries

(* looking this up always fails, without asking anyone *)
let did = "did:example:accountmovetest"

let handle = "move-test.invalid"

let email = "move@example.invalid"

let collection = "app.example.note"

let create_actor ?(did = did) ?(handle = handle) ?(email = email) db =
  let signing_key, _ = Kleidos.K256.generate_keypair () in
  let kem_key, _ = Kleidos.P256.generate_keypair () in
  let%lwt () =
    Data_store.create_actor db ~did ~handle ~email ~password:"test-only"
      ~signing_key:(Kleidos.K256.privkey_to_multikey signing_key)
      ~kem_key:(Kleidos.P256.privkey_to_multikey kem_key)
  in
  Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
  Lwt.return_unit

(* an account with an empty repo *)
let create_account db =
  let%lwt () = create_actor db in
  let%lwt repo = Repository.load ~create:true did in
  let%lwt _ = Repository.put_initial_commit repo in
  Lwt.return_unit

let actor db = Data_store.get_actor_by_identifier did db |> Lwt.map Option.get

(* repositories always use the main database, so these tests do too *)
let with_db f () =
  Lwt_main.run
    (let%lwt db = Data_store.connect ~create:true () in
     Lwt.finalize
       (fun () -> f db)
       (fun () ->
         let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
         Lwt.return_unit ) )

let write writes =
  let%lwt repo = Repository.load did in
  let%lwt _ = Repository.apply_writes repo writes None in
  Lwt.return_unit

let create rkey : Repository.repo_write =
  Create
    { type'= "com.atproto.repo.applyWrites#create"
    ; collection
    ; rkey= Some rkey
    ; value=
        `Assoc [("$type", `String collection); ("text", `String rkey)]
        |> Repository.Lex.repo_record_of_yojson |> Result.get_ok }

let delete rkey : Repository.repo_write =
  Delete
    { type'= "com.atproto.repo.applyWrites#delete"
    ; collection
    ; rkey
    ; swap_record= None }

let records () =
  let%lwt {db; _} = Repository.load did in
  let%lwt cids = User_store.get_all_record_cids db in
  Lwt.return (List.map fst cids |> List.sort String.compare)

let paths = List.map (fun rkey -> collection ^ "/" ^ rkey)

let export () =
  let%lwt repo = Repository.load did in
  let%lwt stream = Repository.export_car repo in
  let%lwt car = Car.collect_stream stream in
  let%lwt {commit; _} = Repository.load did in
  Lwt.return (car, Option.get commit |> fst |> Cid.to_string)

let database = Util.Constants.user_db_filepath did

let save_database () =
  User_store.with_closed did (fun () ->
      Lwt_io.with_file ~mode:Input database (fun file -> Lwt_io.read file) )

let restore_database saved =
  User_store.with_closed did (fun () ->
      User_store.delete_files did ;
      Lwt_io.with_file ~mode:Output database (fun file ->
          Lwt_io.write file saved ) )

type old_pds =
  { car: bytes
  ; mutable head: string
  ; mutable record_count: int
  ; mutable failing: string list
  ; mutable downloads: int }

(* stands in for the PDS that an account is moving from *)
let with_old_pds old_pds f =
  let respond json =
    Cohttp_lwt_unix.Server.respond_string ~status:`OK
      ~headers:(Cohttp.Header.init_with "content-type" "application/json")
      ~body:(Yojson.Safe.to_string json)
      ()
  in
  let callback _conn req _body =
    match Cohttp.Request.uri req |> Uri.path |> Filename.basename with
    | name when List.mem name old_pds.failing ->
        Cohttp_lwt_unix.Server.respond_string ~status:`Service_unavailable
          ~body:"" ()
    | "com.atproto.sync.getLatestCommit" ->
        respond
          (`Assoc [("cid", `String old_pds.head); ("rev", `String "unused")])
    | "com.atproto.server.checkAccountStatus" ->
        respond
          (`Assoc
             [ ("activated", `Bool true)
             ; ("validDid", `Bool true)
             ; ("repoCommit", `String old_pds.head)
             ; ("repoRev", `String "unused")
             ; ("repoBlocks", `Int 1)
             ; ("indexedRecords", `Int old_pds.record_count)
             ; ("privateStateValues", `Int 0)
             ; ("expectedBlobs", `Int 0)
             ; ("importedBlobs", `Int 0) ] )
    | "com.atproto.sync.getRepo" ->
        old_pds.downloads <- old_pds.downloads + 1 ;
        Cohttp_lwt_unix.Server.respond_string ~status:`OK
          ~headers:
            (Cohttp.Header.init_with "content-type" "application/vnd.ipld.car")
          ~body:(Bytes.to_string old_pds.car)
          ()
    | _ ->
        Cohttp_lwt_unix.Server.respond_string ~status:`Not_found ~body:"" ()
  in
  let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
  let%lwt () = Lwt_unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) in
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
      f
        (Hermes.make_client
           ~service:(Printf.sprintf "http://127.0.0.1:%d" port)
           () ) )
    (fun () -> Lwt.wakeup stopper () ; server)

(* the account left when it had one and two. at its other PDS, one was deleted and
   three was added *)
let with_former_account f db =
  let%lwt () = create_account db in
  let%lwt () = write [create "one"; create "two"] in
  let%lwt older = save_database () in
  let%lwt () = write [delete "one"; create "three"] in
  let%lwt car, head = export () in
  let%lwt () = restore_database older in
  let%lwt () = Data_store.deactivate_actor did db in
  let old_pds = {car; head; record_count= 2; failing= []; downloads= 0} in
  with_old_pds old_pds (f db old_pds)

let sync client db =
  match%lwt Ops.sync_repo ~did client db with
  | Ok `Current ->
      Lwt.return "current"
  | Ok `Imported ->
      Lwt.return "imported"
  | Error e ->
      Lwt.return e

let check_records name rkeys =
  let%lwt actual = records () in
  check (list string) name (paths rkeys) actual ;
  Lwt.return_unit

(* the import itself needs the account's DID document, which it doesn't get here *)
let import_failed =
  "Failed to import repository: could not resolve commit signer"

let test_sync db old_pds client =
  let check_sync name ~downloads expected =
    old_pds.downloads <- 0 ;
    let%lwt result = sync client db in
    check bool
      (Printf.sprintf "%s: %s" name result)
      true
      (String.starts_with ~prefix:expected result) ;
    check int (name ^ ": downloads") downloads old_pds.downloads ;
    check_records name ["one"; "two"]
  in
  let%lwt () = check_sync "older copy" ~downloads:1 import_failed in
  old_pds.failing <- ["com.atproto.sync.getRepo"] ;
  let%lwt () =
    check_sync "unavailable" ~downloads:0 "Failed to fetch repo: 503"
  in
  let%lwt {commit; _} = Repository.load did in
  old_pds.head <- Option.get commit |> fst |> Cid.to_string ;
  let%lwt () = check_sync "same copy" ~downloads:0 "current" in
  old_pds.failing <- ["com.atproto.sync.getLatestCommit"] ;
  check_sync "can't tell" ~downloads:1 import_failed

(* a repo that was already here says nothing about whether the import is done *)
let test_resume db _old_pds _client =
  let%lwt resume_state = State.check_resume_state ~did db in
  check bool "imports the repo" true (resume_state = Ok NeedsImport) ;
  let%lwt () = Data_store.activate_actor did db in
  let%lwt resume_state = State.check_resume_state ~did db in
  check bool "active" true (resume_state = Ok AlreadyActive) ;
  Lwt.return_unit

(* from a page left open in another browser when the move was finished *)
let test_active_account db _old_pds client =
  let%lwt () = Data_store.activate_actor did db in
  let%lwt result = sync client db in
  check string "refused" State.already_active result ;
  check_records "nothing is replaced" ["one"; "two"]

let test_choose _db old_pds client =
  let choose () = Ops.choose_repo ~did client in
  let check_choice name expected =
    let%lwt actual = choose () in
    check string name
      (State.local_repo_to_yojson expected |> Yojson.Safe.to_string)
      (State.local_repo_to_yojson actual |> Yojson.Safe.to_string) ;
    Lwt.return_unit
  in
  let%lwt () = check_choice "as many records" State.Replace in
  old_pds.record_count <- 1 ;
  let%lwt () = check_choice "half of them" State.Replace in
  old_pds.record_count <- 0 ;
  let%lwt () = check_choice "none" (State.Ask {here= 2; there= 0}) in
  old_pds.failing <- ["com.atproto.server.checkAccountStatus"] ;
  let%lwt () = check_choice "unknown" State.Replace in
  old_pds.failing <- [] ;
  let%lwt {commit; _} = Repository.load did in
  old_pds.head <- Option.get commit |> fst |> Cid.to_string ;
  check_choice "the same copy" State.Replace

let update_handle db handle =
  match%lwt Ops.update_handle ~did ~handle db with
  | Ok handle ->
      let%lwt {handle= stored; _} = actor db in
      check string "stored" handle stored ;
      Lwt.return handle
  | Error e ->
      Lwt.return e

let test_handle db =
  let%lwt () = create_actor db in
  let other = "did:example:accountmoveother" in
  let%lwt () =
    create_actor db ~did:other ~handle:"taken.invalid"
      ~email:"other@example.invalid"
  in
  let check_handle name given expected =
    let%lwt actual = update_handle db given in
    check string name expected actual ;
    Lwt.return_unit
  in
  let%lwt () = check_handle "unchanged" handle handle in
  let%lwt () = check_handle "no handle" did handle in
  let%lwt () = check_handle "an email address" "a@example.invalid" handle in
  let%lwt () = check_handle "not a handle" "not a handle" handle in
  let%lwt () =
    check_handle "of someone else" "Taken.invalid"
      "The handle @taken.invalid is already taken on this PDS. You may need to \
       use a different handle."
  in
  let%lwt {handle= stored; _} = actor db in
  check string "isn't changed by an error" handle stored ;
  let%lwt () = check_handle "new" "New-Name.invalid" "new-name.invalid" in
  let%lwt _ = Api.Server.DeleteAccount.delete_account ~did:other db in
  Lwt.return_unit

let test_login db =
  let%lwt () = create_actor db in
  let other = "did:example:accountmoveother" in
  let%lwt () =
    create_actor db ~did:other ~handle:"taken.invalid"
      ~email:"other@example.invalid"
  in
  let update ?password email =
    let new_password_hash =
      Option.map
        (fun password -> Bcrypt.hash password |> Bcrypt.string_of_hash)
        password
    in
    Ops.update_login ~did ~email ~new_password_hash db
  in
  let check_login name ~email ~password =
    let%lwt {email= stored; _} = actor db in
    check string (name ^ ": email") email stored ;
    let%lwt login = Data_store.try_login ~id:did ~password db in
    check bool (name ^ ": password") true (Option.is_some login) ;
    Lwt.return_unit
  in
  let%lwt () = Data_store.confirm_email ~did db in
  let%lwt () = update (String.uppercase_ascii email) in
  let%lwt () = check_login "unchanged" ~email ~password:"test-only" in
  let%lwt {email_confirmed_at; _} = actor db in
  check bool "still confirmed" true (Option.is_some email_confirmed_at) ;
  let%lwt () = update (did ^ "@" ^ Env.hostname) in
  let%lwt () = check_login "unknown address" ~email ~password:"test-only" in
  let%lwt () = update ~password:"changed" "other@example.invalid" in
  let%lwt () = check_login "address in use" ~email ~password:"changed" in
  let%lwt () = update ~password:"again" "New@example.invalid" in
  let%lwt () =
    check_login "both changed" ~email:"new@example.invalid" ~password:"again"
  in
  let%lwt _ = Api.Server.DeleteAccount.delete_account ~did:other db in
  Lwt.return_unit

(* deleting an account removes its database, which mustn't be used after that *)
let test_deleted_account db =
  let%lwt () = create_account db in
  let%lwt () = write [create "one"] in
  let files () =
    List.filter Sys.file_exists [database; database ^ "-wal"; database ^ "-shm"]
  in
  let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
  check (list string) "nothing is left" [] (files ()) ;
  let%lwt () = create_account db in
  let%lwt () = check_records "starts empty" [] in
  let%lwt () = write [create "two"] in
  (* as after a restart *)
  let%lwt () = User_store.with_closed did Lwt.return in
  check_records "is saved" ["two"]

let test_state () =
  let old =
    `Assoc
      [ ("did", `String did)
      ; ("handle", `String handle)
      ; ("old_pds", `String "https://old.invalid")
      ; ("session", `Null)
      ; ("email", `String email)
      ; ("blobs_imported", `Int 1)
      ; ("blobs_failed", `Int 0)
      ; ("blobs_cursor", `String "")
      ; ("plc_requested", `Bool true) ]
  in
  match State.of_yojson old with
  | Error e ->
      fail e
  | Ok state ->
      check bool "a move started before an update goes on" true
        (state.plc_requested && state.local_repo = Replace) ;
      let state =
        { state with
          local_repo= Ask {here= 9; there= 3}
        ; new_password_hash= Some "hash" }
      in
      check bool "is saved and read back" true
        (State.of_yojson (State.to_yojson state) = Ok state)

let () =
  Mirage_crypto_rng_unix.use_default () ;
  run "account move"
    [ ( "coming back"
      , [ ( "copies the newer repo"
          , `Quick
          , with_db (with_former_account test_sync) )
        ; ( "goes on with the import"
          , `Quick
          , with_db (with_former_account test_resume) )
        ; ( "never replaces an active account"
          , `Quick
          , with_db (with_former_account test_active_account) )
        ; ( "asks if most records are gone"
          , `Quick
          , with_db (with_former_account test_choose) )
        ; ("follows the handle", `Quick, with_db test_handle)
        ; ("follows the login", `Quick, with_db test_login)
        ; ("after being deleted here", `Quick, with_db test_deleted_account) ]
      )
    ; ("state", [("from an older version", `Quick, test_state)]) ]
