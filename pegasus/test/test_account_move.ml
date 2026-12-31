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

let activate_account db = Api.Server.ActivateAccount.activate_account ~did db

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

let create ?(fields = []) rkey : Repository.repo_write =
  Create
    { type'= "com.atproto.repo.applyWrites#create"
    ; collection
    ; rkey= Some rkey
    ; value=
        `Assoc
          (("$type", `String collection) :: ("text", `String rkey) :: fields)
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

let check_records name rkeys =
  let%lwt actual = records () in
  check (list string) name (paths rkeys) actual ;
  Lwt.return_unit

let commit () =
  let%lwt {commit; _} = Repository.load did in
  Lwt.return (Option.get commit)

let export () =
  let%lwt repo = Repository.load did in
  let stream = Repository.export_car repo in
  let%lwt car = Car.collect_stream stream in
  let%lwt head, {rev; _} = commit () in
  Lwt.return (car, Cid.to_string head, rev)

let database = Util.Constants.user_db_filepath did

let database_files () =
  List.filter Sys.file_exists [database; database ^ "-wal"; database ^ "-shm"]

let save_database () =
  User_store.with_closed did (fun () ->
      Lwt_io.with_file ~mode:Input database (fun file -> Lwt_io.read file) )

let restore_database saved =
  User_store.with_closed did (fun () ->
      User_store.delete_files did ;
      Lwt_io.with_file ~mode:Output database (fun file ->
          Lwt_io.write file saved ) )

let use_signing_key db signing_key =
  Util.Sqlite.use_pool db (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.exec
        Caqti_request.Infix.(
          Caqti_type.(t2 string string ->. unit)
            "UPDATE actors SET signing_key = ? WHERE did = ?" )
        (signing_key, did) )

type old_pds =
  { car: bytes
  ; key: Kleidos.key  (** what it signs the repo with *)
  ; head: string
  ; rev: string
  ; mutable blobs: (string * string) list
  ; mutable blobs_left: int  (** before it has had too many requests *)
  ; mutable blob_delay: float
  ; mutable failing: string list
  ; mutable redirect_to: string option  (** where its blobs are *)
  ; mutable during_download: unit -> unit Lwt.t
  ; mutable downloads: int }

let with_server callback f =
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
          (`Assoc [("cid", `String old_pds.head); ("rev", `String old_pds.rev)])
    | "com.atproto.sync.getBlob" -> (
        old_pds.downloads <- old_pds.downloads + 1 ;
        let cid =
          Uri.get_query_param (Cohttp.Request.uri req) "cid" |> Option.get
        in
        match List.assoc_opt cid old_pds.blobs with
        | Some _ when Option.is_some old_pds.redirect_to ->
            Cohttp_lwt_unix.Server.respond_string ~status:`Found
              ~headers:
                (Cohttp.Header.init_with "location"
                   (Option.get old_pds.redirect_to) )
              ~body:"" ()
        | None ->
            Cohttp_lwt_unix.Server.respond_string ~status:`Not_found ~body:"" ()
        | Some _ when old_pds.blobs_left = 0 ->
            Cohttp_lwt_unix.Server.respond_string ~status:`Too_many_requests
              ~headers:(Cohttp.Header.init_with "retry-after" "200")
              ~body:"" ()
        | Some body ->
            old_pds.blobs_left <- old_pds.blobs_left - 1 ;
            let%lwt () = Lwt_unix.sleep old_pds.blob_delay in
            Cohttp_lwt_unix.Server.respond_string ~status:`OK ~body () )
    | "file" ->
        Cohttp_lwt_unix.Server.respond_string ~status:`OK
          ~body:(snd (List.hd old_pds.blobs))
          ()
    | "com.atproto.sync.getRepo" ->
        old_pds.downloads <- old_pds.downloads + 1 ;
        let car = Bytes.to_string old_pds.car in
        let half = String.length car / 2 in
        let parts =
          [ (fun () -> Lwt.return (String.sub car 0 half))
          ; (fun () ->
              let%lwt () = old_pds.during_download () in
              Lwt.return (String.sub car half (String.length car - half)) ) ]
        in
        let body =
          Lwt_stream.of_list parts |> Lwt_stream.map_s (fun f -> f ())
        in
        Cohttp_lwt_unix.Server.respond ~status:`OK
          ~headers:
            (Cohttp.Header.init_with "content-type" "application/vnd.ipld.car")
          ~body:(Cohttp_lwt.Body.of_stream body)
          ()
    | _ ->
        Cohttp_lwt_unix.Server.respond_string ~status:`Not_found ~body:"" ()
  in
  with_server callback f

(* the account left after [before], and [since] is what was written at its other
   PDS, which has its own signing key *)
let with_former_account ?(before = [create "one"; create "two"])
    ?(since = [delete "one"; create "three"]) f db =
  let%lwt () = create_account db in
  let%lwt () = write before in
  let%lwt {signing_key; _} = actor db in
  let%lwt older = save_database () in
  let key, _ = Kleidos.K256.generate_keypair () in
  let%lwt () = use_signing_key db (Kleidos.K256.privkey_to_multikey key) in
  let%lwt () = write since in
  let%lwt car, head, rev = export () in
  let%lwt {key; _} = Repository.load did in
  let%lwt () = restore_database older in
  let%lwt () = use_signing_key db signing_key in
  let%lwt () = Data_store.deactivate_actor did db in
  let old_pds =
    { car
    ; key= Kleidos.derive_pubkey key
    ; head
    ; rev
    ; blobs= []
    ; blobs_left= 0
    ; blob_delay= 0.
    ; failing= []
    ; redirect_to= None
    ; during_download= (fun () -> Lwt.return_unit)
    ; downloads= 0 }
  in
  with_old_pds old_pds (f db old_pds)

let new_state db : State.t Lwt.t =
  let%lwt {deactivated_at; _} = actor db in
  Lwt.return
    { State.did
    ; handle
    ; old_pds= "https://old.invalid"
    ; session= `Null
    ; email
    ; blobs_imported= 0
    ; blobs_failed= 0
    ; blobs_cursor= ""
    ; blobs_wait_until= 0
    ; blob_problem= None
    ; blobs_stalled= 0
    ; blobs_refused= false
    ; blobs_tried= false
    ; blobs_untried= 0
    ; blobs_too_large= 0
    ; plc_requested= false
    ; blob_failures_blocked= false
    ; deactivated_at
    ; old_signing_key= None
    ; local_repo= Undecided
    ; imported_rev= None
    ; head= None
    ; missing_accepted= false
    ; preferences_copied= false
    ; spaces= State.no_spaces
    ; new_password_hash= None }

let show_local_repo local_repo =
  State.local_repo_to_yojson local_repo |> Yojson.Safe.to_string

let describe = function
  | Ok (Ops.Unchanged {local_repo; _}) ->
      "unchanged " ^ show_local_repo local_repo
  | Ok (Imported {local_repo; _}) ->
      "imported " ^ show_local_repo local_repo
  | Ok (Undecided {local_repo; _}) ->
      "undecided " ^ show_local_repo local_repo
  | Error (Ops.Failed e) ->
      e
  | Error Kept_copy_gone ->
      "kept copy gone"

let sync ?signing_keys old_pds client db state =
  let signing_keys =
    Option.value signing_keys ~default:(fun _ ->
        Lwt.return
          {Repository.current= old_pds.key; earlier= (fun () -> Lwt.return [])} )
  in
  old_pds.downloads <- 0 ;
  Ops.sync_repo ~signing_keys ~address:"1.2.3.4" state client db

(* returns the new state, which is what a move goes on with *)
let check_sync ?signing_keys ?(downloads = 0) name old_pds client db state
    expected =
  let%lwt result = sync ?signing_keys old_pds client db state in
  check string name expected (describe result) ;
  check int (name ^ ": downloads") downloads old_pds.downloads ;
  match result with
  | Ok (Unchanged state | Imported state | Undecided state) ->
      Lwt.return state
  | Error _ ->
      Lwt.return state

let imported = "imported " ^ show_local_repo Replace

let unchanged = "unchanged " ^ show_local_repo Replace

let test_sync db old_pds client =
  let check_sync ?signing_keys ?downloads name =
    check_sync ?signing_keys ?downloads name old_pds client db
  in
  let%lwt state = new_state db in
  old_pds.failing <- ["com.atproto.sync.getRepo"] ;
  let%lwt _ =
    check_sync "unavailable" state
      "Failed to copy your repository. Your current PDS returned HTTP 503. Try \
       again in a few minutes."
  in
  old_pds.failing <- [] ;
  let other_key, _ = Kleidos.K256.generate_keypair () in
  let other_key =
    Kleidos.(
      derive_pubkey (K256.privkey_to_multikey other_key |> parse_multikey_str) )
  in
  let keys ?(earlier = []) current _ =
    Lwt.return {Repository.current; earlier= (fun () -> Lwt.return earlier)}
  in
  let%lwt _ =
    check_sync "signed by someone else" ~downloads:1
      ~signing_keys:(keys other_key) state
      "Failed to import repository: repository commit signature is invalid"
  in
  let%lwt () = check_records "nothing has changed" ["one"; "two"] in
  let%lwt state = check_sync "newer copy" ~downloads:1 state imported in
  let%lwt () = check_records "newer copy" ["three"; "two"] in
  check (option string) "rev" (Some old_pds.rev) state.imported_rev ;
  check (option string) "cid" (Some old_pds.head) state.head ;
  let%lwt state = check_sync "same copy" state unchanged in
  old_pds.failing <- ["com.atproto.sync.getLatestCommit"] ;
  let%lwt state = check_sync "can't tell" ~downloads:1 state imported in
  let%lwt _ =
    check_sync "older than before" ~downloads:1
      {state with imported_rev= Some (Mist.Tid.now ())}
      "Failed to import repository: your current PDS sent an older copy than \
       before. Try again in a moment."
  in
  let%lwt state = new_state db in
  let%lwt _ =
    check_sync "signed with an earlier key" ~downloads:1
      ~signing_keys:(keys ~earlier:[old_pds.key] other_key)
      state imported
  in
  Lwt.return_unit

(* from a page left open in another browser when the move was finished *)
let test_active_account db old_pds client =
  let%lwt state = new_state db in
  let%lwt () = Data_store.activate_actor did db in
  let check_sync name = check_sync name old_pds client db in
  let%lwt _ = check_sync "active" state State.already_active in
  let%lwt () = Lwt_unix.sleep 0.002 in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt _ =
    check_sync "used since" state
      "Your account on this PDS changed after you started migrating it in this \
       browser. If you started the migration again in another browser, \
       continue there; otherwise, start over here."
  in
  check_records "nothing is replaced" ["one"; "two"]

(* downloading the repo can take long enough for the move to be finished from
   another browser *)
let test_slow_download db old_pds client =
  let failed e = "Failed to import repository: " ^ e in
  let check_sync name = check_sync name ~downloads:1 old_pds client db in
  let%lwt state = new_state db in
  old_pds.during_download <- (fun () -> Data_store.activate_actor did db) ;
  let%lwt _ = check_sync "active" state (failed State.already_active) in
  let%lwt () = check_records "nothing is replaced" ["one"; "two"] in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt state = new_state db in
  old_pds.during_download <-
    (fun () ->
      let%lwt () = Lwt_unix.sleep 0.1 in
      let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
      Lwt.return_unit ) ;
  let%lwt _ =
    check_sync "deleted" state
      (failed
         "Your account was deleted from this PDS during the migration. Please \
          start over." )
  in
  check (list string) "nothing is left" [] (database_files ()) ;
  Lwt.return_unit

let test_choose db old_pds client =
  let check_sync ?downloads name =
    check_sync ?downloads name old_pds client db
  in
  let%lwt state = new_state db in
  let%lwt head, _ = commit () in
  let head = Cid.to_string head in
  let ask = show_local_repo (Ask {here= 5; there= 1; head}) in
  let%lwt state =
    check_sync "far fewer records" ~downloads:1 state ("undecided " ^ ask)
  in
  let all = ["five"; "four"; "one"; "three"; "two"] in
  let%lwt () = check_records "nothing is replaced yet" all in
  let keep = {state with local_repo= Keep {head}} in
  let%lwt kept =
    check_sync "keeps the one here" keep
      ("unchanged " ^ show_local_repo keep.local_repo)
  in
  check (option string) "that's the one to go on with" (Some head) kept.head ;
  let%lwt () = check_records "still there" all in
  let%lwt state =
    check_sync "takes the other one" ~downloads:1
      {state with local_repo= Replace}
      imported
  in
  let%lwt () = check_records "replaced" ["five"] in
  let%lwt _ = check_sync "chose the one that's gone" keep "kept copy gone" in
  (* it has been replaced already, so there's nothing left to ask *)
  let%lwt _ = check_sync "goes on" state unchanged in
  Lwt.return_unit

let test_half_the_records db old_pds client =
  let%lwt state = new_state db in
  let%lwt _ =
    check_sync "doesn't ask" ~downloads:1 old_pds client db state imported
  in
  Lwt.return_unit

(* the last step of a move waits for another browser's import, or the other way
   around. it never happens in between *)
let test_activate_during_import db old_pds client =
  let activate prepare =
    Api.Server.ActivateAccount.activate_if ~is_confirmed:true ~did db ~prepare
  in
  let is_active () =
    let%lwt {deactivated_at; _} = actor db in
    Lwt.return (deactivated_at = None)
  in
  let%lwt refused = activate (fun () -> Lwt.return_error "refused") in
  check (result unit string) "refused" (Error "refused") refused ;
  let%lwt active = is_active () in
  check bool "still inactive" false active ;
  let%lwt state = new_state db in
  let importing, import_started = Lwt.wait () in
  let import =
    old_pds.during_download <-
      (fun () ->
        Lwt.wakeup_later import_started () ;
        Lwt.return_unit ) ;
    check_sync "too late" ~downloads:1 old_pds client db state
      ("Failed to import repository: " ^ State.already_active)
  in
  let%lwt activated =
    activate (fun () ->
        let%lwt () = importing in
        (* enough for the import to get to where it has to wait *)
        let%lwt () = Lwt_unix.sleep 0.3 in
        Lwt.return_ok () )
  in
  check (result unit string) "activated" (Ok ()) activated ;
  let%lwt _ = import in
  check_records "nothing is replaced" ["one"; "two"]

let events_since db seq =
  let%lwt events = Data_store.list_firehose_since db ~since:seq ~limit:100 in
  Lwt.return events

let latest_seq = Sequencer.DB.latest_seq

(* a repo is signed with the key of the PDS it was last changed on *)
let test_activate db old_pds client =
  let activate () =
    let%lwt seq = latest_seq db in
    let%lwt result = activate_account db in
    check bool "activated" true (Result.is_ok result) ;
    events_since db seq
  in
  let types = List.map (fun ({t; _} : Data_store.Types.firehose_event) -> t) in
  let is_signed_here () =
    let%lwt {key; _} = Repository.load did in
    let%lwt _, commit = commit () in
    Lwt.return
      (Repository.verify_commit_signature commit
         ~public_key:(Kleidos.derive_pubkey key) )
  in
  let%lwt state = new_state db in
  let%lwt _ = sync old_pds client db state in
  let%lwt signed_here = is_signed_here () in
  check bool "signed with the other key" false signed_here ;
  let%lwt _, imported = commit () in
  let%lwt events = activate () in
  check (list string) "tells relays about the new commit"
    ["#account"; "#identity"; "#sync"]
    (types events) ;
  let%lwt signed_here = is_signed_here () in
  check bool "signed again" true signed_here ;
  let%lwt head, renewed = commit () in
  check bool "has a newer rev" true (renewed.rev > imported.rev) ;
  check string "has the same records"
    (Cid.to_string imported.data)
    (Cid.to_string renewed.data) ;
  let sync_event =
    (List.nth events 2).data |> Sequencer.Parse.parse_sync |> Result.get_ok
  in
  let%lwt roots, _ = Car.read_car_stream (Lwt_seq.return sync_event.blocks) in
  check (list string) "is what relays get"
    [Cid.to_string head]
    (List.map Cid.to_string roots) ;
  let%lwt () = check_records "after that" ["three"; "two"] in
  let%lwt events = activate () in
  check (list string) "active already" ["#account"] (types events) ;
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt events = activate () in
  check (list string) "active again"
    ["#account"; "#identity"; "#sync"]
    (types events) ;
  let%lwt () = write [create "four"] in
  check_records "can be written to" ["four"; "three"; "two"]

let exec sql conn =
  let module C = (val conn : Caqti_lwt.CONNECTION) in
  C.exec Caqti_request.Infix.(Caqti_type.(unit ->. unit) ~oneshot:true sql) ()

(* the server can stop, or its disk can be full, at any point of it *)
let test_interrupted_activation db old_pds client =
  let sql sql = Util.Sqlite.use_pool db (exec sql) in
  let is_active () =
    let%lwt {deactivated_at; _} = actor db in
    Lwt.return (deactivated_at = None)
  in
  let events f =
    let%lwt seq = latest_seq db in
    let%lwt () = f () in
    let%lwt events = events_since db seq in
    Lwt.return
      (List.map (fun ({t; _} : Data_store.Types.firehose_event) -> t) events)
  in
  let%lwt state = new_state db in
  let%lwt _ = sync old_pds client db state in
  let%lwt () =
    sql
      "CREATE TRIGGER full_disk BEFORE INSERT ON firehose WHEN NEW.t = \
       '#identity' BEGIN SELECT RAISE(ABORT, 'disk full'); END"
  in
  let%lwt failed =
    try%lwt
      let%lwt _ = activate_account db in
      Lwt.return_false
    with _ -> Lwt.return_true
  in
  let%lwt () = sql "DROP TRIGGER full_disk" in
  check bool "fails" true failed ;
  let%lwt active = is_active () in
  check bool "isn't active if consumers can't be told" false active ;
  let%lwt told =
    events (fun () -> Sequencer.activate_account db ~did ~is_new:true)
  in
  check (list string) "tells them" ["#account"; "#identity"] told ;
  let%lwt active = is_active () in
  check bool "is active" true active ;
  let renew () = Api.Server.ActivateAccount.renew_if_moved ~did db in
  let%lwt told = events renew in
  check (list string) "signs the repo later" ["#sync"] told ;
  let%lwt told = events renew in
  check (list string) "only once" [] told ;
  Lwt.return_unit

(* nothing has been copied yet *)
let test_activate_empty db =
  let%lwt () = create_actor db in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt result = activate_account db in
  check bool "refused" true (Result.is_error result) ;
  let%lwt {deactivated_at; _} = actor db in
  check bool "active" false (deactivated_at = None) ;
  Lwt.return_unit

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
  (* the rules for signing up here *)
  let%lwt () = check_handle "too short" ("ab." ^ Env.hostname) handle in
  let%lwt () = check_handle "too many parts" ("a.bcd." ^ Env.hostname) handle in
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

let gets_in db token =
  let%lwt response =
    Api.Server.GetSession.handler
      ( { req=
            Dream.request ~method_:`GET
              ~target:"/xrpc/com.atproto.server.getSession"
              ~headers:[("Authorization", "Bearer " ^ token)]
              ""
        ; db }
        : Xrpc.init )
  in
  Lwt.return (Dream.status response = `OK)

let test_login db =
  let%lwt () = create_actor db in
  let other = "did:example:accountmoveother" in
  let%lwt () =
    create_actor db ~did:other ~handle:"taken.invalid"
      ~email:"other@example.invalid"
  in
  let update ?password ?in_use name email =
    let new_password_hash =
      Option.map
        (fun password -> Bcrypt.hash password |> Bcrypt.string_of_hash)
        password
    in
    let%lwt {password_updated; email_in_use} =
      Ops.update_login ~did ~email ~new_password_hash db
    in
    check bool (name ^ ": new password") (password <> None) password_updated ;
    check (option string) (name ^ ": address in use") in_use email_in_use ;
    Lwt.return_unit
  in
  let check_login name ~email ~password =
    let%lwt {email= stored; _} = actor db in
    check string (name ^ ": email") email stored ;
    let%lwt login = Data_store.try_login ~id:did ~password db in
    check bool (name ^ ": password") true (Option.is_some login) ;
    Lwt.return_unit
  in
  let%lwt () = Data_store.confirm_email ~did db in
  let access, _ = Jwt.generate_jwt did in
  let%lwt () = update "unchanged" (String.uppercase_ascii email) in
  let%lwt works = gets_in db access in
  check bool "nobody is signed in anymore" false works ;
  let%lwt () = check_login "unchanged" ~email ~password:"test-only" in
  let%lwt {email_confirmed_at; _} = actor db in
  check bool "still confirmed" true (Option.is_some email_confirmed_at) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun unusable ->
        let%lwt () = update unusable unusable in
        check_login unusable ~email ~password:"test-only" )
      [ did ^ "@" ^ Env.hostname
      ; ""
      ; "Someone <someone@example.invalid>"
      ; "a@example.invalid, b@example.invalid" ]
  in
  let%lwt () =
    update "in use" ~password:"changed" ~in_use:"other@example.invalid"
      "Other@example.invalid"
  in
  (* not the one from before *)
  let%lwt () =
    check_login "in use" ~email:(Ops.no_email ~did) ~password:"changed"
  in
  let%lwt () = update "both" ~password:"again" "New@example.invalid" in
  let%lwt () =
    check_login "both" ~email:"new@example.invalid" ~password:"again"
  in
  let%lwt _ = Api.Server.DeleteAccount.delete_account ~did:other db in
  Lwt.return_unit

(* continuing with an account that's here, but isn't active *)

let execute db sql =
  Util.Sqlite.use_pool db (fun conn -> Migrations.execute_raw conn sql)

let count db table =
  Util.Sqlite.use_pool db (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.find
        Caqti_request.Infix.(
          Caqti_type.(string ->! int)
            ~oneshot:true
            ("SELECT count(*) FROM " ^ table) )
        did )

(* what can be signed in with, and who is signed in *)
let logins =
  [ ("passkeys", "passkeys WHERE did = ?")
  ; ("passkey challenges", "passkey_challenges WHERE did = ?")
  ; ("security keys", "security_keys WHERE did = ?")
  ; ("backup codes", "backup_codes WHERE did = ?")
  ; ("TOTP", "actors WHERE did = ? AND totp_secret IS NOT NULL")
  ; ("verified TOTP", "actors WHERE did = ? AND totp_verified_at IS NOT NULL")
  ; ("codes by email", "actors WHERE did = ? AND email_2fa_enabled = 1")
  ; ("confirmed", "actors WHERE did = ? AND email_confirmed_at IS NOT NULL")
  ; ("another address", "actors WHERE did = ? AND pending_email IS NOT NULL") ]

let sessions =
  [ ("apps", "oauth_tokens WHERE did = ?")
  ; ("apps being signed in", "oauth_codes WHERE authorized_by = ?")
  ; ("people being signed in", "pending_2fa WHERE did = ?")
  ; ("codes", "email_codes WHERE did = ?") ]

let add_logins db =
  let expires_at = Util.Time.(now_ms () + hour) in
  Printf.sprintf
    {|INSERT INTO passkeys (did, credential_id, public_key, created_at)
        VALUES ('%s', 'credential', x'00', 1);
      INSERT OR REPLACE INTO passkey_challenges
          (challenge, did, challenge_type, expires_at, created_at)
        VALUES ('challenge', '%s', 'register', %d, 1);
      INSERT INTO security_keys (did, secret, created_at) VALUES ('%s', x'00', 1);
      INSERT INTO backup_codes (did, code_hash, created_at) VALUES ('%s', 'hash', 1);
      UPDATE actors SET totp_secret = 'secret', totp_verified_at = 1,
        email_2fa_enabled = 1, email_confirmed_at = 1,
        pending_email = 'pending@example.invalid'
        WHERE did = '%s';
      INSERT OR IGNORE INTO oauth_requests
          (request_id, client_id, request_data, expires_at, created_at)
        VALUES ('request', 'client', '{}', %d, 1);
      INSERT INTO oauth_codes
          (code, request_id, authorized_by, authorized_at, expires_at)
        VALUES ('code', 'request', '%s', 1, %d);
      INSERT INTO oauth_tokens
          (refresh_token, client_id, did, dpop_jkt, scope, created_at,
            last_refreshed_at, session_expires_at, expires_at)
        VALUES ('token', 'client', '%s', 'jkt', 'atproto', 1, 1, %d, %d);
      INSERT INTO pending_2fa
          (session_token, did, password_verified_at, expires_at, created_at)
        VALUES ('pending', '%s', 1, %d, 1);
      INSERT INTO email_codes (did, purpose, code, expires_at)
        VALUES ('%s', 'delete_account', 'delete', %d);|}
    did did expires_at did did did expires_at did expires_at did expires_at
    expires_at did expires_at did expires_at
  |> execute db

let check_counts name db expected tables =
  Lwt_list.iter_s
    (fun (what, table) ->
      let%lwt found = count db table in
      check int (name ^ ": " ^ what) expected found ;
      Lwt.return_unit )
    tables

let logs_in db password =
  Data_store.try_login ~id:did ~password db |> Lwt.map Option.is_some

let check_password name db password expected =
  let%lwt found = logs_in db password in
  check bool (name ^ ": password " ^ password) expected found ;
  Lwt.return_unit

let continue_account ?(password = "from the old PDS") ?(handle = handle)
    ?(email = "new@example.invalid") ?has_lived_here db =
  let has_lived_here =
    Option.map (fun answer _ _ -> answer ()) has_lived_here
  in
  Ops.continue_account ?has_lived_here ~did ~handle ~email ~password db
  |> Lwt_result.map
       (fun ({handle; new_password_hash; renewed} : Ops.continued) ->
         (handle, new_password_hash, renewed) )

let continued = function Ok result -> result | Error e -> fail e

let refused = function Ok _ -> fail "expected an error" | Error e -> e

let yes () = Lwt.return_ok true

let no () = Lwt.return_ok false

let unneeded () = fail "didn't have to look this up"

(* an account that isn't active, with a record, a file, and people signed in *)
let with_signed_in f db =
  let%lwt () = create_account db in
  let%lwt () = write [create "one"] in
  let%lwt us = User_store.connect did in
  let blob = Bytes.of_string "a file" in
  let%lwt _ =
    User_store.put_blob us (Cid.create Raw blob) "application/octet-stream" blob
  in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = add_logins db in
  let%lwt () = check_counts "before" db 1 (logins @ sessions) in
  let access, _ = Jwt.generate_jwt did in
  let%lwt works = gets_in db access in
  check bool "signed in" true works ;
  let%lwt () = f db in
  let%lwt works = gets_in db access in
  check bool "not signed in anymore" false works ;
  let%lwt () = check_counts "nobody else either" db 0 sessions in
  let access, _ = Jwt.generate_jwt did in
  let%lwt works = gets_in db access in
  check bool "can sign in again" true works ;
  Lwt.return_unit

let count_blobs () =
  let%lwt us = User_store.connect did in
  User_store.count_blobs us

let test_same_password db =
  let%lwt before = actor db in
  let%lwt result =
    continue_account db ~password:"test-only" ~handle:"New.invalid"
      ~has_lived_here:unneeded
  in
  check bool "keeps its password" true
    (continued result = ("new.invalid", None, None)) ;
  let%lwt after = actor db in
  check bool "is the same" true
    ( after
    = {before with sessions_since= after.sessions_since; handle= "new.invalid"}
    ) ;
  let%lwt () = check_password "still" db "test-only" true in
  let%lwt () = check_counts "still" db 1 logins in
  check_records "still" ["one"]

let test_lived_here db =
  let%lwt before = actor db in
  let%lwt state = new_state db in
  let%lwt result = continue_account db ~has_lived_here:yes in
  let _, new_password_hash, renewed = continued result in
  let password_hash = Option.get new_password_hash in
  check bool "remembers the new password" true
    (Bcrypt.hash_of_string password_hash |> Bcrypt.verify "from the old PDS") ;
  let%lwt after = actor db in
  check bool "is the same" true
    ( after
    = { before with
        sessions_since= after.sessions_since
      ; deactivated_at= after.deactivated_at
      ; password_hash= after.password_hash
      ; email= "new@example.invalid"
      ; email_confirmed_at= None
      ; pending_email= None
      ; email_2fa_enabled= 0
      ; totp_secret= None
      ; totp_verified_at= None } ) ;
  check bool "says since when it isn't active" true
    ( renewed
    = Some
        { before= Option.get before.deactivated_at
        ; now= Option.get after.deactivated_at } ) ;
  let%lwt () = check_password "from before" db "test-only" false in
  (* the account's identity isn't here yet *)
  let%lwt () = check_password "too early" db "from the old PDS" false in
  let%lwt () = check_counts "gone" db 0 logins in
  let%lwt () = check_records "still there" ["one"] in
  let%lwt blobs = count_blobs () in
  check int "files" 1 blobs ;
  (* another page that was in the middle of a move *)
  let%lwt other = State.check_unfinished state db in
  check bool "has to start over" true (Result.is_error other) ;
  (* the end of the move, which replaces everything once more *)
  let%lwt () = add_logins db in
  let%lwt {password_updated; email_in_use} =
    Ops.update_login ~did ~email:"new@example.invalid" ~new_password_hash db
  in
  check bool "has a new password" true (password_updated && email_in_use = None) ;
  let%lwt () = check_password "now" db "from the old PDS" true in
  check_counts "at the end" db 0
    (List.filter (fun (what, _) -> what <> "confirmed") logins)

let test_never_lived_here db =
  let%lwt before = actor db in
  let%lwt () = Data_store.put_preferences ~did ~prefs:(`List [`Null]) db in
  let%lwt _ = Data_store.reserve_key ~did ~purpose:Signing db in
  let%lwt result =
    continue_account db ~handle:"New.invalid" ~has_lived_here:no
  in
  let new_handle, new_password_hash, renewed = continued result in
  check bool "nothing is left of what was copied" true (renewed = None) ;
  check string "handle" "new.invalid" new_handle ;
  check bool "the new password is saved at the end too" true
    (Option.is_some new_password_hash) ;
  let%lwt after = actor db in
  check (list string) "a new account"
    ["new.invalid"; "new@example.invalid"; "[]"]
    [after.handle; after.email; Yojson.Safe.to_string after.preferences] ;
  check bool "with its own keys" true
    ( after.signing_key <> before.signing_key
    && after.kem_key <> before.kem_key
    && Option.is_some after.kem_key ) ;
  check bool "that isn't active" true (Option.is_some after.deactivated_at) ;
  let%lwt () = check_password "from before" db "test-only" false in
  let%lwt () = check_password "new" db "from the old PDS" true in
  let%lwt () = check_counts "gone" db 0 logins in
  let%lwt is_confirmed = Data_store.is_identity_confirmed ~did db in
  check bool "nobody has seen its identity here" false is_confirmed ;
  check bool "the data is gone" false (Sys.file_exists database) ;
  check bool "files too" false
    (Sys.file_exists (Util.Constants.user_blobs_location did)) ;
  (* the page goes on like with an account that it has just created *)
  let%lwt state = new_state db in
  let%lwt found = Ops.check_unfinished state db in
  check bool "the move can go on" true (Result.is_ok found) ;
  Lwt.return_unit

let another_browser =
  "Your account is also being migrated in another tab or browser. Close this \
   page everywhere else and try again."

(* who has lived here is found out in between *)
let test_continue_meanwhile db =
  let%lwt () = create_account db in
  let%lwt () = write [create "one"] in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = add_logins db in
  let nothing_happened name =
    let%lwt () = check_password name db "test-only" true in
    let%lwt () = check_counts name db 1 (logins @ sessions) in
    check_records name ["one"]
  in
  let continue_while what_happens =
    Lwt_list.map_s
      (fun answer ->
        let has_lived_here () =
          let%lwt () = what_happens () in
          Lwt.return answer
        in
        continue_account db ~has_lived_here |> Lwt.map refused )
      [Ok true; Ok false]
    |> Lwt.map (List.sort_uniq compare)
  in
  let%lwt error =
    continue_account db ~has_lived_here:(fun () -> Lwt.return_error "later")
  in
  check string "can't be looked up" "later" (refused error) ;
  let%lwt () = nothing_happened "can't be looked up" in
  let%lwt errors =
    continue_while (fun () ->
        let%lwt () = Lwt_unix.sleep 0.002 in
        Data_store.deactivate_actor did db )
  in
  check (list string) "another browser" [another_browser] errors ;
  let%lwt () = nothing_happened "another browser" in
  let%lwt errors =
    continue_while (fun () -> Data_store.activate_actor did db)
  in
  check (list string) "finished in another browser" [State.already_active]
    errors ;
  let%lwt () = nothing_happened "finished in another browser" in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt errors = continue_while (fun () -> Data_store.delete_actor did db) in
  check (list string) "deleted" [State.not_here] errors ;
  Lwt.return_unit

(* several at once, like from two tabs *)
let test_continue_at_once db =
  let%lwt () = create_account db in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt results =
    List.map
      (fun answer -> continue_account db ~has_lived_here:answer)
      [yes; no; yes; no]
    |> Lwt.all
  in
  (* one that starts after another one is done can also go on *)
  let went_on, others = List.partition Result.is_ok results in
  check bool "one goes on" true (went_on <> []) ;
  List.iter
    (fun result ->
      check string "the others say why" another_browser (refused result) )
    others ;
  let%lwt {deactivated_at; email; _} = actor db in
  check bool "it can be moved" true
    (Option.is_some deactivated_at && email = "new@example.invalid") ;
  check_password "it doesn't have the old login" db "test-only" false

let test_continue_email db =
  let other = "did:example:accountmoveother" in
  let%lwt () =
    create_actor db ~did:other ~handle:"taken.invalid"
      ~email:"other@example.invalid"
  in
  let no_email = Ops.no_email ~did in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, email, expected) ->
        Lwt_list.iter_s
          (fun has_lived_here ->
            let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
            let%lwt () = create_account db in
            let%lwt () = Data_store.deactivate_actor did db in
            let%lwt result = continue_account db ~email ~has_lived_here in
            let _ = continued result in
            let%lwt {email= stored; _} = actor db in
            check string name expected stored ;
            Lwt.return_unit )
          [yes; no] )
      [ ("of someone else", "Other@example.invalid", no_email)
      ; ("not told", no_email, no_email)
      ; ("not an address", "<script>", no_email)
      ; ("the same", String.uppercase_ascii email, email)
      ; ("a new one", "New@example.invalid", "new@example.invalid") ]
  in
  let%lwt _ = Api.Server.DeleteAccount.delete_account ~did:other db in
  Lwt.return_unit

(* the account's keys are only published by moving it here *)
let test_has_lived_here db =
  let%lwt () = create_actor db in
  let ask ?(did = did) () =
    let%lwt actor = actor db in
    let actor : Data_store.Types.actor = {actor with did} in
    Ops.has_lived_here actor db
  in
  let check_answer name expected found =
    check (result bool string) name expected found
  in
  let%lwt found = ask () in
  check_answer "created here, or before this was known" (Ok true) found ;
  let%lwt () = Data_store.delete_actor did db in
  let%lwt _ =
    Data_store.create_migrating_actor ~did ~handle ~email ~password:"test-only"
      db
  in
  let%lwt found = ask () in
  check_answer "on its way" (Ok false) found ;
  let activate ?is_confirmed () =
    let%lwt _ = Api.Server.CreateAccount.create_repo did in
    let%lwt result =
      Api.Server.ActivateAccount.activate_account ?is_confirmed ~did db
    in
    check bool "activated" true (result = Ok ()) ;
    Lwt.return_unit
  in
  let%lwt () = activate () in
  let%lwt found = ask () in
  check_answer "active without having looked" (Ok false) found ;
  let%lwt () = activate ~is_confirmed:true () in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt found = ask () in
  check_answer "was here" (Ok true) found ;
  let%lwt found = ask ~did:"did:web:nobody.invalid" () in
  check_answer "isn't here" (Ok false) found ;
  Lwt.return_unit

(* an account that another tool made and activated here, before its identity points here *)
let test_activated_early db =
  let did = "did:plc:activatedearlytest" in
  let handle = "early.invalid" and email = "early@example.invalid" in
  let key, public_key = Kleidos.K256.generate_keypair () in
  let old_key : Kleidos.key = (key, (module Kleidos.K256)) in
  let multikey =
    let did_key = Kleidos.K256.pubkey_to_did_key public_key in
    String.sub did_key 8 (String.length did_key - 8)
  in
  `Assoc
    [ ("id", `String did)
    ; ( "verificationMethod"
      , `List
          [ `Assoc
              [ ("id", `String (did ^ "#atproto"))
              ; ("type", `String "Multikey")
              ; ("controller", `String did)
              ; ("publicKeyMultibase", `String multikey) ] ] ) ]
  |> Id_resolver.Did.Document.of_yojson |> Result.get_ok
  |> Ttl_cache.String_cache.set Id_resolver.Did.cache did ;
  let ask_directory = Ops.has_lived_here ~endpoint:"http://127.0.0.1:1" in
  let start ?(signing_key = old_key) ?(has_lived_here = unneeded)
      ?(ask = fun _ _ -> has_lived_here ()) () =
    let service_auth_token =
      Jwt.generate_service_jwt ~did ~aud:Env.did
        ~lxm:"com.atproto.server.createAccount" ~signing_key
    in
    let%lwt result =
      Ops.create_account ~has_lived_here:ask ~email ~handle
        ~password:"from the old PDS" ~did ~service_auth_token db
    in
    let%lwt actor = Data_store.get_actor_by_identifier did db in
    let is_active =
      Option.map
        (fun (actor : Data_store.Types.actor) -> actor.deactivated_at = None)
        actor
    in
    let result =
      match result with
      | Ok _ ->
          "created"
      | Error e when String.starts_with ~prefix:"RESUMABLE" e ->
          "goes on"
      | Error e ->
          e
    in
    Lwt.return (result, is_active)
  in
  let check name expected found =
    check (pair string (option bool)) name expected found
  in
  Lwt.finalize
    (fun () ->
      let%lwt _ =
        Data_store.create_migrating_actor ~did ~handle ~email
          ~password:"somebody's" db
      in
      let%lwt found = start () in
      check "isn't active yet" ("goes on", Some false) found ;
      let%lwt () = Data_store.activate_actor did db in
      let%lwt found =
        start ~has_lived_here:(fun () -> Lwt.return_error "no answer") ()
      in
      check "nobody knows" ("no answer", Some true) found ;
      let in_use =
        ( "Your account from before is still active on this PDS. Sign in, \
           deactivate it on your account page, and start the migration again."
        , Some true )
      in
      let%lwt found = start ~has_lived_here:yes () in
      check "is in use" in_use found ;
      let%lwt found = start ~ask:ask_directory () in
      check "the directory doesn't answer"
        ( "Failed to look up your account in the PLC directory. Try again in a \
           few minutes."
        , Some true )
        found ;
      (* the operation that moved it here can have been undone, or not everyone knows
         it yet *)
      let confirm identity_confirmed =
        Data_store.Queries.set_identity_confirmed ~did ~identity_confirmed
        |> Util.Sqlite.use_pool db
      in
      let%lwt () = confirm true in
      let%lwt found = start ~ask:ask_directory () in
      check "its identity was here" in_use found ;
      let%lwt () = Data_store.deactivate_actor did db in
      let%lwt actor = Data_store.get_actor_by_identifier did db in
      let%lwt found = ask_directory (Option.get actor) db in
      Alcotest.(check (result bool string))
        "also if it isn't active" (Ok true) found ;
      let%lwt () = Data_store.activate_actor did db in
      let%lwt () = confirm false in
      let other, _ = Kleidos.K256.generate_keypair () in
      let%lwt found =
        start ~signing_key:(other, (module Kleidos.K256)) ~has_lived_here:no ()
      in
      check "somebody else"
        ( "Failed to verify that this account is yours. Try again in a moment."
        , Some true )
        found ;
      let%lwt found = start ~has_lived_here:no () in
      check "never was here" ("goes on", Some false) found ;
      Lwt.return_unit )
    (fun () ->
      let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
      Lwt.return_unit )

(* the directory only has something about a did:plc. others can have pointed here since *)
let test_activated_early_web db =
  let%lwt () = create_account db in
  let%lwt actor = actor db in
  let ask ?(did = did) has_lived_here =
    Ops.was_activated_early
      ~has_lived_here:(fun _ _ -> has_lived_here ())
      {actor with did} db
  in
  let%lwt found = ask unneeded in
  check (result bool string) "isn't looked up" (Ok false) found ;
  let%lwt found = ask ~did:"did:plc:someone" no in
  check (result bool string) "is looked up" (Ok true) found ;
  Lwt.return_unit

(* nobody has to know which spaces there are if this server doesn't have any. the old PDS isn't
   there in this test *)
let test_unknown_spaces db =
  let module Spaces = Api.Account_.Migrate.Spaces in
  let%lwt () = create_account db in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt state = new_state db in
  let client = Hermes.make_client ~service:"http://127.0.0.1:1" () in
  let copy ?(is_last = false) (state : State.t) =
    let%lwt {outcome; spaces; _} =
      Spaces.copy ~address:"" ~is_last state client db
    in
    Lwt.return (outcome, {state with spaces})
  in
  let%lwt outcome, state = copy state in
  check bool "has a reason" true (state.spaces.unlisted <> None) ;
  if Env.spaces_enabled then (
    check bool "stops" true (outcome = Not_listed && state.spaces.step = Blocked) ;
    Lwt.return_unit )
  else (
    check bool "goes on" true
      (outcome = All_copied && state.spaces.step = Copied) ;
    let%lwt outcome, state = copy state ~is_last:true in
    check bool "in the end too" true (outcome = All_copied) ;
    let%lwt {is_complete; notices; _} = Spaces.summarize state client db in
    check
      (pair bool (list string))
      "only says so"
      ( true
      , [ "Failed to check whether your account has spaces on your old PDS. \
           Spaces are where some apps keep what you post for certain people \
           instead of everyone. If you've never used an app with spaces, \
           nothing of yours is in one. If your account has spaces, they aren't \
           here, because this PDS doesn't have them turned on." ] )
      (is_complete, notices) ;
    (* some of them are known from when this server had spaces *)
    let uri = "at:space/" ^ did ^ "/com.example.forum/one" in
    let%lwt store = User_store.connect did in
    let%lwt () =
      Space.Store.transact store (fun {conn; _} ->
          Space.Moving.put_listed conn
            ~move:(Spaces.current_move state)
            ~now:1
            [{uri; repo= No_repo; space_rev= None}] )
    in
    let state =
      {state with spaces= {state.spaces with step= To_list; unlisted= None}}
    in
    let%lwt outcome, state = copy state in
    check bool "has to be asked" true
      ( outcome = Some_failed
      && state.spaces.step = Blocked
      && state.spaces.unlisted = None ) ;
    let%lwt {groups; _} = Spaces.describe_problems state db in
    check (list string) "says why" [Spaces.spaces_off]
      (List.map
         (fun ({reason; _} : Frontend.MigratePage.space_group) -> reason)
         groups ) ;
    let%lwt spaces = Spaces.accept_problems state db |> Lwt.map Result.get_ok in
    let%lwt outcome, state = copy {state with spaces} ~is_last:true in
    check bool "went on" true (outcome = All_copied) ;
    let%lwt {is_complete; notices; _} = Spaces.summarize state client db in
    check
      (pair bool (list string))
      "names it"
      ( false
      , ["1 space wasn't fully copied from your old PDS: com.example.forum/one."]
      )
      (is_complete, notices) ;
    Lwt.return_unit )

(* so nobody waits for them either *)
let test_no_wait_for_spaces db =
  let module Spaces = Api.Account_.Migrate.Spaces in
  if Env.spaces_enabled then Lwt.return_unit
  else
    let%lwt () = create_account db in
    let%lwt () = Data_store.deactivate_actor did db in
    let%lwt state = new_state db in
    let limit = !Spaces.max_listing_duration_if_off in
    Spaces.max_listing_duration_if_off := 0.3 ;
    Lwt.finalize
      (fun () ->
        Lwt_list.iter_s
          (fun (why, answer) ->
            let asked = ref 0 in
            with_server
              (fun _conn _req _body -> incr asked ; answer ())
              (fun client ->
                let started = Unix.gettimeofday () in
                let copy ?(is_last = false) why (state : State.t) =
                  let%lwt {outcome; spaces; _} =
                    Spaces.copy ~address:"" ~is_last state client db
                  in
                  check bool why true
                    ( outcome = All_copied && spaces.step = Copied
                    && spaces.wait_until = 0 ) ;
                  Lwt.return {state with spaces}
                in
                let%lwt state = copy why state in
                let%lwt state =
                  copy (why ^ ", in the end") state ~is_last:true
                in
                let%lwt {is_complete; notices; _} =
                  Spaces.summarize state client db
                in
                check bool "complete" true is_complete ;
                check int "says so" 1 (List.length notices) ;
                (* the last one can still be on its way *)
                check bool (why ^ ": only asked twice") true (!asked <= 2) ;
                check bool "takes no time" true
                  (Unix.gettimeofday () -. started < 10.) ;
                Lwt.return_unit ) )
          [ ( "too many requests"
            , fun () ->
                Cohttp_lwt_unix.Server.respond_string ~status:`Too_many_requests
                  ~headers:(Cohttp.Header.init_with "retry-after" "3000")
                  ~body:"" () )
          ; ( "an error"
            , fun () ->
                Cohttp_lwt_unix.Server.respond_string ~status:`Bad_gateway
                  ~body:"" () )
          ; ( "no answer"
            , fun () ->
                let%lwt () = Lwt_unix.sleep 20. in
                Cohttp_lwt_unix.Server.respond_string ~status:`OK ~body:"" () )
          ] )
      (fun () ->
        Spaces.max_listing_duration_if_off := limit ;
        Lwt.return_unit )

(* tokens only know the second that they're from *)
let test_end_sessions db =
  let%lwt () = create_actor db in
  let%lwt {sessions_since= before; _} = actor db in
  (* the ones that are made while it isn't over yet *)
  let tokens = ref [] in
  let is_done = ref false in
  let rec make_tokens () =
    if !is_done then Lwt.return_unit
    else
      let%lwt {sessions_since; _} = actor db in
      let access, _ = Jwt.generate_jwt did in
      (* once that second has begun, new ones work *)
      let is_early = Util.Time.now_s () < sessions_since / 1000 in
      let%lwt works = gets_in db access in
      if sessions_since <> before && is_early then (
        check bool "doesn't work from the start" false works ;
        tokens := access :: !tokens ) ;
      let%lwt () = Lwt_unix.sleep 0.05 in
      make_tokens ()
  in
  let making = make_tokens () in
  let started = Unix.gettimeofday () in
  let%lwt () = Data_store.end_sessions ~did db in
  is_done := true ;
  let took = Unix.gettimeofday () -. started in
  let%lwt () = making in
  check bool "takes long enough" true (took > 0.45) ;
  let%lwt {sessions_since; _} = actor db in
  let access, refresh = Jwt.generate_jwt did in
  check bool "is over" true
    (sessions_since / 1000 <= Util.Time.now_s () && refresh <> "") ;
  let%lwt works = gets_in db access in
  check bool "a new one works at once" true works ;
  check bool "made some" true (!tokens <> []) ;
  Lwt_list.iter_s
    (fun token ->
      let%lwt works = gets_in db token in
      check bool "none works" false works ;
      Lwt.return_unit )
    !tokens

(* deleting an account removes its database, which mustn't be used after that *)
let test_deleted_account db =
  let%lwt () = create_account db in
  let%lwt () = write [create "one"] in
  let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
  check (list string) "nothing is left" [] (database_files ()) ;
  let%lwt () = create_account db in
  let%lwt () = check_records "starts empty" [] in
  let%lwt () = write [create "two"] in
  (* as after a restart *)
  let%lwt () = User_store.with_closed did Lwt.return in
  check_records "is saved" ["two"]

(* writes that are waiting or being saved when an account is deleted *)
let test_deleted_during_writes db =
  let%lwt () = create_account db in
  let writes =
    List.init 10 (fun i ->
        let rkeys = List.init 20 (Printf.sprintf "%d-%d" i) in
        try%lwt write (List.map create rkeys) with _ -> Lwt.return_unit )
  in
  let%lwt () = Lwt.pause () in
  let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
  let%lwt () = Lwt.join writes in
  check (list string) "nothing is left" [] (database_files ()) ;
  let%lwt () = create_account db in
  let%lwt () = check_records "starts empty" [] in
  let%lwt () = write [create "one"] in
  check_records "can be written to" ["one"]

(* requests that wait for the database when it's closed get an answer right away,
   also if they only ask for more after that *)
let test_deleted_during_reads db =
  let%lwt () = create_account db in
  let%lwt () = write [create "one"] in
  let%lwt {db= us; _} = Repository.load did in
  let busy, finish = Lwt.wait () in
  let answered = ref 0 in
  let slow = Util.Sqlite.use_pool us.db (fun _ -> Lwt.map Result.ok busy) in
  let read () =
    let%lwt () =
      Lwt_list.iter_s
        (fun _ ->
          try%lwt User_store.count_records us |> Lwt.map ignore
          with _ -> Lwt.return_unit )
        [1; 2; 3; 4; 5]
    in
    incr answered ; Lwt.return_unit
  in
  let reads = List.init 20 (fun _ -> read ()) in
  let deleted = Api.Server.DeleteAccount.delete_account ~did db in
  let%lwt () = Lwt_unix.sleep 0.1 in
  let late = List.init 20 (fun _ -> read ()) in
  Lwt.wakeup_later finish () ;
  let%lwt () = slow in
  let%lwt _ = deleted in
  let%lwt () = Lwt.pick [Lwt.join (reads @ late); Lwt_unix.sleep 5.] in
  check int "answered" 40 !answered ;
  check (list string) "nothing is left" [] (database_files ()) ;
  Lwt.return_unit

(* a download of the repo has its own connection, which can stay open for longer than
   the account is there *)
let test_deleted_during_download db =
  let count (store : User_store.t) =
    let%lwt cids = User_store.get_all_record_cids store in
    Lwt.return (List.length cids)
  in
  let%lwt () = create_account db in
  let%lwt () = write [create "one"; create "two"] in
  let%lwt old, close_old = User_store.open_reader did in
  let%lwt n = count old in
  check int "before" 2 n ;
  let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
  check (list string) "nothing is left" [] (database_files ()) ;
  let%lwt n = count old in
  check int "can be finished" 2 n ;
  let%lwt () = create_account db in
  let%lwt () = write [create "three"] in
  let%lwt current, close_current = User_store.open_reader did in
  let%lwt n = count current in
  check int "reads from the new one" 1 n ;
  let%lwt () = close_old () in
  let%lwt () = write [create "four"] in
  let%lwt n = count current in
  check int "still does after that" 2 n ;
  let%lwt () = close_current () in
  (* as after a restart *)
  let%lwt () = User_store.with_closed did Lwt.return in
  check_records "is saved" ["four"; "three"]

(* old files of blobs are deleted in the background, which mustn't bring the
   database back, or go on for an account that's gone *)
let test_deleted_during_tidying db =
  let data i = Bytes.of_string (Printf.sprintf "blob %d" i) in
  let cid i = Cid.create Raw (data i) in
  let rec stopped attempts =
    if not (Hashtbl.mem User_store.tidying did) then Lwt.return_unit
    else if attempts = 0 then fail "still tidying"
    else
      let%lwt () = Lwt_unix.sleep 0.01 in
      stopped (attempts - 1)
  in
  let delete_after pauses =
    let%lwt () = create_account db in
    let%lwt {db= us; _} = Repository.load did in
    let blobs = List.init 5 cid in
    let%lwt () =
      Lwt_list.iteri_s
        (fun i cid ->
          User_store.put_blob us cid "text/plain" (data i) |> Lwt.map ignore )
        blobs
    in
    (* it waits for an hour before it deletes this one *)
    let%lwt _ =
      Blob_store.with_new_file ~did (fun file ->
          let%lwt () = Util.Temp_file.write file (data 5) in
          User_store.write_file us (cid 5) Local (New_file file) )
    in
    let%lwt () = Lwt_list.iter_s (User_store.delete_blob us) blobs in
    let%lwt () =
      if pauses < 0 then User_store.wait_for_tidying us
      else Lwt_list.iter_s Lwt.pause (List.init pauses ignore)
    in
    check bool "is tidying" true (Hashtbl.mem User_store.tidying did) ;
    let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
    let%lwt () = stopped 500 in
    check (list string) "nothing is left" [] (database_files ()) ;
    check bool "no blobs" false
      (Sys.file_exists (Util.Constants.user_blobs_location did)) ;
    Lwt.return_unit
  in
  let%lwt () = Lwt_list.iter_s delete_after (List.init 20 pred) in
  let%lwt () = create_account db in
  let%lwt {db= us; _} = Repository.load did in
  let%lwt _ = User_store.put_blob us (cid 0) "text/plain" (data 0) in
  let%lwt blob = User_store.get_blob us (cid 0) in
  check bool "can be used again" true (Option.is_some blob) ;
  Lwt.return_unit

let test_missing_blobs db =
  let cids =
    List.init 5 (fun i -> Cid.create Raw (Bytes.of_string (string_of_int i)))
  in
  let%lwt () = create_account db in
  let blob cid =
    `Assoc
      [ ("$type", `String "blob")
      ; ("ref", Cid.to_yojson cid)
      ; ("mimeType", `String "text/plain")
      ; ("size", `Int 1) ]
  in
  let%lwt () =
    write
      (List.mapi
         (fun i cid -> create ~fields:[("blob", blob cid)] (string_of_int i))
         cids )
  in
  let sorted = List.map Cid.to_string cids |> List.sort String.compare in
  let rec pages_after cursor =
    match%lwt Ops.list_missing_blobs ~did ~limit:2 ~cursor with
    | Error e ->
        fail e
    | Ok [] ->
        Lwt.return []
    | Ok page ->
        let%lwt rest = pages_after (List.nth page (List.length page - 1)) in
        Lwt.return (page @ rest)
  in
  let%lwt pages = pages_after "" in
  check (list string) "a page at a time" sorted pages ;
  let%lwt all = Ops.list_all_missing_blobs ~did |> Lwt.map Result.get_ok in
  check (list string) "all of them" sorted (List.sort String.compare all) ;
  Lwt.return_unit

let add_blobs old_pds count =
  old_pds.blobs <-
    List.init count (fun i ->
        let blob = Printf.sprintf "blob %d" i in
        (Cid.create Raw (Bytes.of_string blob) |> Cid.to_string, blob) )

let test_blob_limit _db old_pds client =
  add_blobs old_pds 10 ;
  old_pds.blobs_left <- 4 ;
  let gone = Cid.create Raw (Bytes.of_string "gone") |> Cid.to_string in
  let%lwt {db= us; _} = Repository.load did in
  let import () =
    old_pds.downloads <- 0 ;
    Ops.import_blobs_batch ~address:"1.2.3.4" ~did
      ~cids:(gone :: List.map fst old_pds.blobs)
      client
  in
  let check_stored name expected =
    let%lwt stored = User_store.list_blobs us ~limit:100 ~cursor:"" in
    check int name expected (List.length stored) ;
    Lwt.return_unit
  in
  let%lwt {imported; wait_until; problem; _} = import () in
  check int "until the limit" 4 imported ;
  check bool "says why" true (problem = Some Too_many_requests) ;
  let seconds = Option.get wait_until -. Unix.gettimeofday () in
  check bool "waits for as long as it's told" true
    (seconds > 190. && seconds <= 200.) ;
  (* the ones that were asked for at the same time, and three times for the one
     that's gone *)
  check bool "stops asking" true (old_pds.downloads <= 4 + 6 + 2) ;
  let%lwt () = check_stored "keeps what it got" 4 in
  old_pds.blobs_left <- 100 ;
  let%lwt {imported; wait_until; problem; _} = import () in
  check int "after the wait" 6 imported ;
  check bool "one that's gone is no reason to wait" true
    (wait_until = None && problem = None) ;
  check_stored "all of them" 10

(* a request ends in time, and the next one goes on where it stopped *)
let test_slow_blobs _db old_pds client =
  add_blobs old_pds 20 ;
  old_pds.blobs_left <- 100 ;
  old_pds.blob_delay <- 1. ;
  let all = List.map fst old_pds.blobs |> List.sort String.compare in
  let max_batch_duration = !Ops.max_batch_duration in
  Ops.max_batch_duration := 1.5 ;
  Lwt.finalize
    (fun () ->
      let%lwt {imported; last_tried; problem; _} =
        Ops.import_blobs_batch ~address:"1.2.3.4" ~did ~cids:all client
      in
      check int "the ones it had time for" 12 imported ;
      check string "says where to go on" (List.nth all 11) last_tried ;
      check bool "says why" true (problem = Some No_answer) ;
      let cids = List.filter (fun cid -> cid > last_tried) all in
      let%lwt {imported; last_tried; _} =
        Ops.import_blobs_batch ~address:"1.2.3.4" ~did ~cids client
      in
      check int "the rest" 8 imported ;
      check string "all are done" (List.nth all 19) last_tried ;
      Lwt.return_unit )
    (fun () ->
      Ops.max_batch_duration := max_batch_duration ;
      Lwt.return_unit )

(* from two tabs, or a form that was sent twice *)
let test_same_blobs _db old_pds client =
  add_blobs old_pds 10 ;
  old_pds.blobs_left <- 100 ;
  old_pds.blob_delay <- 0.05 ;
  old_pds.downloads <- 0 ;
  let cids = List.map fst old_pds.blobs in
  let%lwt batches =
    Lwt_list.map_p
      (fun _ -> Ops.import_blobs_batch ~address:"1.2.3.4" ~did ~cids client)
      [1; 2; 3]
  in
  check (list int) "copied" [0; 0; 10]
    ( List.map (fun {Ops.imported; _} -> imported) batches
    |> List.sort Int.compare ) ;
  check int "each file is only asked for once" 10 old_pds.downloads ;
  Lwt.return_unit

(* the old PDS can't make this one ask for something in its own network *)
let test_private_redirect _db old_pds client =
  add_blobs old_pds 1 ;
  let cids = List.map fst old_pds.blobs in
  let port = Uri.port (Hermes.get_service client) |> Option.get in
  let import url =
    old_pds.redirect_to <- Some url ;
    old_pds.downloads <- 0 ;
    let%lwt {imported; problem; _} =
      Ops.import_blobs_batch ~address:"1.2.3.4" ~did ~cids client
    in
    check int url 0 imported ;
    check int (url ^ ": requests") 3 old_pds.downloads ;
    check bool (url ^ ": no reason to wait") true (problem = None) ;
    Lwt.return_unit
  in
  Lwt_list.iter_s import
    [ Printf.sprintf "http://127.0.0.1:%d/file" port
    ; Printf.sprintf "https://127.0.0.1:%d/file" port
    ; Printf.sprintf "https://[::1]:%d/file" port
    ; "/file"
    ; "https:///"
    ; "file:///etc/hostname"
    ; "" ]

let blob_ref ?(mimetype = "text/plain") cid =
  `Assoc
    [ ("$type", `String "blob")
    ; ("ref", Cid.to_yojson cid)
    ; ("mimeType", `String mimetype)
    ; ("size", `Int 1) ]

let text_cid text = Cid.create Raw (Bytes.of_string text)

let with_blob ?mimetype rkey text =
  create rkey ~fields:[("blob", blob_ref ?mimetype (text_cid text))]

let with_link rkey text =
  create rkey ~fields:[("link", Cid.to_yojson (text_cid text))]

(* files that aren't from the PDS itself can come without the right type *)
let test_declared_type db =
  let%lwt () = create_account db in
  let with_parameter = "text/plain; charset=utf-8" in
  let types =
    [ ("image", "image/png", Some "image/png")
    ; ("with a parameter", with_parameter, Some with_parameter)
    ; ("empty", "", None)
    ; ("something else", "png", None)
    ; ("two headers", "image/png\r\nx-other: a", None)
    ; ("any type", "image/*", Some "video/mp4")
    ; ("only any type", "image/*", None)
    ; ("long", "image/" ^ String.make 300 'a', None) ]
  in
  let%lwt () =
    write
      (List.mapi
         (fun i (name, mimetype, _) ->
           with_blob ~mimetype (string_of_int i) name )
         types )
  in
  let%lwt () =
    write
      [ with_link "link" "linked"
      ; with_blob "again" "any type" ~mimetype:"video/mp4" ]
  in
  let%lwt {db= us; _} = Repository.load did in
  let%lwt () =
    User_store.put_blob_ref us (text_cid "linked") (collection ^ "/link")
  in
  Lwt_list.iter_s
    (fun (name, _, expected) ->
      let%lwt actual = User_store.get_declared_mimetype us (text_cid name) in
      check (option string) name expected actual ;
      Lwt.return_unit )
    (types @ [("linked", "", None); ("not used", "", None)])

let texts = ["a"; "b"; "c"; "d"; "e"; "f"]

let check_blobs name us ~kept ~served =
  let find f =
    Lwt_list.filter_s
      (fun text -> f us (text_cid text) |> Lwt.map Option.is_some)
      texts
  in
  let%lwt actual = find User_store.get_blob in
  check (list string) (name ^ ": kept") kept actual ;
  let%lwt actual = find User_store.get_public_blob_metadata in
  check (list string) (name ^ ": served") served actual ;
  let files =
    List.filter
      (fun text ->
        Sys.file_exists
          (Blob_store.local_path ~did ~cid:(Cid.to_string (text_cid text))) )
      texts
  in
  check (list string) (name ^ ": files") kept files ;
  Lwt.return_unit

let put_blobs ?(is_new_upload = false) us =
  Lwt_list.iter_s (fun text ->
      let%lwt _ =
        User_store.put_blob ~is_new_upload us (text_cid text) "text/plain"
          (Bytes.of_string text)
      in
      Lwt.return_unit )

(* media of posts that were deleted while the account was away is deleted here
   too, but nothing that's still used, and not before the move is complete *)
let test_deleted_media db old_pds client =
  let%lwt {db= us; _} = Repository.load did in
  let%lwt () = put_blobs us texts in
  (* like it's for records that were here before refs were *)
  let%lwt () =
    User_store.put_blob_ref us (text_cid "d") (collection ^ "/link")
  in
  let%lwt () =
    check_blobs "before" us ~kept:texts ~served:["a"; "b"; "c"; "d"]
  in
  let%lwt state = new_state db in
  let%lwt _ =
    check_sync "copies the repo" ~downloads:1 old_pds client db state imported
  in
  let%lwt () = User_store.wait_for_tidying us in
  (* e is linked to too. only f was never used by a record *)
  let served = ["b"; "c"; "d"; "e"] in
  let%lwt () = check_blobs "copied" us ~kept:texts ~served in
  let%lwt result = activate_account db in
  check bool "activated" true (result = Ok ()) ;
  let%lwt () = User_store.wait_for_tidying us in
  check_blobs "active" us ~kept:["b"; "c"; "d"; "e"; "f"] ~served

let deleted_media_before =
  [ with_blob "deleted" "a"
  ; with_blob "deleted-shared" "b"
  ; with_blob "shared" "b"
  ; with_blob "moved" "c"
  ; with_link "link" "d"
  ; with_link "link-without-ref" "e" ]

let deleted_media_since =
  [ delete "deleted"
  ; delete "deleted-shared"
  ; delete "moved"
  ; with_blob "moved-here" "c" ]

let export_car () =
  let%lwt car, _, _ = export () in
  Lwt.return car

(* [key] is one that the account had earlier *)
let import_car ?key car =
  let%lwt repo = Repository.load did in
  let signing_keys _ =
    Lwt.return
      { Repository.current= Kleidos.derive_pubkey repo.key
      ; earlier= (fun () -> Lwt.return (Option.to_list key)) }
  in
  match%lwt Repository.import_car ~signing_keys repo (Lwt_seq.return car) with
  | Ok {db= us; _} ->
      User_store.wait_for_tidying us
  | Error e ->
      Lwt.reraise e

(* somebody who puts back an older copy by mistake, or one from a host that the
   account has left, can still undo it *)
let test_media_of_other_copies db =
  let%lwt () = create_account db in
  let export = export_car and import = import_car in
  let%lwt {signing_key; _} = actor db in
  let%lwt {db= us; _} = Repository.load did in
  let%lwt () = put_blobs us ["a"; "b"] in
  let%lwt () = write [with_blob "one" "a"; with_link "link" "b"] in
  let%lwt older = export () in
  let%lwt () = write [with_blob "two" "b"] in
  let%lwt newer = export () in
  let%lwt saved = save_database () in
  let%lwt () = write [delete "two"; delete "link"] in
  let%lwt newest = export () in
  let%lwt () = restore_database saved in
  let other_key, _ = Kleidos.K256.generate_keypair () in
  let other_key = Kleidos.K256.privkey_to_multikey other_key in
  let%lwt () = use_signing_key db other_key in
  let%lwt () = write [delete "two"; delete "link"] in
  let%lwt from_other_host = export () in
  let%lwt () = restore_database saved in
  let%lwt () = use_signing_key db signing_key in
  let%lwt {db= us; _} = Repository.load did in
  let both = ["a"; "b"] in
  let%lwt () = put_blobs us both in
  let%lwt () = import older in
  let%lwt () = check_records "older" ["link"; "one"] in
  let%lwt () = check_blobs "older" us ~kept:both ~served:both in
  let%lwt () = import newer in
  let%lwt () = check_blobs "newer" us ~kept:both ~served:both in
  let%lwt () = import newer in
  let%lwt () = check_blobs "again" us ~kept:both ~served:both in
  let import_from_other_host () =
    import from_other_host
      ~key:(Kleidos.derive_pubkey (Kleidos.parse_multikey_str other_key))
  in
  let%lwt () = import_from_other_host () in
  let%lwt () = check_records "from another host" ["one"] in
  let%lwt () = check_blobs "from another host" us ~kept:both ~served:["a"] in
  let%lwt () = import newer in
  let%lwt () = check_blobs "undone" us ~kept:both ~served:both in
  let%lwt () = import newest in
  let%lwt () = check_records "newest" ["one"] in
  let%lwt () = check_blobs "newest" us ~kept:["a"] ~served:["a"] in
  (* the identity can be here before the account is active. until then, the other
     host's copy counts *)
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = put_blobs us ["b"] in
  let%lwt () = import newer in
  let%lwt () = import_from_other_host () in
  let%lwt () = check_blobs "not active" us ~kept:both ~served:["a"] in
  let%lwt () = import newer in
  let%lwt () = check_blobs "not active, undone" us ~kept:both ~served:both in
  let%lwt () = import_from_other_host () in
  let%lwt result = activate_account db in
  check bool "activated" true (result = Ok ()) ;
  let%lwt () = User_store.wait_for_tidying us in
  check_blobs "active again" us ~kept:["a"] ~served:["a"]

(* a file that was uploaded again for a new post, right before the repo is replaced *)
let test_uploads_before_import db =
  let%lwt () = create_account db in
  let%lwt {signing_key; _} = actor db in
  let%lwt {db= us; _} = Repository.load did in
  let both = ["a"; "b"] in
  let upload = put_blobs ~is_new_upload:true in
  let%lwt () = upload us both in
  let%lwt () = write [with_blob "one" "a"; with_blob "two" "b"] in
  let%lwt saved = save_database () in
  let%lwt () = write [delete "two"] in
  let%lwt newer = export_car () in
  let%lwt () = restore_database saved in
  let%lwt {db= us; _} = Repository.load did in
  let%lwt () = upload us ["b"] in
  let%lwt () = import_car newer in
  let%lwt () = check_records "newer" ["one"] in
  let%lwt () = check_blobs "newer" us ~kept:both ~served:["a"] in
  let%lwt () = write [with_blob "three" "b"] in
  let%lwt () = check_blobs "posted" us ~kept:both ~served:both in
  let%lwt () = write [delete "three"] in
  let%lwt () = User_store.wait_for_tidying us in
  let%lwt () = check_blobs "deleted" us ~kept:["a"] ~served:["a"] in
  (* a copy that uses the file again can be replaced by one from another host, and that
     can still be undone after the upload has expired *)
  let%lwt () = upload us ["b"; "b"] in
  let%lwt () = write [with_blob "four" "b"] in
  let%lwt () = write [delete "four"] in
  let%lwt saved = save_database () in
  let%lwt () = write [with_blob "five" "b"] in
  let%lwt newer = export_car () in
  let%lwt () = restore_database saved in
  let other_key, _ = Kleidos.K256.generate_keypair () in
  let other_key = Kleidos.K256.privkey_to_multikey other_key in
  let%lwt () = use_signing_key db other_key in
  let%lwt () = write [with_link "six" "c"] in
  let%lwt from_other_host = export_car () in
  let%lwt () = restore_database saved in
  let%lwt () = use_signing_key db signing_key in
  let%lwt {db= us; _} = Repository.load did in
  let%lwt () = check_blobs "restored" us ~kept:both ~served:["a"] in
  let%lwt () = import_car newer in
  let%lwt () = check_blobs "used again" us ~kept:both ~served:both in
  let%lwt () =
    import_car from_other_host
      ~key:(Kleidos.derive_pubkey (Kleidos.parse_multikey_str other_key))
  in
  let%lwt () = check_records "from another host" ["one"; "six"] in
  let%lwt () = execute us.db "UPDATE new_upload SET uploaded_at = 0" in
  User_store.tidy_blobs us ;
  let%lwt () = User_store.wait_for_tidying us in
  let%lwt () = check_blobs "from another host" us ~kept:both ~served:["a"] in
  let%lwt () = import_car newer in
  check_blobs "undone" us ~kept:both ~served:both

(* somebody with many moves from a slow PDS can't keep everyone else waiting *)
let test_turns () =
  Lwt_main.run
    (let turns = Ops.Turns.create () in
     let running = ref [] in
     let finish, finished = Lwt.wait () in
     let start address =
       Ops.Turns.take turns ~address (fun () ->
           running := address :: !running ;
           finish )
     in
     let check_running name expected =
       check (list string) name expected (List.sort String.compare !running)
     in
     let first = List.init 5 (fun _ -> start "a") in
     check_running "one address" ["a"; "a"] ;
     let second = List.init 2 (fun _ -> start "b") in
     check_running "two addresses" ["a"; "a"; "b"; "b"] ;
     let third = start "c" in
     check_running "no more than four" ["a"; "a"; "b"; "b"] ;
     let failing =
       Ops.Turns.take turns ~address:"d" (fun () -> Lwt.fail Not_found)
     in
     Lwt.wakeup finished () ;
     let%lwt () = Lwt.join ((third :: first) @ second) in
     check_running "everyone gets a turn"
       ["a"; "a"; "a"; "a"; "a"; "b"; "b"; "c"] ;
     let%lwt () = try%lwt failing with Not_found -> Lwt.return_unit in
     check int "nothing is left" 0 (Hashtbl.length turns.addresses) ;
     Lwt.return_unit )

(* which requests don't count towards the limit *)
let test_gets_on () =
  let check name expected ~files ~bytes ~has_stopped =
    check bool name expected
      (Api.Account_.Migrate.gets_on {files; bytes; has_stopped})
  in
  check "nothing" false ~files:0 ~bytes:0 ~has_stopped:false ;
  check "one file" true ~files:1 ~bytes:1 ~has_stopped:false ;
  check "one file, then silence" false ~files:1 ~bytes:1 ~has_stopped:true ;
  check "many files" true ~files:10 ~bytes:10 ~has_stopped:true ;
  check "a large file" true ~files:1 ~bytes:1_000_000 ~has_stopped:true

(* the account was saved, but not its database *)
let test_without_database db old_pds client =
  let%lwt state = new_state db in
  let%lwt () =
    User_store.with_closed did (fun () ->
        User_store.delete_files did ;
        Lwt.return_unit )
  in
  let%lwt _ =
    check_sync "gets one" ~downloads:1 old_pds client db state imported
  in
  let%lwt () = check_records "has the repo" ["three"; "two"] in
  let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
  let%lwt _ =
    check_sync "deleted" old_pds client db state
      "Your account was deleted from this PDS during the migration. Please \
       start over."
  in
  check (list string) "a deleted account doesn't" [] (database_files ()) ;
  Lwt.return_unit

(* a move that makes progress gets its requests back *)
let test_request_limit () =
  let limiter = Rate_limiter.create ~duration_ms:Util.Time.hour ~points:2 in
  let consume points =
    match Rate_limiter.consume limiter ~key:"a" ~points with
    | Ok {remaining_points; _} ->
        Some remaining_points
    | Exceeded _ | Skipped ->
        None
  in
  let results = List.map consume [-1; 1; 1; 1; -1; 1; 1] in
  check
    (list (option int))
    "left"
    [Some 2; Some 1; Some 0; None; Some 1; Some 0; None]
    results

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
        (state.plc_requested && state.local_repo = Undecided) ;
      List.iter
        (fun local_repo ->
          let state =
            { state with
              local_repo
            ; imported_rev= Some "rev"
            ; head= Some "head"
            ; blobs_wait_until= 1
            ; blob_problem= Some No_answer
            ; new_password_hash= Some "hash" }
          in
          check bool
            ("is saved and read back: " ^ show_local_repo local_repo)
            true
            (State.of_yojson (State.to_yojson state) = Ok state) )
        [ Undecided
        ; Replace
        ; Keep {head= "head"}
        ; Ask {here= 9; there= 3; head= "head"} ]

let () =
  Mirage_crypto_rng_unix.use_default () ;
  run "account move"
    [ ( "coming back"
      , [ ( "copies the newer repo"
          , `Quick
          , with_db (with_former_account test_sync) )
        ; ( "never replaces an active account"
          , `Quick
          , with_db (with_former_account test_active_account) )
        ; ( "notices what happens during a slow download"
          , `Quick
          , with_db (with_former_account test_slow_download) )
        ; ( "in two browsers at once"
          , `Quick
          , with_db (with_former_account test_activate_during_import) )
        ; ( "asks if most records are gone"
          , `Quick
          , with_db
              (with_former_account test_choose
                 ~before:
                   (List.map create ["one"; "two"; "three"; "four"; "five"])
                 ~since:(List.map delete ["one"; "two"; "three"; "four"]) ) )
        ; ( "doesn't ask if half of them are left"
          , `Quick
          , with_db (with_former_account test_half_the_records) )
        ; ( "deletes media of deleted records"
          , `Quick
          , with_db
              (with_former_account test_deleted_media
                 ~before:deleted_media_before ~since:deleted_media_since ) )
        ; ( "keeps media when another copy is put back"
          , `Quick
          , with_db test_media_of_other_copies )
        ; ( "keeps files that were uploaded for new records"
          , `Quick
          , with_db test_uploads_before_import )
        ; ( "signs the repo again"
          , `Quick
          , with_db (with_former_account test_activate) )
        ; ( "becomes active in one step"
          , `Quick
          , with_db (with_former_account test_interrupted_activation) )
        ; ("follows the handle", `Quick, with_db test_handle)
        ; ("follows the login", `Quick, with_db test_login)
        ; ("after being deleted here", `Quick, with_db test_deleted_account) ]
      )
    ; ( "continuing"
      , [ ( "with the same password"
          , `Quick
          , with_db (with_signed_in test_same_password) )
        ; ( "an account that was here before"
          , `Quick
          , with_db (with_signed_in test_lived_here) )
        ; ( "an account that never was"
          , `Quick
          , with_db (with_signed_in test_never_lived_here) )
        ; ( "while something else happens"
          , `Quick
          , with_db test_continue_meanwhile )
        ; ("several times at once", `Quick, with_db test_continue_at_once)
        ; ("with other addresses", `Quick, with_db test_continue_email)
        ; ("knows who was here", `Quick, with_db test_has_lived_here)
        ; ("activated too early", `Quick, with_db test_activated_early)
        ; ( "activated too early, on the web"
          , `Quick
          , with_db test_activated_early_web )
        ; ("unknown spaces", `Quick, with_db test_unknown_spaces)
        ; ( "doesn't wait for spaces that can't be here"
          , `Quick
          , with_db test_no_wait_for_spaces )
        ; ("signs everyone out", `Quick, with_db test_end_sessions) ] )
    ; ( "arriving"
      , [ ("without a repo", `Quick, with_db test_activate_empty)
        ; ("lists missing blobs", `Quick, with_db test_missing_blobs)
        ; ( "waits if the old PDS has a limit"
          , `Quick
          , with_db (with_former_account test_blob_limit) )
        ; ( "copies what a slow PDS sends in time"
          , `Quick
          , with_db (with_former_account test_slow_blobs) )
        ; ( "copies each file once"
          , `Quick
          , with_db (with_former_account test_same_blobs) )
        ; ( "only follows redirects to public addresses"
          , `Quick
          , with_db (with_former_account test_private_redirect) )
        ; ("knows the type of files", `Quick, with_db test_declared_type)
        ; ("only counts requests without progress", `Quick, test_request_limit)
        ; ("knows which requests get on", `Quick, test_gets_on)
        ; ("moves take turns", `Quick, test_turns)
        ; ( "without a database"
          , `Quick
          , with_db (with_former_account test_without_database) ) ] )
    ; ( "deleting"
      , [ ("during writes", `Quick, with_db test_deleted_during_writes)
        ; ("during reads", `Quick, with_db test_deleted_during_reads)
        ; ("during a download", `Quick, with_db test_deleted_during_download)
        ; ( "while old files are deleted"
          , `Quick
          , with_db test_deleted_during_tidying ) ] )
    ; ("state", [("from an older version", `Quick, test_state)]) ]
