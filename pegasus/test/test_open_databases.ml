(* when the databases of accounts are opened and closed, and what happens if one can't
   be opened *)

open Alcotest
open Pegasus

let () = Mirage_crypto_rng_unix.use_default ()

(* otherwise the relay's name would be looked up in the background, which can open a
   socket while files are counted *)
let () = Sequencer.Bus.last_notified := Util.Time.now_ms ()

let nth_did n = Printf.sprintf "did:plc:opendatabases%d" n

let did = nth_did 0

let create_actor db did =
  let name = List.nth (String.split_on_char ':' did) 2 in
  Data_store.create_actor db ~did ~handle:(name ^ ".invalid")
    ~email:(name ^ "@example.invalid")
    ~password:"test-only"
    ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
    ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)

let create_account db did =
  let%lwt () = create_actor db did in
  let%lwt repo = Repository.load ~create:true did in
  Lwt.map ignore (Repository.put_initial_commit repo)

let file_of = Util.Constants.user_db_filepath

let files_of did = List.map (( ^ ) (file_of did)) [""; "-wal"; "-shm"]

(* what it logs is collected *)
let logged = ref []

let collect_logs () =
  let report _src level ~over k msgf =
    msgf (fun ?header:_ ?tags:_ format ->
        Format.kasprintf
          (fun message ->
            logged := (level, message) :: !logged ;
            over () ;
            k () )
          format )
  in
  Logs.set_reporter {report} ;
  Logs.set_level (Some Logs.Warning)

(* waits until nothing goes on in the background *)
let settle () =
  Lwt_list.iter_s User_store.wait_for_tidying
    (List.of_seq (Hashtbl.to_seq_values User_store.pool_cache))

let group = User_store.open_databases

let close_all () =
  let%lwt () = settle () in
  Hashtbl.to_seq_values User_store.pool_cache
  |> List.of_seq
  |> Lwt_list.iter_p (fun ({db; _} : User_store.t) -> Util.Sqlite.close db)

let with_db f () =
  let path = Filename.temp_file "pegasus-open-databases-test" ".db" in
  let max_idle = group.max_idle in
  logged := [] ;
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     Lwt.finalize
       (fun () ->
         let%lwt () = Migrations.run_migrations Data_store db in
         Data_store.pool := Some db ;
         let%lwt () = create_account db did in
         f db )
       (fun () ->
         let%lwt () = close_all () in
         let dids = List.of_seq (Hashtbl.to_seq_keys User_store.pool_cache) in
         Hashtbl.reset User_store.pool_cache ;
         group.max_idle <- max_idle ;
         Data_store.pool := None ;
         let%lwt () = Util.Sqlite.close db in
         List.iter
           (fun file -> try Sys.remove file with Sys_error _ -> ())
           ( List.map (( ^ ) path) [""; "-wal"; "-shm"]
           @ List.concat_map files_of (did :: dids) ) ;
         Lwt.return_unit ) )

let open_files () = Array.length (Sys.readdir "/dev/fd")

let rec eventually ?(tries = 100) what f =
  if f () then Lwt.return_unit
  else if tries = 0 then fail (what ())
  else
    let%lwt () = Lwt_unix.sleep 0.05 in
    eventually ~tries:(tries - 1) what f

let request ~query (handler : Xrpc.init -> Dream.response Lwt.t) db =
  let req = Dream.request ~target:("/xrpc/test?" ^ query) "" in
  let%lwt res =
    try%lwt handler {req; db} with exn -> Errors.exn_to_response exn
  in
  let status = Dream.status_to_int (Dream.status res) in
  if status = 200 then Lwt.return (200, "")
  else
    let%lwt body = Dream.body res in
    let error =
      Yojson.Safe.(from_string body |> Util.member "error" |> Util.to_string)
    in
    Lwt.return (status, error)

let latest_commit ?(did = did) =
  request ~query:("did=" ^ did) Api.Sync.GetLatestCommit.handler

let answer = pair int string

let commit_of did =
  let%lwt store = User_store.connect did in
  let%lwt commit = User_store.get_commit store in
  Lwt.return (Option.map (fun (cid, _) -> Cid.to_string cid) commit)

let write did text =
  let%lwt repo = Repository.load did in
  let%lwt _ =
    Repository.apply_writes repo
      [ Create
          { type'= "com.atproto.repo.applyWrites#create"
          ; collection= "app.test.text"
          ; rkey= None
          ; value=
              Repository.Lex.repo_record_of_yojson
                (`Assoc
                   [("$type", `String "app.test.text"); ("text", `String text)]
                )
              |> Result.get_ok } ]
      None
  in
  Lwt.return_unit

(* closing *)

let test_unused =
  with_db (fun _ ->
      let%lwt () = settle () in
      let%lwt store = User_store.connect did in
      check bool "open" true (Sys.file_exists (file_of did ^ "-wal")) ;
      let%lwt () = write did "before" in
      let%lwt commit = commit_of did in
      group.max_idle <- 0.1 ;
      let wait_until_closed () =
        eventually
          (fun () -> "it's still open")
          (fun () -> List.is_empty group.places)
      in
      (* the loop still waits for as long as it had to before *)
      let%lwt () = User_store.close_soon store.db in
      Hashtbl.remove User_store.pool_cache did ;
      let files = open_files () in
      let%lwt store = User_store.connect did in
      let%lwt () = settle () in
      check bool "uses files" true (open_files () > files) ;
      let%lwt () = Util.Closable.close_unused group in
      let%lwt () = wait_until_closed () in
      check bool "all of them are closed" true (open_files () <= files) ;
      check bool "still exists" true (Sys.file_exists (file_of did)) ;
      (* apple's sqlite leaves an empty one *)
      let wal = file_of did ^ "-wal" in
      check bool "everything is in the database" true
        ((not (Sys.file_exists wal)) || (Unix.stat wal).st_size = 0) ;
      let%lwt again = User_store.connect did in
      check bool "it's the same store" true (store == again) ;
      let%lwt commit_now = commit_of did in
      check (option string) "commit" commit commit_now ;
      let%lwt () = write did "after" in
      let%lwt records = User_store.count_records store in
      check int "records" 2 records ;
      let%lwt () = Util.Closable.close_unused group in
      let%lwt () = wait_until_closed () in
      let%lwt records = User_store.count_records store in
      check int "records are still there" 2 records ;
      Lwt.return_unit )

(* more accounts than there are places, at the same time *)
let test_many =
  with_db (fun db ->
      let count = group.max_open + 50 in
      let dids = List.init count nth_did in
      let%lwt () = Lwt_list.iter_s (create_account db) (List.tl dids) in
      let most = ref 0 and is_done = ref false in
      let rec watch () =
        most := Int.max !most (open_files ()) ;
        check bool "places" true (List.length group.places <= group.max_open) ;
        if !is_done then Lwt.return_unit
        else
          let%lwt () = Lwt_unix.sleep 0.002 in
          watch ()
      in
      let watching = watch () in
      let files = open_files () in
      let%lwt answers =
        Lwt_list.map_p
          (fun i -> latest_commit ~did:(nth_did (i mod count)) db)
          (List.init (count * 4) Fun.id)
      in
      check (list answer) "answers"
        (List.init (count * 4) (Fun.const (200, "")))
        answers ;
      let%lwt () = Lwt_list.iter_p (fun did -> write did "text") dids in
      let%lwt records =
        Lwt_list.map_p
          (fun did ->
            let%lwt store = User_store.connect did in
            User_store.count_records store )
          dids
      in
      check (list int) "records" (List.init count (Fun.const 1)) records ;
      is_done := true ;
      let%lwt () = watching in
      if !most > (group.max_open * 3) + 50 then
        failf "%d files were open, and %d before" !most files ;
      check
        (list (pair reject string))
        "nothing is logged" []
        (List.map (fun (_, message) -> ((), message)) !logged) ;
      Lwt.return_unit )

(* a download goes on while the account's own connection is closed and opened *)
let test_reader =
  with_db (fun _ ->
      let%lwt () = write did "before" in
      let%lwt commit = commit_of did in
      let%lwt reader, close = User_store.open_reader did in
      let%lwt snapshot, close_snapshot =
        let%lwt store = User_store.connect did in
        User_store.open_snapshot store
      in
      let commit_in_snapshot () =
        match%lwt User_store.Queries.get_commit snapshot with
        | Ok (Some (cid, _)) ->
            Lwt.return_some (Cid.to_string cid)
        | _ ->
            Lwt.return_none
      in
      let%lwt first = commit_in_snapshot () in
      check (option string) "snapshot" commit first ;
      let%lwt () = settle () in
      let close_unused () =
        group.max_idle <- 0. ;
        let%lwt () = Util.Closable.close_unused group in
        group.max_idle <- 60. ;
        check int "closed" 0 (List.length group.places) ;
        Lwt.return_unit
      in
      let%lwt () = close_unused () in
      let%lwt read = User_store.get_commit reader in
      check (option string) "still reads" commit
        (Option.map (fun (cid, _) -> Cid.to_string cid) read) ;
      let%lwt () = write did "after" in
      let%lwt () = settle () in
      let%lwt () = close_unused () in
      let%lwt commit_now = commit_of did in
      let%lwt read = User_store.get_commit reader in
      check (option string) "sees changes" commit_now
        (Option.map (fun (cid, _) -> Cid.to_string cid) read) ;
      let%lwt still = commit_in_snapshot () in
      check (option string) "the snapshot doesn't" commit still ;
      let%lwt () = close_unused () in
      (* these are the last ones that have it open *)
      let%lwt () = close () in
      let%lwt () = close_snapshot () in
      let%lwt last = commit_of did in
      check (option string) "nothing is lost" commit_now last ;
      (* and one that's opened while the account's connection is closed *)
      let%lwt () = settle () in
      let%lwt () = close_unused () in
      let%lwt reader, close = User_store.open_reader did in
      let%lwt read = User_store.get_commit reader in
      check (option string) "a new one" commit_now
        (Option.map (fun (cid, _) -> Cid.to_string cid) read) ;
      close () )

(* whoever still has the store of a deleted account can't use the next one *)
let test_deleted =
  with_db (fun db ->
      let%lwt store = User_store.connect did in
      let%lwt () = settle () in
      let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
      check (list bool) "files" [false; false; false]
        (List.map Sys.file_exists (files_of did)) ;
      let%lwt () = create_account db did in
      let%lwt () =
        match%lwt User_store.count_records store with
        | _ ->
            fail "the old store shouldn't work anymore"
        | exception Errors.InvalidRequestError ("RepoNotFound", _) ->
            Lwt.return_unit
      in
      let%lwt () = write did "new" in
      let%lwt current = User_store.connect did in
      check bool "another store" true (current != store) ;
      let%lwt records = User_store.count_records current in
      check int "records" 1 records ;
      Lwt.return_unit )

(* databases that can't be used *)

let errors () =
  List.filter_map
    (fun (level, message) -> if level = Logs.Error then Some message else None)
    !logged

let contains affix message = Util.str_contains ~affix message

(* closes the account's database, and has [f] change its file *)
let change_file f =
  let%lwt () = settle () in
  let%lwt () = User_store.with_closed did Lwt.return in
  logged := [] ;
  f (file_of did)

let write_file file content =
  Out_channel.with_open_bin file (fun channel ->
      Out_channel.output_string channel content )

let test_missing =
  with_db (fun db ->
      let unknown = "did:plc:opendatabasesunknown" in
      let not_found = (400, "RepoNotFound") in
      let%lwt res = latest_commit ~did:unknown db in
      check answer "unknown account" not_found res ;
      let%lwt res = latest_commit ~did:"nonsense" db in
      check answer "not a did" not_found res ;
      let%lwt res =
        request ~query:("did=" ^ unknown) Api.Sync.GetRepo.handler db
      in
      check answer "download" not_found res ;
      check (list string) "nobody has to know" [] (errors ()) ;
      let%lwt () =
        change_file (fun file ->
            Sys.rename file (file ^ ".moved") ;
            Lwt.return_unit )
      in
      let%lwt () = Data_store.deactivate_actor did db in
      let%lwt res = latest_commit db in
      check answer "one that doesn't have to be there yet" not_found res ;
      check (list string) "that's normal during a move" [] (errors ()) ;
      let%lwt () = Data_store.activate_actor did db in
      let%lwt res = latest_commit db in
      check answer "one that should be there" (500, "InternalServerError") res ;
      check
        (list (pair string bool))
        "is logged"
        [(did, true); (file_of did ^ " is missing", true)]
        (List.map
           (fun text -> (text, List.exists (contains text) (errors ())))
           [did; file_of did ^ " is missing"] ) ;
      Sys.rename (file_of did ^ ".moved") (file_of did) ;
      let%lwt res = latest_commit db in
      check answer "it's back" (200, "") res ;
      Lwt.return_unit )

let check_broken db ~expected ~repair =
  let internal_error = (500, "InternalServerError") in
  let%lwt res = latest_commit db in
  check answer "an internal error" internal_error res ;
  let%lwt res = request ~query:("did=" ^ did) Api.Sync.GetRepo.handler db in
  check answer "download" internal_error res ;
  ( match errors () with
  | [first; second] ->
      List.iter
        (fun message ->
          if not (contains did message && contains expected message) then
            fail message )
        [first; second]
  | errors ->
      failf "%d errors are logged:\n%s" (List.length errors)
        (String.concat "\n" errors) ) ;
  let files = open_files () in
  let%lwt () =
    Lwt_list.iter_s
      (fun _ -> Lwt.map ignore (latest_commit db))
      (List.init 100 Fun.id)
  in
  if open_files () > files + 3 then
    failf "%d files are open instead of %d" (open_files ()) files ;
  check bool "places" false
    (List.exists
       (fun (t : Util.Closable.t) -> Option.is_some t.ended)
       group.places ) ;
  check int "locks" 0 (Hashtbl.length User_store.connecting) ;
  check bool "isn't kept" false (Hashtbl.mem User_store.pool_cache did) ;
  (* it works as soon as someone has fixed it *)
  let%lwt () = repair () in
  let%lwt res = latest_commit db in
  check answer "repaired" (200, "") res ;
  Lwt.return_unit

let test_damaged =
  with_db (fun db ->
      let content = ref "" in
      let%lwt () =
        change_file (fun file ->
            content := In_channel.with_open_bin file In_channel.input_all ;
            write_file file (String.make 8192 'x') ;
            Lwt.return_unit )
      in
      check_broken db ~expected:"not a database" ~repair:(fun () ->
          write_file (file_of did) !content ;
          Lwt.return_unit ) )

let execute file sql =
  Util.Sqlite.with_connection (Util.Sqlite.uri_of_file file) (fun conn ->
      Migrations.execute_raw conn sql )

(* like after an update *)
let test_failing_migration =
  with_db (fun db ->
      let undo =
        "DELETE FROM schema_migrations WHERE id = (SELECT MAX(id) FROM \
         schema_migrations WHERE id < 10000);"
      in
      let applied = ref [] in
      let%lwt () =
        change_file (fun file ->
            let%lwt store = User_store.connect did in
            let%lwt migrations =
              Util.Sqlite.use_pool store.db
                Migrations.Queries.get_applied_migrations
            in
            applied := migrations ;
            let%lwt () = settle () in
            let%lwt () = User_store.with_closed did Lwt.return in
            execute file undo )
      in
      let last =
        List.filter
          (fun (m : Migrations.migration) ->
            m.id < Migrations.first_code_migration )
          !applied
        |> List.fold_left
             (fun last (m : Migrations.migration) -> Int.max last m.id)
             0
      in
      check_broken db
        ~expected:
          "failed to run migration space_registration_credential: duplicate"
        ~repair:(fun () ->
          let {name; applied_at; _} : Migrations.migration =
            List.find (fun (m : Migrations.migration) -> m.id = last) !applied
          in
          execute (file_of did)
            (Printf.sprintf
               "INSERT INTO schema_migrations (id, name, applied_at) VALUES \
                (%d, '%s', %d);"
               last name applied_at ) ) )

let list_repos db =
  let req = Dream.request ~target:"/xrpc/test" "" in
  let%lwt res = Api.Sync.ListRepos.handler {req; db} in
  let%lwt body = Dream.body res in
  Yojson.Safe.(
    from_string body |> Util.member "repos" |> Util.to_list
    |> List.map (fun repo -> Util.member "did" repo |> Util.to_string) )
  |> Lwt.return

let close_unused () =
  let%lwt () = settle () in
  group.max_idle <- 0. ;
  let%lwt () = Util.Closable.close_unused group in
  group.max_idle <- 60. ;
  check int "all are closed" 0 (List.length group.places) ;
  Lwt.return_unit

(* it was fine when the server opened it for the first time, and is closed when [break]
   changes its file. it's one of two accounts *)
let test_broken_later ~expected break =
  with_db (fun db ->
      let other = nth_did 1 in
      let%lwt () = create_account db other in
      let%lwt repos = list_repos db in
      check (list string) "both are listed" [did; other] repos ;
      let%lwt () = close_unused () in
      let%lwt repos = list_repos db in
      check (list string) "also if they're closed" [did; other] repos ;
      check int "which doesn't open them" 0 (List.length group.places) ;
      let file = file_of did in
      let kept = file ^ ".kept" in
      Sys.rename file kept ;
      let content = In_channel.with_open_bin kept In_channel.input_all in
      break file content ;
      logged := [] ;
      let%lwt res = latest_commit db in
      check answer "an internal error" (500, "InternalServerError") res ;
      ( match errors () with
      | [message] when contains did message && contains expected message ->
          ()
      | errors ->
          failf "%d errors are logged:\n%s" (List.length errors)
            (String.concat "\n" errors) ) ;
      let%lwt () =
        match%lwt
          Api.Account_.Migrate.Ops.list_missing_blobs ~did ~limit:1 ~cursor:""
        with
        | Error
            "Failed to list missing blobs: the account's database can't be used"
          ->
            Lwt.return_unit
        | Error message ->
            fail message
        | Ok _ ->
            fail "that shouldn't work"
      in
      let%lwt repos = list_repos db in
      check (list string) "the other one is still listed" [other] repos ;
      let files = open_files () in
      let%lwt () =
        Lwt_list.iter_s
          (fun _ -> Lwt.map ignore (latest_commit db))
          (List.init 100 Fun.id)
      in
      if open_files () > files + 3 then
        failf "%d files are open instead of %d" (open_files ()) files ;
      (* it works as soon as someone has fixed it *)
      let%lwt () = close_unused () in
      List.iter
        (fun file ->
          try Sys.remove file
          with Sys_error _ -> ( try Sys.rmdir file with Sys_error _ -> () ) )
        (files_of did) ;
      Sys.rename kept file ;
      let%lwt res = latest_commit db in
      check answer "it's back" (200, "") res ;
      let%lwt repos = list_repos db in
      check (list string) "and listed" [did; other] repos ;
      Lwt.return_unit )

let () =
  collect_logs () ;
  run "open databases"
    [ ( "closing"
      , [ ("unused", `Quick, test_unused)
        ; ("many accounts", `Quick, test_many)
        ; ("readers", `Quick, test_reader)
        ; ("deleted account", `Quick, test_deleted) ] )
    ; ( "problems"
      , [ ("missing", `Quick, test_missing)
        ; ("damaged", `Quick, test_damaged)
        ; ("failing migration", `Quick, test_failing_migration)
        ; ( "missing later"
          , `Quick
          , test_broken_later ~expected:"unable to open" (fun _ _ -> ()) )
        ; ( "damaged later"
          , `Quick
          , test_broken_later ~expected:"not a database" (fun file _ ->
                write_file file (String.make 8192 'x') ) )
        ; ( "replaced by a folder later"
          , `Quick
          , test_broken_later ~expected:"unable to open" (fun file _ ->
                Sys.mkdir file 0o755 ) )
        ; ( "emptied later"
          , `Quick
          , test_broken_later ~expected:"no such table" (fun file _ ->
                write_file file "" ) )
        ; ( "cut off later"
          , `Quick
          , test_broken_later ~expected:"malformed" (fun file content ->
                write_file file (String.sub content 0 (2 * 4096)) ) ) ] ) ]
