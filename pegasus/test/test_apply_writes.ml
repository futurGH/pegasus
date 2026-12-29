open Alcotest
open Pegasus

let did = "did:plc:applywritestest"

let collection = "app.test.file"

let temp_db store =
  let path = Filename.temp_file "pegasus-apply-writes-test" ".db" in
  let%lwt db =
    Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
  in
  let%lwt () = Migrations.run_migrations store db in
  let cleanup () =
    let%lwt () = Caqti_lwt_unix.Pool.drain db in
    List.iter
      (fun suffix -> try Sys.remove (path ^ suffix) with Sys_error _ -> ())
      [""; "-wal"; "-shm"] ;
    Lwt.return_unit
  in
  Lwt.return (db, cleanup)

let rec wait_until ?(tries = 200) name condition =
  if condition () then Lwt.return_unit
  else if tries = 0 then failf "timed out: %s" name
  else
    let%lwt () = Lwt_unix.sleep 0.01 in
    wait_until ~tries:(tries - 1) name condition

let with_repo f () =
  List.iter
    (fun name ->
      Rate_limiter.Shared.register ~name ~duration_ms:Util.Time.day
        ~points:35000 )
    ["repo-write-hour"; "repo-write-day"] ;
  Lwt_main.run
    (let%lwt db, remove_db = temp_db Data_store in
     let%lwt user_db, remove_user_db = temp_db User_store in
     let store = User_store.{did; db= user_db} in
     Lwt.finalize
       (fun () ->
         Data_store.pool := Some db ;
         Hashtbl.replace User_store.pool_cache did store ;
         let%lwt () =
           Data_store.create_actor db ~did ~handle:"apply-writes-test.invalid"
             ~email:"test@example.invalid" ~password:"test-only"
             ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
             ~kem_key:""
         in
         let%lwt _ = User_store.backfill_blob_refs user_db in
         let%lwt repo = Repository.load did in
         let%lwt _ = Repository.put_initial_commit repo in
         let%lwt () = f db store in
         (* a file that's being deleted in the background still has one *)
         wait_until "no locks are left" (fun () ->
             Hashtbl.length User_store.write_locks = 0
             && Hashtbl.length User_store.blob_locks = 0 ) )
       (fun () ->
         let%lwt cids = User_store.list_blobs store ~limit:1000 ~cursor:"" in
         List.iter
           (fun cid ->
             try
               Sys.remove (Blob_store.local_path ~did ~cid:(Cid.to_string cid))
             with Sys_error _ -> () )
           cids ;
         Data_store.pool := None ;
         Hashtbl.remove User_store.pool_cache did ;
         let%lwt () = remove_db () in
         remove_user_db () ) )

let execute db sql =
  Util.Sqlite.use_pool db (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.exec
        Caqti_request.Infix.(Caqti_type.(unit ->. unit) ~oneshot:true sql)
        () )

(* every row of a query, as text *)
let query db sql =
  Util.Sqlite.use_pool db (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.collect_list
        Caqti_request.Infix.(Caqti_type.(unit ->* string) ~oneshot:true sql)
        () )

let blob_cid data = Cid.create Raw (Bytes.of_string data)

let upload store data =
  User_store.put_blob store (blob_cid data) "text/plain" (Bytes.of_string data)

let has_file cid =
  Sys.file_exists (Blob_store.local_path ~did ~cid:(Cid.to_string cid))

let value ?(blobs = []) n =
  let blob cid =
    `Assoc
      [ ("$type", `String "blob")
      ; ("ref", Cid.to_yojson cid)
      ; ("mimeType", `String "text/plain")
      ; ("size", `Int 1) ]
  in
  Repository.Lex.repo_record_of_yojson
    (`Assoc
       [ ("$type", `String collection)
       ; ("n", `Int n)
       ; ("blobs", `List (List.map blob blobs)) ] )
  |> Result.get_ok

let create ?blobs ?(n = 0) rkey : Repository.repo_write =
  Create
    { type'= Repository.Write_op.create
    ; collection
    ; rkey= Some rkey
    ; value= value ?blobs n }

let update ?blobs ?(n = 1) ?swap_record rkey : Repository.repo_write =
  Update
    { type'= Repository.Write_op.update
    ; collection
    ; rkey
    ; value= value ?blobs n
    ; swap_record }

let delete ?swap_record rkey : Repository.repo_write =
  Delete {type'= Repository.Write_op.delete; collection; rkey; swap_record}

let write ?swap_commit writes =
  let%lwt repo = Repository.load did in
  Repository.apply_writes repo writes swap_commit

let write_ writes = write writes |> Lwt.map ignore

let refuses name ?(error = "InvalidSwap") f =
  match%lwt f () with
  | _ ->
      failf "%s: should have been refused" name
  | exception Errors.InvalidRequestError (actual, _) ->
      check string name error actual ;
      Lwt.return_unit

(* everything a write can change *)
let snapshot db (store : User_store.t) =
  let%lwt user =
    Lwt_list.map_s (query store.db)
      [ "SELECT path || ' ' || cid || ' ' || since FROM records ORDER BY path"
      ; "SELECT record_path || ' ' || blob_cid FROM blobs_records ORDER BY \
         record_path, blob_cid"
      ; "SELECT cid FROM blobs ORDER BY cid"
      ; "SELECT cid FROM mst ORDER BY cid"
      ; "SELECT cid FROM repo_commit"
      ; "SELECT rev FROM pending_events" ]
  in
  let%lwt events = query db "SELECT seq || ' ' || t FROM firehose" in
  Lwt.return (events :: user)

let sorted_leaves = List.map (fun (path, cid) -> path ^ " " ^ Cid.to_string cid)

(* the records, the tree, and the blob refs all have to say the same thing *)
let check_in_step name (store : User_store.t) =
  let%lwt records = User_store.get_all_record_cids store in
  let records = List.sort compare records in
  let%lwt _, commit = User_store.get_commit store |> Lwt.map Option.get in
  let mst = Repository.Mst.create store commit.data in
  let%lwt leaves = Repository.Mst.leaves_of_root mst in
  check (list string)
    (name ^ ": records and tree")
    (sorted_leaves records) (sorted_leaves leaves) ;
  let cached = Repository.Cached_store.create store in
  let%lwt canonical = Repository.Cached_mst.of_assoc cached records in
  check string
    (name ^ ": canonical tree")
    (Cid.to_string canonical.root)
    (Cid.to_string commit.data) ;
  let%lwt expected_refs =
    Lwt_list.map_s
      (fun (path, _) ->
        let%lwt record = User_store.get_record store path in
        (Option.get record).value |> Util.find_blob_refs
        |> List.map (fun (blob : Mist.Blob_ref.t) ->
            path ^ " " ^ Cid.to_string blob.ref )
        |> Lwt.return )
      records
  in
  let%lwt refs =
    query store.db "SELECT record_path || ' ' || blob_cid FROM blobs_records"
  in
  check (list string) (name ^ ": blob refs")
    (List.concat expected_refs |> List.sort compare)
    (List.sort compare refs) ;
  Lwt.return_unit

let commit_events db =
  let%lwt events = Data_store.list_firehose_since db ~since:0 ~limit:10000 in
  List.filter_map
    (fun (event : Data_store.Types.firehose_event) ->
      if event.t = "#commit" then
        Some (Sequencer.Parse.parse_commit event.data |> Result.get_ok)
      else None )
    events
  |> Lwt.return

(* each event has to pick up where the last one left off, and end up at the
   commit that the repo has now *)
let check_events name db store =
  let%lwt events = commit_events db in
  let str = Option.fold ~none:"none" ~some:Fun.id in
  let%lwt last =
    Lwt_list.fold_left_s
      (fun previous (event : Sequencer.Types.commit_evt) ->
        let%lwt _, blocks = Car.read_car_stream (Lwt_seq.return event.blocks) in
        let%lwt blocks = Lwt_seq.to_list blocks in
        let blocks = Mist.Storage.Block_map.of_seq (List.to_seq blocks) in
        let commit =
          Mist.Storage.Block_map.get event.commit blocks
          |> Option.get |> Dag_cbor.decode_to_yojson
          |> User_store.Types.signed_commit_of_yojson |> Result.get_ok
        in
        check string (name ^ ": rev") commit.rev event.rev ;
        let prev_data = Option.map Cid.to_string event.prev_data in
        ( match previous with
        | None ->
            ()
        | Some (rev, data) ->
            check bool (name ^ ": rev goes up") true (event.rev > rev) ;
            check string (name ^ ": since") rev (str event.since) ;
            check string (name ^ ": prevData") data (str prev_data) ) ;
        List.iter
          (fun (op : Sequencer.Types.commit_evt_op) ->
            check bool
              (name ^ ": has the block of " ^ op.path)
              true
              (Option.fold ~none:true
                 ~some:(fun cid -> Mist.Storage.Block_map.has cid blocks)
                 op.cid ) )
          event.ops ;
        Lwt.return_some (event.rev, Cid.to_string commit.data) )
      None events
  in
  let%lwt _, commit = User_store.get_commit store |> Lwt.map Option.get in
  check
    (option (pair string string))
    (name ^ ": current commit")
    (Some (commit.rev, Cid.to_string commit.data))
    last ;
  Lwt.return_unit

let test_failed_batches =
  with_repo (fun db store ->
      let%lwt a = upload store "a" in
      let%lwt b = upload store "b" in
      let%lwt () = write_ [create "one" ~blobs:[a]; create "two" ~blobs:[b]] in
      let%lwt before = snapshot db store in
      let wrong = blob_cid "wrong" in
      let good =
        [ create "new" ~blobs:[b]
        ; update "one" ~blobs:[b]
        ; delete "two"
        ; create "two" ~blobs:[a] ]
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun (name, writes, error) ->
            let%lwt () = refuses name ~error (fun () -> write writes) in
            let%lwt after = snapshot db store in
            check (list (list string)) (name ^ " changes nothing") before after ;
            check bool "blobs are still there" true (has_file a && has_file b) ;
            Lwt.return_unit )
          ( List.map
              (fun (name, last) -> (name, good @ [last], "InvalidSwap"))
              [ ("create existing", create "one")
              ; ("create twice", create "new")
              ; ("update missing", update "missing")
              ; ("update deleted", update "missing")
              ; ("update with a wrong swap", update "one" ~swap_record:wrong)
              ; ("update missing with a swap", update "x" ~swap_record:wrong)
              ; ("delete missing", delete "missing")
              ; ("delete with a wrong swap", delete "one" ~swap_record:wrong) ]
          @ [ ( "delete twice"
              , good @ [delete "two"; delete "two"]
              , "InvalidSwap" )
            ; ("invalid rkey", good @ [create "a/b"], "InvalidRequest") ] )
      in
      (* so the same batch still works *)
      let%lwt () = write_ good in
      let%lwt () = check_in_step "retry" store in
      check_events "retry" db store )

let test_writes_see_each_other =
  with_repo (fun db store ->
      let%lwt a = upload store "a" in
      let%lwt () = write_ [create "kept"; create "gone"] in
      let cid n = Repository.Lex.to_cbor_block (`LexMap (value n)) |> fst in
      let%lwt {results; _} =
        write
          [ create "x" ~n:1
          ; update "x" ~n:2 ~swap_record:(cid 1)
          ; update "x" ~n:3 ~blobs:[a]
          ; delete "gone"
          ; create "gone" ~n:4
          ; create "y" ~blobs:[a]
          ; delete "y"
          ; delete "kept" ~swap_record:(cid 0) ]
      in
      check int "one result for each" 8 (List.length results) ;
      let%lwt records = User_store.get_all_record_cids store in
      check (list string) "records"
        [collection ^ "/gone"; collection ^ "/x"]
        (List.map fst records |> List.sort compare) ;
      let%lwt gone = User_store.get_record_cid store (collection ^ "/gone") in
      check bool "the last write counts" true (gone = Some (cid 4)) ;
      let%lwt used = User_store.get_public_blob_metadata store a in
      check bool "blob is used" true (used <> None) ;
      let%lwt () = check_in_step "batch" store in
      check_events "batch" db store )

let test_simultaneous_writes =
  with_repo (fun db store ->
      let%lwt () = write_ (List.init 10 (fun i -> create (string_of_int i))) in
      let%lwt () =
        Lwt_list.iter_p
          (fun i ->
            let rkey = Printf.sprintf "%d-%d" i in
            let data = string_of_int i in
            let%lwt blob = upload store data in
            let%lwt () = write_ [create (rkey 0) ~blobs:[blob]] in
            (* an odd one out that fails every time *)
            let%lwt () =
              refuses "delete missing" (fun () ->
                  write [create (rkey 1); delete "missing"] )
            in
            write_
              ( [create (rkey 1); update (rkey 0); delete (rkey 0)]
              @ if i < 10 then [delete data] else [] ) )
          (List.init 40 Fun.id)
      in
      let%lwt count = User_store.count_records store in
      check int "all of them are there" 40 count ;
      let%lwt () = check_in_step "simultaneous" store in
      check_events "simultaneous" db store )

let test_simultaneous_swaps =
  with_repo (fun db store ->
      let%lwt commit = User_store.get_commit store in
      let swap_commit = fst (Option.get commit) in
      let race write =
        let%lwt results =
          Lwt_list.map_p
            (fun i ->
              match%lwt write i with
              | _ ->
                  Lwt.return 1
              | exception Errors.InvalidRequestError ("InvalidSwap", _) ->
                  Lwt.return 0 )
            (List.init 20 Fun.id)
        in
        check int "only one can win" 1 (List.fold_left ( + ) 0 results) ;
        Lwt.return_unit
      in
      let%lwt () =
        race (fun i -> write ~swap_commit [create (string_of_int i)])
      in
      let%lwt () = race (fun i -> write [create "same" ~n:i]) in
      let%lwt swap_record =
        User_store.get_record_cid store (collection ^ "/same")
      in
      let%lwt () =
        race (fun i -> write [update "same" ?swap_record ~n:(100 + i)])
      in
      let%lwt () = race (fun _ -> write [delete "same"]) in
      let%lwt count = User_store.count_records store in
      check int "records" 1 count ;
      let%lwt () = check_in_step "swaps" store in
      check_events "swaps" db store )

let post db handler nsid body =
  let access_token, _ = Jwt.generate_jwt did in
  let req =
    Dream.request ~method_:`POST ~target:("/xrpc/" ^ nsid)
      ~headers:
        [ ("Authorization", "Bearer " ^ access_token)
        ; ("Content-Type", "application/json") ]
      body
  in
  let%lwt response = handler ({req; db} : Xrpc.init) in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), body)

(* putRecord works out whether to create or to update, so it can't fail because the
   record appeared in the meantime *)
let test_simultaneous_puts =
  with_repo (fun db store ->
      let put n =
        post db Api.Repo.PutRecord.handler "com.atproto.repo.putRecord"
          (Printf.sprintf
             {|{"repo": "%s", "collection": "%s", "rkey": "self",
                "record": {"n": %d}}|}
             did collection n )
      in
      let%lwt responses =
        Lwt_list.map_p (fun i -> put (i mod 10)) (List.init 30 Fun.id)
      in
      List.iter (fun (status, body) -> check int body 200 status) responses ;
      let%lwt () = check_in_step "puts" store in
      let%lwt () = check_events "puts" db store in
      let%lwt events = commit_events db in
      let count action =
        List.concat_map (fun (e : Sequencer.Types.commit_evt) -> e.ops) events
        |> List.filter (fun (op : Sequencer.Types.commit_evt_op) ->
            op.action = action )
        |> List.length
      in
      check int "created once" 1 (count `Create) ;
      (* saving the same thing again writes nothing *)
      let%lwt status, body = put 100 in
      check int body 200 status ;
      let%lwt before = snapshot db store in
      let%lwt responses = Lwt_list.map_p (fun _ -> put 100) [1; 2; 3] in
      List.iter
        (fun (status, body) ->
          check int body 200 status ;
          check bool "no commit" false
            Yojson.Safe.Util.(
              List.mem "commit" (keys (Yojson.Safe.from_string body)) ) )
        responses ;
      let%lwt after = snapshot db store in
      check (list (list string)) "unchanged" before after ;
      Lwt.return_unit )

let test_moved_blobs =
  with_repo (fun db store ->
      let exists name cid =
        let%lwt blob = User_store.get_blob store cid in
        check bool (name ^ " is kept") true (blob <> None) ;
        Lwt.return_unit
      in
      let deleted name cid =
        let%lwt blob = User_store.get_blob_metadata store cid in
        check bool (name ^ " is deleted") true (blob = None) ;
        wait_until (name ^ "'s file is deleted") (fun () -> not (has_file cid))
      in
      let%lwt x = upload store "x" in
      let%lwt y = upload store "y" in
      let batch name writes =
        let%lwt () = write_ writes in
        (* give a file time to be deleted by mistake *)
        let%lwt () = Lwt_unix.sleep 0.02 in
        let%lwt () = check_in_step name store in
        check_events name db store
      in
      let%lwt () = batch "create" [create "a" ~blobs:[x]] in
      let%lwt () = batch "move" [delete "a"; create "b" ~blobs:[x]] in
      let%lwt () = exists "x" x in
      let%lwt () =
        batch "move, other order" [create "c" ~blobs:[x]; delete "b"]
      in
      let%lwt () = exists "x" x in
      let%lwt () =
        batch "replaced" [update "c" ~blobs:[y]; create "d" ~blobs:[x]]
      in
      let%lwt () = exists "x" x in
      let%lwt () = exists "y" y in
      let%lwt () =
        batch "swapped" [update "c" ~blobs:[x]; update "d" ~blobs:[y]]
      in
      let%lwt () = exists "x" x in
      let%lwt () = exists "y" y in
      let%lwt () = batch "recreated" [delete "c"; create "c" ~blobs:[x]] in
      let%lwt () = exists "x" x in
      let%lwt () =
        batch "changed and changed back" [update "c"; update "c" ~blobs:[x]]
      in
      let%lwt () = exists "x" x in
      let%lwt () = batch "shared" [create "e" ~blobs:[x; y; x]] in
      let%lwt () = batch "one is left" [delete "c"; delete "d"] in
      let%lwt () = exists "x" x in
      let%lwt () = exists "y" y in
      let%lwt () = batch "no longer used" [update "e" ~blobs:[y]] in
      let%lwt () = deleted "x" x in
      let%lwt () = exists "y" y in
      (* only ever used in the middle of a batch *)
      let%lwt z = upload store "z" in
      let%lwt () =
        batch "never used" [create "f" ~blobs:[z]; delete "f"; delete "e"]
      in
      let%lwt () = deleted "y" y in
      exists "z" z )

(* accounts whose old records haven't been searched for blobs yet *)
let test_unknown_refs =
  with_repo (fun _ store ->
      let marker = "schema_migrations WHERE name = 'backfill_blob_refs'" in
      let%lwt x = upload store "x" in
      let%lwt () = write_ [create "a" ~blobs:[x]; create "b" ~blobs:[x]] in
      let%lwt () = execute store.db ("DELETE FROM " ^ marker) in
      let%lwt () =
        execute store.db
          (Printf.sprintf "DELETE FROM blobs_records WHERE record_path = '%s/b'"
             collection )
      in
      let%lwt () = write_ [delete "a"] in
      let%lwt () = Lwt_unix.sleep 0.02 in
      let%lwt blob = User_store.get_blob store x in
      check bool "b's blob is kept" true (blob <> None) ;
      let%lwt _ = User_store.backfill_blob_refs store.db in
      let%lwt () = write_ [delete "b"] in
      wait_until "deleted once it's known to be unused" (fun () ->
          not (has_file x) ) )

(* everything that writes to the store waits for its turn *)
let test_turns =
  with_repo (fun _ store ->
      let%lwt a = upload store "a" in
      let%lwt b = upload store "b" in
      let%lwt repo = Repository.load did in
      let turn, end_turn = Lwt.wait () in
      let holder = User_store.with_write_lock store (fun () -> turn) in
      let writers =
        [ ("apply_writes", write_ [create "one"])
        ; ("put_blob", upload store "c" |> Lwt.map ignore)
        ; ("put_blobs", User_store.put_blobs store [(a, "text/html", "local")])
        ; ("delete_blob", User_store.delete_blob store b)
        ; ("update_blob_storage", User_store.update_blob_storage store a Local)
        ; ( "rebuild_mst"
          , Repository.rebuild_mst repo
            |> Lwt.map Result.get_ok |> Lwt.map ignore ) ]
      in
      let%lwt () = Lwt_unix.sleep 0.1 in
      List.iter
        (fun (name, writer) ->
          check bool (name ^ " waits") true (Lwt.is_sleeping writer) )
        writers ;
      (* another account doesn't have to *)
      let other = {store with did= did ^ "2"} in
      let%lwt () =
        User_store.with_write_lock other (fun () -> Lwt.return_unit)
      in
      Lwt.wakeup_later end_turn () ;
      let%lwt () = Lwt.join (holder :: List.map snd writers) in
      check_in_step "afterwards" store )

(* a file that was just uploaded can't be deleted along with an old record *)
let test_blob_uploaded_again =
  with_repo (fun _ store ->
      Lwt_list.iter_s
        (fun i ->
          let data = Printf.sprintf "again %d" (i mod 5) in
          let rkey = string_of_int i in
          let%lwt blob = upload store data in
          let%lwt () = write_ [create rkey ~blobs:[blob]] in
          let%lwt _ = Lwt.both (write_ [delete rkey]) (upload store data) in
          (* whatever was first, the file is there if the blob is *)
          let%lwt () = Lwt_unix.sleep 0.005 in
          let%lwt stored = User_store.get_blob_metadata store blob in
          let exists = stored <> None in
          wait_until (Printf.sprintf "file exists: %b" exists) (fun () ->
              has_file blob = exists ) )
        (List.init 60 Fun.id) )

let fails name f =
  match%lwt f () with
  | _ ->
      failf "%s: should have failed" name
  | exception Caqti_error.Exn _ ->
      Lwt.return_unit

let failing_trigger table event =
  Printf.sprintf
    "CREATE TRIGGER fail BEFORE %s ON %s BEGIN SELECT RAISE(ABORT, 'failed'); \
     END"
    event table

let test_failure_while_saving =
  with_repo (fun db store ->
      let%lwt a = upload store "a" in
      let%lwt b = upload store "b" in
      let%lwt () = write_ [create "one" ~blobs:[a]; create "two"] in
      let%lwt sub = Sequencer.Bus.subscribe () in
      let writes = [create "new" ~blobs:[b]; delete "one"; update "two"] in
      let unaffected name =
        let%lwt before = snapshot db store in
        let%lwt () = fails name (fun () -> write writes) in
        let%lwt after = snapshot db store in
        check (list (list string)) (name ^ ": nothing changes") before after ;
        check bool (name ^ ": nothing is published") true (Queue.is_empty sub.q) ;
        check bool
          (name ^ ": blobs are still there")
          true
          (has_file a && has_file b) ;
        check_in_step name store
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun (table, event) ->
            let%lwt () = execute store.db (failing_trigger table event) in
            let%lwt () = unaffected (event ^ " " ^ table) in
            execute store.db "DROP TRIGGER fail" )
          [ ("mst", "INSERT")
          ; ("records", "INSERT")
          ; ("records", "DELETE")
          ; ("blobs_records", "INSERT")
          ; ("blobs_records", "DELETE")
          ; ("blobs", "DELETE")
          ; ("repo_commit", "UPDATE")
          ; ("pending_events", "INSERT") ]
      in
      (* a foreign key that's only checked at the very end *)
      let%lwt () =
        execute store.db
          "CREATE TABLE late (path TEXT REFERENCES records(path) DEFERRABLE \
           INITIALLY DEFERRED)"
      in
      let%lwt () =
        execute store.db
          "CREATE TRIGGER fail AFTER UPDATE ON repo_commit BEGIN INSERT INTO \
           late VALUES ('missing'); END"
      in
      let%lwt () = unaffected "commit" in
      let%lwt () = execute store.db "DROP TRIGGER fail" in
      let%lwt () = Sequencer.Bus.unsubscribe sub in
      let%lwt () = write_ writes in
      let%lwt () = check_in_step "afterwards" store in
      check_events "afterwards" db store )

(* the firehose is in another database, which can fail on its own, or the process
   can stop before it gets there *)
let test_late_events =
  with_repo (fun db store ->
      let pending () = User_store.list_pending_events store in
      let count_events () = commit_events db |> Lwt.map List.length in
      let break () = execute db (failing_trigger "firehose" "INSERT") in
      let repair () = execute db "DROP TRIGGER fail" in
      let%lwt () = write_ [create "one"] in
      let%lwt sub = Sequencer.Bus.subscribe () in
      let%lwt () = break () in
      (* it's saved, so it's a success *)
      let%lwt () = write_ [create "two"] in
      let%lwt () = check_in_step "saved" store in
      let%lwt events = pending () in
      check int "saved: one is pending" 1 (List.length events) ;
      check bool "saved: nothing is published" true (Queue.is_empty sub.q) ;
      (* later events can't go first *)
      let%lwt before = snapshot db store in
      let%lwt () = fails "refused" (fun () -> write [create "three"]) in
      let%lwt after = snapshot db store in
      check (list (list string)) "refused: nothing changes" before after ;
      let%lwt () = repair () in
      let%lwt () = write_ [create "four"] in
      let%lwt () = check_events "next write" db store in
      let%lwt count = count_events () in
      check int "next write: events" 3 count ;
      check int "next write: published" 2 (Queue.length sub.q) ;
      let%lwt events = pending () in
      check int "next write: none are pending" 0 (List.length events) ;
      (* it doesn't take another write *)
      let%lwt () = break () in
      let%lwt () = write_ [create "five"] in
      let%lwt () = repair () in
      let%lwt repo = Repository.load did in
      let%lwt () = Repository.retry_announcing ~delay:0. repo db in
      let%lwt () = check_events "retried" db store in
      let%lwt count = count_events () in
      check int "retried: events" 4 count ;
      let%lwt () = Repository.retry_announcing ~delay:0. repo db in
      let%lwt again = count_events () in
      check int "only announced once" count again ;
      (* one that can't be read isn't in the way *)
      let%lwt () =
        execute store.db "INSERT INTO pending_events VALUES ('3zzz', 'junk')"
      in
      let%lwt () = write_ [create "six"] in
      let%lwt events = pending () in
      check int "unreadable: none are pending" 0 (List.length events) ;
      let%lwt () = check_events "unreadable" db store in
      (* deleted accounts don't have commits anymore *)
      let%lwt () = break () in
      let%lwt () = write_ [create "seven"] in
      let%lwt () = repair () in
      let%lwt () =
        execute db (Printf.sprintf "DELETE FROM actors WHERE did = '%s'" did)
      in
      let%lwt count = count_events () in
      let%lwt () = Repository.retry_announcing ~delay:0. repo db in
      let%lwt after = count_events () in
      check int "deleted: not announced" count after ;
      Sequencer.Bus.unsubscribe sub )

let delete_file path = try Sys.remove path with Sys_error _ -> ()

(* a server that stopped before it could announce a commit does so when it's
   started again, without waiting for the account's next write *)
let test_leftover_events =
  with_repo (fun db store ->
      let path = Util.Constants.user_db_filepath in
      (* these come before it, and shouldn't be in the way *)
      let others = List.map (( ^ ) "did:plc:a") ["a"; "b"; "c"; "d"] in
      let leave_event did (store : User_store.t) =
        delete_file (path did) ;
        execute store.db (Printf.sprintf "VACUUM INTO '%s'" (path did))
      in
      Util.mkfile_p (path did) ~perm:0o644 ;
      Lwt.finalize
        (fun () ->
          let%lwt () =
            Lwt_list.iter_s
              (fun did ->
                Data_store.create_actor db ~did ~handle:(did ^ ".invalid")
                  ~email:(did ^ "@example.invalid") ~password:"test-only"
                  ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
                  ~kem_key:"" )
              others
          in
          let no_file, empty, junk, deactivated =
            match others with [a; b; c; d] -> (a, b, c, d) | _ -> assert false
          in
          let%lwt () = write_ [create "one"] in
          let%lwt () = execute db (failing_trigger "firehose" "INSERT") in
          let%lwt () = write_ [create "two"] in
          let%lwt () = execute db "DROP TRIGGER fail" in
          Util.mkfile_p (path empty) ~perm:0o644 ;
          Out_channel.with_open_bin (path junk) (fun oc ->
              Out_channel.output_string oc (String.make 8192 'x') ) ;
          let%lwt () = leave_event deactivated store in
          let%lwt () = Data_store.deactivate_actor deactivated db in
          let%lwt () = leave_event did store in
          (* as if it was just started *)
          Hashtbl.remove User_store.pool_cache did ;
          let%lwt before = commit_events db in
          let%lwt () =
            Lwt_list.iter_s
              (fun (did, expected) ->
                let%lwt found = User_store.has_pending_events did in
                check bool ("has events: " ^ did) expected found ;
                check bool ("isn't opened: " ^ did) false
                  (Hashtbl.mem User_store.pool_cache did) ;
                Lwt.return_unit )
              [ (did, true)
              ; (deactivated, true)
              ; (no_file, false)
              ; (empty, false) ]
          in
          (* it could be a new store that's just being opened *)
          let%lwt look =
            User_store.with_connect_lock did (fun () ->
                let look = User_store.has_pending_events did in
                let%lwt () = Lwt_unix.sleep 0.05 in
                check bool "waits" true (Lwt.is_sleeping look) ;
                Lwt.return (fun () -> look) )
          in
          let%lwt _ = look () in
          let%lwt () = Repository.announce_all_pending db in
          let%lwt after = commit_events db in
          check int "announced" (List.length before + 1) (List.length after) ;
          let%lwt reopened = User_store.connect did in
          let%lwt () = check_events "announced" db reopened in
          let%lwt found = User_store.has_pending_events did in
          check bool "not pending anymore" false found ;
          let%lwt found = User_store.has_pending_events deactivated in
          check bool "pending until it's activated" true found ;
          let%lwt () = Repository.announce_all_pending db in
          let%lwt again = commit_events db in
          check int "only once" (List.length after) (List.length again) ;
          let%lwt () = Caqti_lwt_unix.Pool.drain reopened.db in
          Hashtbl.replace User_store.pool_cache did store ;
          (* the original still has it *)
          let%lwt () = execute db (failing_trigger "firehose" "INSERT") in
          let%lwt () = Repository.announce_all_pending db in
          let%lwt () = execute db "DROP TRIGGER fail" in
          let%lwt events = User_store.list_pending_events store in
          check int "stays pending if it fails" 1 (List.length events) ;
          (* and is tried again after a second *)
          Lwt_unix.sleep 1.2 )
        (fun () ->
          List.iter
            (fun did ->
              Hashtbl.remove User_store.pool_cache did ;
              List.iter
                (fun suffix -> delete_file (path did ^ suffix))
                [""; "-wal"; "-shm"] )
            others ;
          List.iter
            (fun suffix -> delete_file (path did ^ suffix))
            [""; "-wal"; "-shm"] ;
          Hashtbl.replace User_store.pool_cache did store ;
          Lwt.return_unit ) )

(* the account can change while a write waits for its turn *)
let test_account_changes =
  with_repo (fun db store ->
      let account_events () = query db "SELECT t FROM firehose ORDER BY seq" in
      let blobs_dir = Util.Constants.user_blobs_location did in
      let waiting f =
        let turn, end_turn = Lwt.wait () in
        let holder = User_store.with_write_lock store (fun () -> turn) in
        let change = f () in
        let writer =
          let%lwt result = Lwt_result.catch (fun () -> write [create "late"]) in
          Lwt.return result
        in
        let uploader =
          Lwt_result.catch (fun () -> upload store "late upload")
        in
        let importer =
          Lwt_result.catch (fun () ->
              let cid = blob_cid "late import" in
              let%lwt _ =
                Blob_store.put ~did ~cid ~data:(Bytes.of_string "late import")
              in
              User_store.put_blobs store [(cid, "text/plain", "local")] )
        in
        let%lwt () = Lwt_unix.sleep 0.1 in
        let waits = Lwt.is_sleeping in
        let all_wait =
          waits change && waits writer && waits uploader && waits importer
        in
        Lwt.wakeup_later end_turn () ;
        let%lwt () = holder in
        check bool "all of them wait" true all_wait ;
        let%lwt () = change in
        let%lwt writer = writer in
        let%lwt uploader = uploader in
        let%lwt importer = importer in
        Lwt.return (writer, uploader, importer)
      in
      let refused name error = function
        | Error (Errors.InvalidRequestError (actual, _)) ->
            check string name error actual
        | Error exn ->
            raise exn
        | Ok _ ->
            failf "%s: should have been refused" name
      in
      let%lwt () = write_ [create "one"] in
      let%lwt before = commit_events db |> Lwt.map List.length in
      let%lwt writer, uploader, importer =
        waiting (fun () ->
            Api.Server.DeactivateAccount.deactivate_account ~did db
            |> Lwt.map ignore )
      in
      refused "deactivated: write" "RepoDeactivated" writer ;
      (* an account that's moving here isn't active yet *)
      check bool "deactivated: upload" true (Result.is_ok uploader) ;
      check bool "deactivated: import" true (Result.is_ok importer) ;
      let%lwt after = commit_events db |> Lwt.map List.length in
      check int "deactivated: no commits" before after ;
      let%lwt () = Data_store.activate_actor did db in
      let%lwt () = write_ [create "two"] in
      let%lwt () = check_in_step "activated" store in
      let%lwt () = check_events "activated" db store in
      let%lwt writer, uploader, importer =
        waiting (fun () ->
            Api.Server.DeleteAccount.delete_account ~did db |> Lwt.map ignore )
      in
      refused "deleted: write" "RepoNotFound" writer ;
      refused "deleted: upload" "RepoNotFound" uploader ;
      refused "deleted: import" "RepoNotFound" importer ;
      check bool "deleted: no blobs" false (Sys.file_exists blobs_dir) ;
      let%lwt uploader = Lwt_result.catch (fun () -> upload store "later") in
      refused "deleted before: upload" "RepoNotFound" uploader ;
      check bool "deleted before: no blobs" false (Sys.file_exists blobs_dir) ;
      let%lwt events = account_events () in
      check string "nothing comes after its last event" "#account"
        (List.nth events (List.length events - 1)) ;
      Lwt.return_unit )

let test_s3_timeout () =
  Lwt_main.run
    (let started = Unix.gettimeofday () in
     let%lwt () =
       match%lwt
         Blob_store.with_s3_timeout 0.05 (fun () -> Lwt_unix.sleep 3.)
       with
       | () ->
           fail "should have given up"
       | exception Failure _ ->
           Lwt.return_unit
     in
     check bool "gives up" true (Unix.gettimeofday () -. started < 1.) ;
     let%lwt result =
       Blob_store.with_s3_timeout 3. (fun () ->
           let%lwt () = Lwt_unix.sleep 0.05 in
           Lwt.return 1 )
     in
     check int "answer" 1 result ;
     Lwt.return_unit )

(* the locks don't keep out other processes, like the rebuild-mst command *)
let test_other_process =
  with_repo (fun db store ->
      let%lwt () = write_ [create "one"] in
      (* takes no lock, because a lock in another process would be a different one *)
      let written = ref 0 in
      let write_from_elsewhere () =
        incr written ;
        let other = User_store.{store with did= did ^ "elsewhere"} in
        let%lwt repo = Repository.load did in
        Repository.apply_writes {repo with db= other}
          [create (Printf.sprintf "elsewhere-%d" !written)]
          None
        |> Lwt.map ignore
      in
      let attempts = ref 0 in
      let plan ~times writes ~current_commit:_ =
        (* a plan is made before its writes are checked, and saved later, so writing
           here comes between reading the commit and replacing it *)
        incr attempts ;
        let%lwt () =
          if !attempts <= times then write_from_elsewhere ()
          else Lwt.return_unit
        in
        Lwt.return (Ok writes : (_, unit) result)
      in
      let%lwt repo = Repository.load did in
      let%lwt result =
        Repository.apply_planned_writes repo
          (plan ~times:2 [create "two"; delete "one"])
          None
      in
      check bool "written" true (Result.is_ok result) ;
      check int "started over" 3 !attempts ;
      let%lwt records = User_store.get_all_record_cids store in
      check (list string) "nothing is lost"
        (List.map
           (( ^ ) (collection ^ "/"))
           ["elsewhere-1"; "elsewhere-2"; "two"] )
        (List.map fst records |> List.sort compare) ;
      let%lwt () = check_in_step "elsewhere" store in
      let%lwt () = check_events "elsewhere" db store in
      (* what was swapped has changed by then *)
      attempts := 0 ;
      let%lwt commit = User_store.get_commit store in
      let%lwt () =
        refuses "swapCommit" (fun () ->
            Repository.apply_planned_writes repo
              (plan ~times:1 [create "three"])
              (Option.map fst commit) )
      in
      (* it can't go on forever *)
      attempts := 0 ;
      let%lwt () =
        match%lwt
          Repository.apply_planned_writes repo
            (plan ~times:1000 [create "three"])
            None
        with
        | _ ->
            fail "should have given up"
        | exception Failure _ ->
            Lwt.return_unit
      in
      let%lwt () = check_in_step "given up" store in
      check_events "given up" db store )

let test_whole_repo =
  with_repo (fun db store ->
      let%lwt () = write_ (List.init 50 (fun i -> create (string_of_int i))) in
      let%lwt repo = Repository.load did in
      let%lwt () =
        match%lwt Repository.put_initial_commit repo with
        | _ ->
            fail "replaced a repo with an empty one"
        | exception Failure _ ->
            check_in_step "second initial commit" store
      in
      let%lwt () =
        execute store.db
          "CREATE TRIGGER fail BEFORE UPDATE ON repo_commit BEGIN SELECT \
           RAISE(ABORT, 'failed'); END"
      in
      let%lwt before = snapshot db store in
      let%lwt result = Repository.rebuild_mst repo in
      check bool "failed" true (Result.is_error result) ;
      let%lwt after = snapshot db store in
      check (list (list string)) "failed rebuild" before after ;
      let%lwt () = execute store.db "DROP TRIGGER fail" in
      (* rebuilding while it's being written to *)
      let%lwt () =
        Lwt.join
          ( Lwt_list.iter_p
              (fun i -> write_ [create (Printf.sprintf "new-%d" i)])
              (List.init 20 Fun.id)
          :: List.init 5 (fun _ ->
              Repository.rebuild_mst repo
              |> Lwt_result.get_exn |> Lwt.map ignore ) )
      in
      let%lwt count = User_store.count_records store in
      check int "records" 70 count ;
      check_in_step "rebuilt" store )

(* repos that got out of step before *)
let test_already_out_of_step =
  with_repo (fun _ store ->
      let%lwt () = write_ [create "one"; create "two"; create "three"] in
      let path = ( ^ ) (collection ^ "/") in
      (* records that aren't in the tree *)
      let%lwt _ =
        User_store.put_record store (`LexMap (value 1)) (path "row")
      in
      let%lwt _ =
        User_store.put_record store (`LexMap (value 1)) (path "row2")
      in
      (* and the other way around *)
      let%lwt () =
        execute store.db
          (Printf.sprintf "DELETE FROM records WHERE path IN ('%s', '%s')"
             (path "one") (path "two") )
      in
      (* writing to them fixes them *)
      let%lwt () =
        write_ [delete "row"; update "row2"; create "one"; create "two"]
      in
      check_in_step "fixed" store )

let test_locks () =
  let locks = Util.Keyed_lock.create () in
  let running = ref 0 in
  let lock ?(fails = false) key =
    Util.Keyed_lock.with_lock locks key (fun () ->
        incr running ;
        let%lwt () = Lwt_unix.sleep 0.01 in
        let count = !running in
        decr running ;
        if fails then failwith "failed" else Lwt.return count )
  in
  let count = check int in
  Lwt_main.run
    (let first = lock ~fails:true "a" in
     let second = lock "a" in
     let%lwt () =
       match%lwt first with
       | _ ->
           fail "should have failed"
       | exception Failure _ ->
           Lwt.return_unit
     in
     (* the second one has the lock by now *)
     let%lwt third = lock "a" and second = second in
     count "second" 1 second ;
     count "third" 1 third ;
     let%lwt one = lock "a" and other = lock "b" in
     count "different keys" 3 (one + other) ;
     count "no locks are left" 0 (Hashtbl.length locks) ;
     Lwt.return_unit )

(* waking up the next in line can run it to the end, along with whatever follows,
   before the previous one is done *)
let test_replaced_lock () =
  let locks = Util.Keyed_lock.create () in
  let lock f = Util.Keyed_lock.with_lock locks "a" f in
  let first, finish_first = Lwt.wait () in
  let third, finish_third = Lwt.wait () in
  let running = ref 0 in
  let exclusive wait () =
    incr running ;
    check int "one at a time" 1 !running ;
    let%lwt () = wait in
    decr running ; Lwt.return_unit
  in
  let one = lock (exclusive first) in
  let two = lock (exclusive Lwt.return_unit) in
  let three = Lwt.bind two (fun () -> lock (exclusive third)) in
  Lwt.wakeup finish_first () ;
  let four = lock (exclusive Lwt.return_unit) in
  check bool "fourth waits for the third" true (Lwt.is_sleeping four) ;
  Lwt.wakeup finish_third () ;
  Lwt_main.run (Lwt.join [one; two; three; four]) ;
  check int "no locks are left" 0 (Hashtbl.length locks)

let () =
  run "apply writes"
    [ ( "batches"
      , [ test_case "failed batches" `Quick test_failed_batches
        ; test_case "writes see each other" `Quick test_writes_see_each_other
        ; test_case "moved blobs" `Quick test_moved_blobs
        ; test_case "unknown refs" `Quick test_unknown_refs
        ; test_case "failure while saving" `Quick test_failure_while_saving
        ; test_case "late events" `Quick test_late_events
        ; test_case "leftover events" `Quick test_leftover_events
        ; test_case "already out of step" `Quick test_already_out_of_step ] )
    ; ( "simultaneous"
      , [ test_case "writes" `Quick test_simultaneous_writes
        ; test_case "swaps" `Quick test_simultaneous_swaps
        ; test_case "puts" `Quick test_simultaneous_puts
        ; test_case "turns" `Quick test_turns
        ; test_case "uploading a deleted blob again" `Quick
            test_blob_uploaded_again
        ; test_case "account changes" `Quick test_account_changes
        ; test_case "another process" `Quick test_other_process
        ; test_case "whole repo" `Quick test_whole_repo ] )
    ; ( "locks"
      , [ test_case "one at a time" `Quick test_locks
        ; test_case "replaced" `Quick test_replaced_lock
        ; test_case "s3 timeout" `Quick test_s3_timeout ] ) ]
