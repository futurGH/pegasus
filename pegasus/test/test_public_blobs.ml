open Alcotest
open Pegasus

let did = "did:plc:publicblobstest"

let temp_db store =
  let path = Filename.temp_file "pegasus-public-blobs-test" ".db" in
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

let backfill store =
  let%lwt backfilled = User_store.backfill_blob_refs store.User_store.db in
  check bool "backfilled" true backfilled ;
  Lwt.return_unit

(* handlers look their databases up themselves, so put ours where they look.
   connecting normally runs the backfill, unless it fails *)
let with_repo ?(backfilled = true) f () =
  Lwt_main.run
    (let%lwt db, remove_db = temp_db Data_store in
     let%lwt user_db, remove_user_db = temp_db User_store in
     let store = User_store.{did; db= user_db} in
     Lwt.finalize
       (fun () ->
         Data_store.pool := Some db ;
         Hashtbl.replace User_store.pool_cache did store ;
         let%lwt () =
           Data_store.create_actor db ~did ~handle:"blobs-test.invalid"
             ~email:"test@example.invalid" ~password:"test-only"
             ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
         in
         let%lwt repo = Repository.load did in
         let%lwt _ = Repository.put_initial_commit repo in
         let%lwt () = if backfilled then backfill store else Lwt.return_unit in
         f db store )
       (fun () ->
         let%lwt cids = User_store.list_blobs store ~limit:1000 ~cursor:"" in
         let%lwt () = Lwt_list.iter_s (User_store.delete_blob store) cids in
         Data_store.pool := None ;
         Hashtbl.remove User_store.pool_cache did ;
         let%lwt () = remove_db () in
         remove_user_db () ) )

let call db path handler =
  let req = Dream.request ~target:("/xrpc/" ^ path) "" in
  let%lwt response = handler ({req; db} : Xrpc.init) in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), body)

let get_blob db cid =
  call db
    (Printf.sprintf "com.atproto.sync.getBlob?did=%s&cid=%s" did
       (Cid.to_string cid) )
    Api.Sync.GetBlob.handler

let list_blobs ?(params = "") db =
  let%lwt status, body =
    call db
      (Printf.sprintf "com.atproto.sync.listBlobs?did=%s%s" did params)
      Api.Sync.ListBlobs.handler
  in
  check int "listBlobs succeeds" 200 status ;
  Lwt.return
    Yojson.Safe.Util.(
      Yojson.Safe.from_string body
      |> member "cids" |> to_list |> List.map to_string )

let upload store data =
  User_store.put_blob store
    (Cid.create Raw (Bytes.of_string data))
    "text/plain" (Bytes.of_string data)

let collection = "app.test.file"

let record blobs =
  let blob cid =
    `Assoc
      [ ("$type", `String "blob")
      ; ("ref", Cid.to_yojson cid)
      ; ("mimeType", `String "text/plain")
      ; ("size", `Int 1) ]
  in
  Repository.Lex.repo_record_of_yojson
    (`Assoc
       [("$type", `String collection); ("files", `List (List.map blob blobs))]
    )
  |> Result.get_ok

let write (op : Repository.repo_write) =
  let%lwt repo = Repository.load did in
  let%lwt _ = Repository.apply_writes repo [op] None in
  Lwt.return_unit

let create rkey blobs =
  write
    (Repository.Create
       { type'= "com.atproto.repo.applyWrites#create"
       ; collection
       ; rkey= Some rkey
       ; value= record blobs } )

let update rkey blobs =
  write
    (Repository.Update
       { type'= "com.atproto.repo.applyWrites#update"
       ; collection
       ; rkey
       ; value= record blobs
       ; swap_record= None } )

let delete rkey =
  write
    (Repository.Delete
       { type'= "com.atproto.repo.applyWrites#delete"
       ; collection
       ; rkey
       ; swap_record= None } )

let check_served db cid data =
  let%lwt status, body = get_blob db cid in
  check (pair int string) "blob is served" (200, data) (status, body) ;
  Lwt.return_unit

let check_not_found db cid =
  let%lwt status, body = get_blob db cid in
  check int "blob is refused" 400 status ;
  check string "with the lexicon's error" "BlobNotFound"
    Yojson.Safe.Util.(
      Yojson.Safe.from_string body |> member "error" |> to_string ) ;
  Lwt.return_unit

let test_unused_blob_is_private =
  with_repo (fun db store ->
      let%lwt cid = upload store "unused" in
      let%lwt () = check_not_found db cid in
      let%lwt cids = list_blobs db in
      check (list string) "not listed" [] cids ;
      let%lwt all = User_store.list_blobs store ~limit:10 ~cursor:"" in
      check int "but still stored" 1 (List.length all) ;
      Lwt.return_unit )

let test_used_blob_is_served =
  with_repo (fun db store ->
      let%lwt cid = upload store "used" in
      let%lwt () = create "one" [cid] in
      let%lwt () = check_served db cid "used" in
      let%lwt cids = list_blobs db in
      check (list string) "listed" [Cid.to_string cid] cids ;
      Lwt.return_unit )

let test_unknown_blob =
  with_repo (fun db _ ->
      check_not_found db (Cid.create Raw (Bytes.of_string "never uploaded")) )

let test_malformed_cid =
  with_repo (fun db _ ->
      Lwt_list.iter_s
        (fun cid ->
          let%lwt status, _ =
            call db
              (Printf.sprintf "com.atproto.sync.getBlob?did=%s&cid=%s" did cid)
              Api.Sync.GetBlob.handler
          in
          check int ("bad cid: " ^ cid) 400 status ;
          Lwt.return_unit )
        [""; "nope"; String.make 59 'b'; String.make 59 '!'; "b%27%20OR%201=1"] )

let test_response_headers =
  with_repo (fun db store ->
      let data = Bytes.of_string "<p>hello</p>" in
      let%lwt cid =
        User_store.put_blob store (Cid.create Raw data) "text/html" data
      in
      let%lwt () = create "one" [cid] in
      let req =
        Dream.request
          ~target:
            (Printf.sprintf "/xrpc/com.atproto.sync.getBlob?did=%s&cid=%s" did
               (Cid.to_string cid) )
          ""
      in
      let%lwt response = Api.Sync.GetBlob.handler {req; db} in
      List.iter
        (fun (name, value) ->
          check (option string) name (Some value) (Dream.header response name) )
        [ ("Content-Type", "text/html")
        ; ("X-Content-Type-Options", "nosniff")
        ; ("Content-Security-Policy", "default-src 'none'; sandbox")
        ; ( "Content-Disposition"
          , Printf.sprintf {|attachment; filename="%s"|} (Cid.to_string cid) )
        ] ;
      Lwt.return_unit )

let test_empty_type =
  with_repo (fun db store ->
      let data = Bytes.of_string "no type" in
      let%lwt cid = User_store.put_blob store (Cid.create Raw data) "" data in
      let%lwt () = create "one" [cid] in
      let req =
        Dream.request
          ~target:
            (Printf.sprintf "/xrpc/com.atproto.sync.getBlob?did=%s&cid=%s" did
               (Cid.to_string cid) )
          ""
      in
      let%lwt response = Api.Sync.GetBlob.handler {req; db} in
      check (option string) "has a type" (Some "application/octet-stream")
        (Dream.header response "Content-Type") ;
      Lwt.return_unit )

let test_admin_viewer =
  with_repo (fun db store ->
      let%lwt cid = upload store "unused" in
      let view req =
        let%lwt () = Session.set_admin_authenticated req true in
        Api.Admin_.Blobs.view_handler {req; db}
      in
      let%lwt response =
        Dream.memory_sessions view
          (Dream.request
             ~target:
               (Printf.sprintf "/admin/blobs/view?did=%s&cid=%s" did
                  (Cid.to_string cid) )
             "" )
      in
      check int "shown to admins" 200
        (Dream.status_to_int (Dream.status response)) ;
      let policy =
        Dream.header response "Content-Security-Policy"
        |> Option.value ~default:"" |> String.split_on_char ';'
        |> List.map String.trim
      in
      (* videos need the page's origin to load, and scripts must never run *)
      check bool "sandboxed" true (List.mem "sandbox allow-same-origin" policy) ;
      check bool "nothing else is allowed" true
        (List.mem "default-src 'none'" policy) ;
      check bool "no scripts" false
        (List.exists (String.starts_with ~prefix:"script-src") policy) ;
      check (option string) "not cached by proxies"
        (Some "private, max-age=31536000")
        (Dream.header response "Cache-Control") ;
      Lwt.return_unit )

(* the did is used in a file name *)
let test_malformed_did =
  with_repo (fun db store ->
      let%lwt cid = upload store "used" in
      let%lwt () =
        Lwt_list.iter_s
          (fun did ->
            let refused connect =
              match%lwt connect did with
              | _ ->
                  Lwt.return_false
              | exception Errors.InvalidRequestError _ ->
                  Lwt.return_true
              | exception _ ->
                  Lwt.return_false
            in
            let%lwt connect = refused (User_store.connect ?create:None) in
            check bool ("connect " ^ did) true connect ;
            let%lwt readonly =
              refused (User_store.connect_readonly ?create:None)
            in
            check bool ("connect_readonly " ^ did) true readonly ;
            let%lwt status, _ =
              call db
                (Printf.sprintf "com.atproto.sync.getBlob?did=%s&cid=%s"
                   (Dream.to_percent_encoded did)
                   (Cid.to_string cid) )
                Api.Sync.GetBlob.handler
            in
            check int ("getBlob " ^ did) 400 status ;
            Lwt.return_unit )
          [ ""
          ; "../pegasus"
          ; "did:plc:../../pegasus"
          ; "did:plc:abc/def"
          ; "did:plc:abc?mode=memory"
          ; "did:plc:abc\000" ]
      in
      Lwt.return_unit )

let test_update_and_delete =
  with_repo (fun db store ->
      let%lwt kept = upload store "kept" in
      let%lwt dropped = upload store "dropped" in
      let%lwt added = upload store "added" in
      let%lwt () = create "one" [kept; dropped] in
      let%lwt () = update "one" [kept; added] in
      let%lwt () = check_served db kept "kept" in
      let%lwt () = check_served db added "added" in
      let%lwt () = check_not_found db dropped in
      let%lwt () = delete "one" in
      let%lwt () = check_not_found db kept in
      let%lwt cids = list_blobs db in
      check (list string) "nothing left to list" [] cids ;
      Lwt.return_unit )

let test_shared_blob_outlives_one_record =
  with_repo (fun db store ->
      let%lwt cid = upload store "shared" in
      let%lwt () = create "one" [cid] in
      let%lwt () = create "two" [cid] in
      let%lwt () = delete "one" in
      let%lwt () = check_served db cid "shared" in
      let%lwt cids = list_blobs db in
      check (list string) "listed once" [Cid.to_string cid] cids ;
      Lwt.return_unit )

let test_pages_skip_unused_blobs =
  with_repo (fun db store ->
      let%lwt cids =
        Lwt_list.map_s
          (fun i -> upload store (string_of_int i))
          (List.init 9 Fun.id)
      in
      let used = List.filteri (fun i _ -> i mod 2 = 0) cids in
      let%lwt () = create "one" used in
      let rec pages cursor acc =
        let params =
          "&limit=2"
          ^ Option.fold ~none:"" ~some:(fun c -> "&cursor=" ^ c) cursor
        in
        match%lwt list_blobs ~params db with
        | [] ->
            Lwt.return acc
        | page ->
            pages (Mist.Util.last page) (acc @ page)
      in
      let%lwt listed = pages None [] in
      check (list string) "every used blob, once"
        (List.map Cid.to_string used |> List.sort String.compare)
        listed ;
      let%lwt since = list_blobs ~params:"&since=2222222222222" db in
      check (list string) "same with since" listed since ;
      Lwt.return_unit )

let put_raw store path value =
  let data = Dag_cbor.encode_yojson value in
  (* the importer's own insert, which doesn't store data as a blob *)
  Util.Sqlite.use_pool store.User_store.db
    (User_store.Bulk.put_records
       [(path, Cid.create Dcbor data, data, Mist.Tid.now ())] )

let typed cid = Repository.Lex.repo_record_to_yojson (record [cid])

let execute store sql =
  Util.Sqlite.use_pool store.User_store.db (fun conn ->
      Migrations.execute_raw conn sql )

(* how a repo imported by an old version looks: records, but no refs *)
let test_backfill =
  with_repo ~backfilled:false (fun db store ->
      let put_raw = put_raw store in
      (* more records than fit on one page *)
      let%lwt cids =
        Lwt_list.map_s
          (fun i ->
            let%lwt cid = upload store (Printf.sprintf "old %d" i) in
            let%lwt () =
              put_raw (Printf.sprintf "app.test.old/%03d" i) (typed cid)
            in
            Lwt.return cid )
          (List.init 450 Fun.id)
      in
      let%lwt untyped = upload store "untyped" in
      let%lwt () =
        put_raw "app.test.untyped/a"
          (`Assoc
             [ ( "image"
               , `Assoc
                   [ ("cid", `String (Cid.to_string untyped))
                   ; ("mimeType", `String "text/plain") ] ) ] )
      in
      let%lwt () =
        put_raw "app.test.malformed/a"
          (`Assoc
             [ ( "image"
               , `Assoc [("cid", `Int 1); ("mimeType", `String "text/plain")] )
             ] )
      in
      let%lwt unused = upload store "unused" in
      let%lwt () = backfill store in
      let%lwt () =
        Lwt_list.iteri_s
          (fun i cid -> check_served db cid (Printf.sprintf "old %d" i))
          cids
      in
      let%lwt () = check_served db untyped "untyped" in
      let%lwt () = check_not_found db unused in
      (* it only ever runs once *)
      let%lwt () = put_raw "app.test.later/a" (typed unused) in
      let%lwt () = backfill store in
      let%lwt () = check_not_found db unused in
      Lwt.return_unit )

(* older versions didn't look for blobs inside arrays, so some records have refs
   for only a part of their blobs *)
let test_backfill_partial_refs =
  with_repo ~backfilled:false (fun db store ->
      let%lwt video = upload store "video" in
      let%lwt captions = upload store "captions" in
      let blob cid =
        `Assoc
          [ ("$type", `String "blob")
          ; ("ref", Cid.to_yojson cid)
          ; ("mimeType", `String "text/plain")
          ; ("size", `Int 1) ]
      in
      let path = "app.bsky.feed.post/a" in
      let%lwt () =
        put_raw store path
          (`Assoc
             [ ( "embed"
               , `Assoc
                   [ ("$type", `String "app.bsky.embed.video")
                   ; ("video", blob video)
                   ; ( "captions"
                     , `List
                         [ `Assoc
                             [("lang", `String "en"); ("file", blob captions)]
                         ] ) ] ) ] )
      in
      let%lwt _ = User_store.put_blob_refs store path [video] in
      let%lwt () = backfill store in
      let%lwt () = check_served db video "video" in
      check_served db captions "captions" )

(* one odd record can't stop the others from being backfilled, or hide the blobs
   that are fine *)
let test_backfill_odd_records =
  with_repo ~backfilled:false (fun db store ->
      let%lwt before = upload store "before" in
      let%lwt beside = upload store "beside" in
      let%lwt inside = upload store "inside" in
      let%lwt stored_as_blob = upload store "stored as blob" in
      let%lwt after = upload store "after" in
      let%lwt () = put_raw store "app.test.odd/a" (typed before) in
      let malformed fields =
        `Assoc
          ( [("cid", Cid.to_yojson before); ("mimeType", `String "image/png")]
          @ fields )
      in
      let%lwt () =
        put_raw store "app.test.odd/b"
          (`Assoc
             [ ("good", typed beside)
             ; ("other", malformed [])
             ; ("another", malformed [("inner", typed inside)])
             ; ("type", `Assoc [("$type", `String "blob"); ("mimeType", `Null)])
             ] )
      in
      let%lwt () = put_raw store "app.test.odd/c" (typed stored_as_blob) in
      let%lwt () =
        execute store
          "UPDATE records SET data = CAST(data AS BLOB) WHERE path = \
           'app.test.odd/c'"
      in
      let%lwt () =
        execute store
          "INSERT INTO records (path, cid, since, data) VALUES \
           ('app.test.odd/d', 'x', 'x', 'mimeType, but not cbor'), \
           ('app.test.odd/e', 'x', 'x', '')"
      in
      let%lwt () = put_raw store "app.test.odd/f" (typed after) in
      let%lwt () = backfill store in
      let%lwt () = check_served db before "before" in
      let%lwt () = check_served db beside "beside" in
      let%lwt () = check_served db inside "inside" in
      let%lwt () = check_served db stored_as_blob "stored as blob" in
      check_served db after "after" )

(* a repo where a server would look for it, for tests that connect to it *)
let with_file f () =
  let did = "did:plc:publicblobsfiletest" in
  let file = Util.Constants.user_db_filepath did in
  let remove () =
    Hashtbl.remove User_store.pool_cache did ;
    List.iter
      (fun suffix -> try Sys.remove (file ^ suffix) with Sys_error _ -> ())
      [""; "-wal"; "-shm"]
  in
  remove () ;
  Util.mkfile_p file ~perm:0o644 ;
  Lwt_main.run
    (Lwt.finalize (fun () -> f did) (fun () -> remove () ; Lwt.return_unit))

let is_backfilled (store : User_store.t) =
  Util.Sqlite.use_pool store.db Migrations.Queries.get_applied_migrations
  |> Lwt.map
       (List.exists (fun (m : Migrations.migration) ->
            m.id = Migrations.first_code_migration ) )

let forget_backfill store =
  execute store
    (Printf.sprintf "DELETE FROM schema_migrations WHERE id = %d"
       Migrations.first_code_migration )

(* another process, like a backup, can be writing when the server starts *)
let test_backfill_waits_for_lock =
  with_file (fun did ->
      let%lwt store = User_store.connect ~create:true did in
      let%lwt () = forget_backfill store in
      let cid = Cid.create Raw (Bytes.of_string "old") in
      let%lwt () = put_raw store "app.test.old/a" (typed cid) in
      let locked, set_locked = Lwt.wait () in
      (* a pool only ever has one connection to an sqlite database *)
      let%lwt other =
        Util.Sqlite.connect (Util.Constants.user_db_location did)
      in
      let hold_lock =
        Util.Sqlite.use_pool other (fun conn ->
            Util.Sqlite.transact ~immediate:true conn (fun () ->
                Lwt.wakeup_later set_locked () ;
                let%lwt () = Lwt_unix.sleep 0.5 in
                Lwt.return_ok () ) )
      in
      let%lwt () = locked in
      let%lwt () = backfill store in
      let%lwt () = hold_lock in
      let%lwt () = Caqti_lwt_unix.Pool.drain other in
      let%lwt refs = User_store.list_missing_blobs store in
      check int "has the ref" 1 (List.length refs) ;
      Lwt.return_unit )

(* old blobs have to keep loading even if it never works *)
let test_backfill_is_retried =
  with_repo ~backfilled:false (fun db store ->
      let%lwt old = upload store "old" in
      let%lwt () = put_raw store "app.test.old/a" (typed old) in
      let%lwt used = upload store "used" in
      let%lwt () = create "one" [used] in
      let%lwt unused = upload store "unused" in
      let list_blobs () = list_blobs db |> Lwt.map (List.sort String.compare) in
      let sorted cids =
        List.map Cid.to_string cids |> List.sort String.compare
      in
      let%lwt () =
        execute store
          "CREATE TRIGGER fail BEFORE INSERT ON blobs_records BEGIN SELECT \
           RAISE(ABORT, 'disk full'); END"
      in
      let%lwt backfilled = User_store.backfill_blob_refs store.db in
      check bool "failed" false backfilled ;
      let retries = User_store.retry_backfill ~delay:0.05 store in
      let%lwt () = Lwt_unix.sleep 0.1 in
      let%lwt () = check_served db old "old" in
      let%lwt () = check_served db used "used" in
      let%lwt () = check_served db unused "unused" in
      let%lwt cids = list_blobs () in
      check (list string) "all listed" (sorted [old; used; unused]) cids ;
      let%lwt () =
        check_not_found db (Cid.create Raw (Bytes.of_string "never uploaded"))
      in
      check bool "still trying" true (Lwt.is_sleeping retries) ;
      let%lwt () = execute store "DROP TRIGGER fail" in
      let%lwt () = Lwt_unix.with_timeout 5. (fun () -> retries) in
      let%lwt () = check_served db old "old" in
      let%lwt () = check_served db used "used" in
      let%lwt () = check_not_found db unused in
      let%lwt cids = list_blobs () in
      check (list string) "used ones listed" (sorted [old; used]) cids ;
      Lwt.return_unit )

(* a full disk makes sqlite roll back before we do *)
let test_transaction_errors =
  with_repo (fun _ store ->
      let%lwt () =
        execute store
          "CREATE TRIGGER fail BEFORE INSERT ON records BEGIN SELECT \
           RAISE(ROLLBACK, 'disk full'); END"
      in
      let insert conn =
        Migrations.execute_raw conn
          "INSERT INTO records (path, cid, since, data) VALUES ('a', 'b', 'c', \
           'd')"
      in
      let fails name write =
        match%lwt
          Util.Sqlite.use_pool store.db (fun conn ->
              Util.Sqlite.transact conn (fun () -> write conn) )
        with
        | () ->
            failf "%s: committed" name
        | exception exn ->
            let error = Printexc.to_string exn in
            check bool
              (Printf.sprintf "%s says what went wrong: %s" name error)
              true
              (Util.str_contains ~affix:"disk full" error) ;
            Lwt.return_unit
      in
      let%lwt () = fails "error" insert in
      let%lwt () =
        fails "exception" (fun conn ->
            insert conn
            |> Lwt_result.map_error (fun e -> raise (Caqti_error.Exn e)) )
      in
      let%lwt () = execute store "DROP TRIGGER fail" in
      Util.Sqlite.use_pool store.db (fun conn ->
          Util.Sqlite.transact conn (fun () -> insert conn) ) )

(* the same, starting from the connection that a server makes *)
let test_connect_retries_backfill =
  with_file (fun did ->
      let%lwt store = User_store.connect ~create:true did in
      let%lwt done_ = is_backfilled store in
      check bool "done on the first connection" true done_ ;
      let%lwt () = forget_backfill store in
      let%lwt () =
        execute store
          "CREATE TRIGGER fail BEFORE INSERT ON schema_migrations BEGIN SELECT \
           RAISE(ABORT, 'disk full'); END"
      in
      Hashtbl.remove User_store.pool_cache did ;
      User_store.backfill_retry_delay := 0.05 ;
      let%lwt store = User_store.connect did in
      let%lwt done_ = is_backfilled store in
      check bool "connected without it" false done_ ;
      let%lwt () = execute store "DROP TRIGGER fail" in
      let rec wait tries =
        if%lwt is_backfilled store then Lwt.return_true
        else if tries = 0 then Lwt.return_false
        else
          let%lwt () = Lwt_unix.sleep 0.05 in
          wait (tries - 1)
      in
      let%lwt healed = wait 100 in
      check bool "done later, without reconnecting" true healed ;
      Lwt.return_unit )

(* a new sql file has to run even though this ran first *)
let test_migration_ids =
  with_repo ~backfilled:false (fun _ store ->
      let applied () =
        Util.Sqlite.use_pool store.db Migrations.Queries.get_applied_migrations
        |> Lwt.map (List.map (fun (m : Migrations.migration) -> m.id))
      in
      let%lwt sql = applied () in
      let%lwt () = backfill store in
      let%lwt all = applied () in
      check (list int) "separate from sql files"
        (sql @ [Migrations.first_code_migration])
        all ;
      check bool "sql ids are lower" true
        (List.for_all (fun id -> id < Migrations.first_code_migration) sql) ;
      match%lwt
        Migrations.run_code_migration store.db ~id:5 ~name:"test" (fun _ ->
            Lwt.return_ok () )
      with
      | () ->
          fail "used the id of an sql file"
      | exception Invalid_argument _ ->
          Lwt.return_unit )

let () =
  run "public blobs"
    [ ( "sync"
      , [ test_case "an unused blob is private" `Quick
            test_unused_blob_is_private
        ; test_case "a used blob is served" `Quick test_used_blob_is_served
        ; test_case "an unknown blob" `Quick test_unknown_blob
        ; test_case "malformed cids" `Quick test_malformed_cid
        ; test_case "response headers" `Quick test_response_headers
        ; test_case "a blob without a type" `Quick test_empty_type
        ; test_case "malformed dids" `Quick test_malformed_did
        ; test_case "updating and deleting a record" `Quick
            test_update_and_delete
        ; test_case "a blob used by two records" `Quick
            test_shared_blob_outlives_one_record
        ; test_case "paging" `Quick test_pages_skip_unused_blobs ] )
    ; ("admin", [test_case "viewer" `Quick test_admin_viewer])
    ; ( "backfill"
      , [ test_case "records from old imports" `Quick test_backfill
        ; test_case "partial refs" `Quick test_backfill_partial_refs
        ; test_case "odd records" `Quick test_backfill_odd_records
        ; test_case "waits for a lock" `Quick test_backfill_waits_for_lock
        ; test_case "is retried" `Quick test_backfill_is_retried
        ; test_case "is retried after connecting" `Quick
            test_connect_retries_backfill
        ; test_case "migration ids" `Quick test_migration_ids
        ; test_case "transaction errors" `Quick test_transaction_errors ] ) ]
