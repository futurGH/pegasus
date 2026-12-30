open Alcotest
open Pegasus
module Backup = S3.Backup

let test_names () =
  let names = List.init 1000 (fun _ -> Backup.backup_name ()) in
  let format =
    Re.Pcre.regexp
      "^[0-9]{4}-[0-9]{2}-[0-9]{2}_[0-9]{2}-[0-9]{2}-[0-9]{2}-[0-9a-f]{32}$"
  in
  List.iter (fun name -> check bool name true (Re.execp format name)) names ;
  check int "all different" 1000
    (List.length (List.sort_uniq String.compare names))

(* databases *)

let sqlite file f =
  let db = Sqlite3.db_open ~mode:`NO_CREATE file in
  Fun.protect
    ~finally:(fun () ->
      ignore (Sqlite3.db_close db) ;
      (* the garbage collector can close it a second time without this *)
      ignore (Sys.opaque_identity db) )
    (fun () -> f db)

let exec db sql = Sqlite3.exec db sql |> Sqlite3.Rc.check

let get db sql =
  let rows = ref [] in
  Sqlite3.exec_not_null_no_headers db sql ~cb:(fun row ->
      rows := Array.to_list row :: !rows )
  |> Sqlite3.Rc.check ;
  List.rev !rows

(* everything in a database *)
let contents file =
  sqlite file (fun db ->
      get db "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name"
      |> List.map (fun table ->
          let table = List.hd table in
          let columns =
            get db
              (Printf.sprintf
                 "SELECT group_concat('quote(\"' || name || '\")', \
                  '||'',''||') FROM pragma_table_info('%s')"
                 table )
            |> List.concat |> List.hd
          in
          ( table
          , get db
              (Printf.sprintf "SELECT %s FROM \"%s\" ORDER BY 1" columns table)
            |> List.concat ) ) )

let remove_db file =
  List.iter
    (fun suffix -> try Sys.remove (file ^ suffix) with Sys_error _ -> ())
    [""; "-wal"; "-shm"; "-journal"]

let with_temp_file f =
  let file = Filename.temp_file "pegasus-backup-test" ".db" in
  Lwt.finalize (fun () -> f file) (fun () -> remove_db file ; Lwt.return_unit)

let execute pool sql =
  Util.Sqlite.use_pool pool (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.exec
        Caqti_request.Infix.(Caqti_type.(unit ->. unit) ~oneshot:true sql)
        () )

(* accounts *)

let run_id = String.sub (Util.random_token ()) 0 10

let test_did name = "did:plc:" ^ name ^ run_id

let user_db_file did = Util.Sqlite.file_of_uri (User_store.db_location did)

(* the data directory can have accounts from other tests in it, so all of them have
   to be ignored *)
let with_data_store f () =
  Lwt_main.run
    (let%lwt ds = Data_store.connect ~create:true () in
     Lwt.finalize
       (fun () -> f ds)
       (fun () ->
         let%lwt dids = Data_store.list_dids ds in
         Lwt_list.iter_s
           (fun did ->
             if Util.str_contains ~affix:run_id did then (
               ( match user_db_file did with
               | file ->
                   remove_db file
               | exception _ ->
                   () ) ;
               Hashtbl.remove User_store.pool_cache did ;
               Util.Sqlite.use_pool ds (Data_store.Queries.delete_actor ~did) )
             else Lwt.return_unit )
           dids ) )

let create_actor ?(created_at = 0) ?(deactivated = false) ds did =
  let name = Str.global_replace (Str.regexp "[^a-z0-9]") "-" did in
  let%lwt () =
    Util.Sqlite.use_pool ds
      (Data_store.Queries.create_actor ~did ~handle:(name ^ ".invalid")
         ~email:(name ^ "@example.invalid")
         ~password_hash:"hash" ~signing_key:"signing key" ~kem_key:"kem key"
         ~created_at ~deactivated_at:None ~preferences:(`List []) )
  in
  if deactivated then Data_store.deactivate_actor did ds else Lwt.return_unit

(* a small database that says whose it is *)
let create_user_db did =
  let file = user_db_file did in
  Util.mkfile_p file ~perm:0o644 ;
  sqlite file (fun db ->
      exec db "CREATE TABLE owner (did TEXT)" ;
      exec db (Printf.sprintf "INSERT INTO owner VALUES ('%s')" did) )

(* a bucket that a file can be got back from *)
type bucket = (string, string) Hashtbl.t

let read_file file = In_channel.with_open_bin file In_channel.input_all

let upload_to (bucket : bucket) : Backup.upload =
 fun ~key ~file ->
  check bool "a new name" false (Hashtbl.mem bucket key) ;
  Hashtbl.replace bucket key (read_file file) ;
  Lwt.return_ok ()

let find_backups (bucket : bucket) name =
  let prefix = "backups/" ^ name ^ "-" in
  Hashtbl.to_seq bucket
  |> Seq.filter (fun (key, _) -> String.starts_with ~prefix key)
  |> List.of_seq

let find_backup bucket name =
  match find_backups bucket name with
  | [(_, data)] ->
      data
  | backups ->
      failf "%d backups of %s" (List.length backups) name

let find_account_backup bucket did =
  find_backup bucket
    ("store/" ^ Filename.(remove_extension (basename (user_db_file did))))

let with_restored data f =
  with_temp_file (fun file ->
      Out_channel.with_open_bin file (fun oc ->
          Out_channel.output_string oc data ) ;
      f file )

let is_wal file =
  sqlite file (fun db -> get db "PRAGMA journal_mode") = [["wal"]]

let copies_left () =
  Sys.readdir Util.Constants.data_dir
  |> Array.to_list
  |> List.filter (String.starts_with ~prefix:Backup.temp_prefix)

let test_recent_changes =
  with_data_store (fun ds ->
      let did = test_did "recent" in
      let%lwt () = create_actor ds did in
      Util.mkfile_p (user_db_file did) ~perm:0o644 ;
      let%lwt store = User_store.connect ~create:true did in
      let bucket = Hashtbl.create 8 in
      let%lwt _ = Backup.backup_all ~upload:(upload_to bucket) ds in
      let backup_and_compare name =
        Hashtbl.reset bucket ;
        let%lwt () =
          execute store.db
            (Printf.sprintf
               "INSERT INTO blobs (cid, mimetype) VALUES ('%s', 'a/b')" name )
        in
        let%lwt () =
          Util.Sqlite.use_pool ds
            (Data_store.Queries.create_invite ~code:(run_id ^ name) ~did
               ~remaining:1 )
        in
        let%lwt {failed; skipped; missing; _} =
          Backup.backup_all ~upload:(upload_to bucket) ds
        in
        check int "failed" 0 failed ;
        check int "skipped" 0 skipped ;
        check int "missing" 0 missing ;
        let compare name data file =
          with_restored data (fun restored ->
              check bool "wal mode" true (is_wal restored) ;
              check
                (list (pair string (list string)))
                name (contents file) (contents restored) ;
              let is_marked file =
                sqlite file (fun db -> get db "PRAGMA user_version") <> [["0"]]
              in
              check (pair bool bool) "only the backup says that it is one"
                (true, false)
                (is_marked restored, is_marked file) ;
              Lwt.return_unit )
        in
        let%lwt () =
          compare "main database"
            (find_backup bucket "pegasus")
            Util.Constants.pegasus_db_filepath
        in
        compare "account" (find_account_backup bucket did) (user_db_file did)
      in
      let%lwt () = backup_and_compare "one" in
      let%lwt () = backup_and_compare "two" in
      let%lwt () =
        execute ds
          (Printf.sprintf "DELETE FROM invite_codes WHERE did = '%s'" did)
      in
      check (list string) "no copies left" [] (copies_left ()) ;
      Lwt.return_unit )

(* a restored server could delete a file in s3 that has been used again since *)
let test_unused_files =
  with_data_store (fun ds ->
      let did = test_did "unused" in
      let%lwt () = create_actor ds did in
      let%lwt store = User_store.connect ~create:true did in
      let%lwt () =
        execute store.db
          "INSERT INTO unused_file (cid, storage, s3_key, delete_after) VALUES \
           ('a', 's3', '', 1), ('a', 's3', 'b', 2), ('a', 'local', '', 3)"
      in
      let bucket = Hashtbl.create 8 in
      let%lwt {failed; _} = Backup.backup_all ~upload:(upload_to bucket) ds in
      check int "failed" 0 failed ;
      let times file =
        sqlite file (fun db ->
            get db
              "SELECT storage, delete_after FROM unused_file ORDER BY storage, \
               s3_key" )
      in
      let marks file =
        sqlite file (fun db -> get db "SELECT id FROM backup_mark")
      in
      let rows = list (list string) in
      let%lwt () =
        with_restored (find_account_backup bucket did) (fun restored ->
            check rows "in the backup"
              [["local"; "3"]; ["s3"; "1"]; ["s3"; "2"]]
              (times restored) ;
            check rows "with a mark, so that nothing happens to them" [["1"]]
              (marks restored) ;
            check bool "wal mode" true (is_wal restored) ;
            Lwt.return_unit )
      in
      check rows "the server still deletes them"
        [["local"; "3"]; ["s3"; "1"]; ["s3"; "2"]]
        (times (user_db_file did)) ;
      check rows "without a mark" [] (marks (user_db_file did)) ;
      Lwt.return_unit )

(* listed by when they were created, all but the first hundred would be missing *)
let test_every_account =
  with_data_store (fun ds ->
      let dids =
        List.init 120 (fun i -> test_did (Printf.sprintf "many%03d" i))
      in
      let%lwt () =
        Lwt_list.iteri_s
          (fun i did ->
            create_user_db did ;
            create_actor ds did ~created_at:i ~deactivated:(i mod 10 = 0) )
          dids
      in
      let bucket = Hashtbl.create 256 in
      let%lwt {failed; skipped; _} =
        Backup.backup_all ~upload:(upload_to bucket) ds
      in
      check int "failed" 0 failed ;
      check int "skipped" 0 skipped ;
      Lwt_list.iter_s
        (fun did ->
          with_restored (find_account_backup bucket did) (fun file ->
              check
                (list (list string))
                "owner" [[did]]
                (sqlite file (fun db -> get db "SELECT did FROM owner")) ;
              Lwt.return_unit ) )
        dids )

let test_did_with_port =
  with_data_store (fun ds ->
      let did = "did:web:" ^ run_id ^ ".invalid%3A8080" in
      let%lwt () = create_actor ds did in
      create_user_db did ;
      let bucket = Hashtbl.create 8 in
      let%lwt {failed; _} = Backup.backup_all ~upload:(upload_to bucket) ds in
      check int "failed" 0 failed ;
      ignore (find_backup bucket ("store/did_web_" ^ run_id ^ ".invalid_8080")) ;
      Lwt.return_unit )

let write_file file data =
  Out_channel.with_open_bin file (fun oc -> Out_channel.output_string oc data)

(* two tables that each fit in a page: [owner] is in page 2, and [other] is in page 3
   with an index in page 4 *)
let create_db_with_index did =
  create_user_db did ;
  sqlite (user_db_file did) (fun db ->
      exec db "CREATE TABLE other (n INTEGER)" ;
      exec db "CREATE INDEX other_index ON other (n)" ;
      exec db "INSERT INTO other VALUES (1)" )

let page_size = 4096

let change_page file ~page f =
  let data = Bytes.of_string (read_file file) in
  let offset = (page - 1) * page_size in
  let new_page = f (Bytes.sub_string data offset page_size) in
  Bytes.blit_string new_page 0 data offset page_size ;
  write_file file (Bytes.to_string data)

(* sqlite can't read files that were cut off then. the one in macos is *)
let is_defensive file =
  sqlite file (fun db ->
      exec db "PRAGMA writable_schema=ON" ;
      Sqlite3.exec db "UPDATE sqlite_schema SET sql = sql WHERE false" <> OK )

(* one account's problem isn't the others' *)
let test_broken_accounts =
  with_data_store (fun ds ->
      let good = test_did "zgood" in
      let missing = test_did "missing" in
      let empty = test_did "empty" in
      let not_a_db = test_did "notadb" in
      let truncated = test_did "truncated" in
      let schema = test_did "schema" in
      let table = test_did "table" in
      let index = test_did "index" in
      let rows = test_did "rows" in
      let loop = test_did "loop" in
      let invalid = "did:plc:../" ^ run_id in
      let damaged = [truncated; schema; table; index; rows] in
      let%lwt () =
        Lwt_list.iter_s (create_actor ds)
          ([good; missing; empty; not_a_db; loop; invalid] @ damaged)
      in
      List.iter create_db_with_index (good :: damaged) ;
      let not_copied, damaged =
        List.partition
          (fun did -> did = truncated && is_defensive (user_db_file good))
          damaged
      in
      Unix.symlink (Filename.basename (user_db_file loop)) (user_db_file loop) ;
      write_file (user_db_file empty) "" ;
      write_file (user_db_file missing ^ "-wal") "from before" ;
      write_file (user_db_file not_a_db) (String.make 10_000 'x') ;
      let file = user_db_file truncated in
      write_file file (String.sub (read_file file) 0 (3 * page_size)) ;
      let garbage _ = String.make page_size '\xff' in
      (* the first 100 bytes are the header *)
      change_page (user_db_file schema) ~page:1 (fun page ->
          String.sub page 0 100 ^ String.make (page_size - 100) '\xff' ) ;
      change_page (user_db_file table) ~page:3 garbage ;
      change_page (user_db_file index) ~page:4 garbage ;
      (* an index that doesn't have the last row *)
      let old_index = ref "" in
      change_page (user_db_file rows) ~page:4 (fun page ->
          old_index := page ;
          page ) ;
      sqlite (user_db_file rows) (fun db ->
          exec db "INSERT INTO other VALUES (2)" ) ;
      change_page (user_db_file rows) ~page:4 (fun _ -> !old_index) ;
      let bucket = Hashtbl.create 8 in
      let%lwt {damaged= marked; failed; skipped; missing= without_db; _} =
        Backup.backup_all ~upload:(upload_to bucket) ds
      in
      check int "damaged" (List.length damaged) marked ;
      check int "failed" (3 + List.length not_copied) failed ;
      check int "missing" 2 without_db ;
      check int "skipped" 0 skipped ;
      let backups did =
        find_backups bucket
          ("store/" ^ Filename.(remove_extension (basename (user_db_file did))))
      in
      let is_marked (key, _) = String.ends_with ~suffix:"-damaged.db" key in
      List.iter
        (fun (did, marks) ->
          check (list bool) did marks (List.map is_marked (backups did)) )
        ( [(good, [false])]
        @ List.map (fun did -> (did, [true])) damaged
        @ List.map
            (fun did -> (did, []))
            ([empty; not_a_db; missing; loop] @ not_copied) ) ;
      let%lwt () =
        Lwt_list.iter_s
          (fun did ->
            with_restored
              (snd (List.hd (backups did)))
              (fun file ->
                check
                  (list (list string))
                  "what isn't damaged is still there" [[did]]
                  (sqlite file (fun db ->
                       (* needed for the truncated one *)
                       exec db "PRAGMA writable_schema=ON" ;
                       get db "SELECT did FROM owner" ) ) ;
                Lwt.return_unit ) )
          (List.filter (( <> ) schema) damaged)
      in
      check bool "wasn't created" false (Sys.file_exists (user_db_file missing)) ;
      check (list string) "no copies left" [] (copies_left ()) ;
      Lwt.return_unit )

(* a main database without accounts in it is as good as one that's too damaged to list
   them *)
let test_damaged_main_database =
  with_data_store (fun ds ->
      let dids =
        List.init 3 (fun i -> test_did (Printf.sprintf "unlisted%d" i))
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun did -> create_user_db did ; create_actor ds did)
          dids
      in
      with_temp_file (fun file ->
          let%lwt broken = Util.Sqlite.connect (Util.Sqlite.uri_of_file file) in
          let bucket = Hashtbl.create 8 in
          let%lwt _ = Backup.backup_all ~upload:(upload_to bucket) broken in
          List.iter (fun did -> ignore (find_account_backup bucket did)) dids ;
          Util.Sqlite.close broken ) )

(* a database that the main one doesn't list is only backed up if the main one is
   damaged. it could be what's left of a deleted account otherwise *)
let test_unlisted_accounts =
  with_data_store (fun ds ->
      let listed = test_did "listed" in
      let unlisted = test_did "unlisted" in
      List.iter create_user_db [listed; unlisted] ;
      let%lwt () = create_actor ds listed in
      let accounts ~is_damaged =
        Backup.list_accounts ~is_damaged ds
        |> Lwt.map
             (List.filter_map (function
               | Backup.Did did when did = listed ->
                   Some "listed"
               | File file
                 when Filename.basename file = Backup.account_file listed ->
                   Some "listed again"
               | File file
                 when Filename.basename file = Backup.account_file unlisted ->
                   Some "unlisted"
               | _ ->
                   None ))
      in
      let%lwt healthy = accounts ~is_damaged:false in
      let%lwt damaged = accounts ~is_damaged:true in
      remove_db (user_db_file unlisted) ;
      check (list string) "healthy" ["listed"] healthy ;
      check (list string) "damaged" ["listed"; "unlisted"] damaged ;
      Lwt.return_unit )

(* accounts are found even if an index has lost them *)
let test_damaged_index =
  with_data_store (fun ds ->
      let%lwt () = create_actor ds (test_did "a") in
      let%lwt () = create_actor ds (test_did "b") in
      let%lwt dids = Data_store.list_dids ds in
      with_temp_file (fun file ->
          Sys.remove file ;
          let%lwt _ =
            Util.Sqlite.copy Util.Constants.pegasus_db_location ~file
          in
          let indexes =
            sqlite file (fun db ->
                get db
                  "SELECT rootpage FROM sqlite_schema WHERE type = 'index' AND \
                   tbl_name = 'actors'" )
            |> List.concat |> List.map int_of_string
          in
          check bool "has indexes" true (indexes <> []) ;
          List.iter
            (fun page ->
              change_page file ~page (fun page ->
                  let without_rows = "\x0a\x00\x00\x00\x00\x10\x00\x00" in
                  without_rows ^ String.sub page 8 (page_size - 8) ) )
            indexes ;
          let%lwt pool = Util.Sqlite.connect (Util.Sqlite.uri_of_file file) in
          let%lwt found = Data_store.list_dids pool in
          check (list string) "every account" dids found ;
          Util.Sqlite.close pool ) )

let test_failed_uploads =
  with_data_store (fun ds ->
      let dids = List.init 8 (fun i -> test_did (Printf.sprintf "up%d" i)) in
      let%lwt () =
        Lwt_list.iter_s
          (fun did -> create_user_db did ; create_actor ds did)
          dids
      in
      let%lwt total = Data_store.list_dids ds |> Lwt.map List.length in
      let run answers =
        let tries = ref 0 in
        let%lwt result =
          Backup.backup_all
            ~upload:(fun ~key:_ ~file:_ ->
              incr tries ;
              if answers !tries then Lwt.return_ok ()
              else if !tries mod 2 = 0 then failwith "raised"
              else Lwt.return_error "refused" )
            ds
        in
        check (list string) "no copies left" [] (copies_left ()) ;
        Lwt.return (!tries, result)
      in
      let%lwt tries, {uploaded; failed; skipped; _} = run (fun _ -> false) in
      check int "gave up" Backup.max_failed_uploads tries ;
      check int "failed" Backup.max_failed_uploads failed ;
      check int "uploaded" 0 uploaded ;
      check bool "skipped the rest" true
        (skipped > 0 && skipped <= total + 1 - failed) ;
      let%lwt tries, {uploaded; failed; skipped; _} =
        run (fun n -> n mod 3 = 0)
      in
      check int "didn't give up" 0 skipped ;
      check int "tried all" tries (uploaded + failed) ;
      Lwt.return_unit )

(* their databases go away while others are being uploaded, or while they're copied *)
let test_deleted_accounts =
  with_data_store (fun ds ->
      let dids =
        List.init 40 (fun i -> test_did (Printf.sprintf "gone%02d" i))
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun did ->
            create_user_db did ;
            write_file (user_db_file did ^ "-wal") "" ;
            create_actor ds did )
          dids
      in
      let deleting =
        Lwt_list.iter_s
          (fun did ->
            let%lwt () = Lwt_unix.sleep 0.003 in
            Util.Sqlite.use_pool ds (fun conn ->
                Util.Sqlite.transact conn (fun () ->
                    let open Lwt_result.Syntax in
                    let* () = Data_store.Queries.delete_actor ~did conn in
                    Sys.remove (user_db_file did) ;
                    write_file (user_db_file did ^ "-wal") "left behind" ;
                    Lwt.return_ok () ) ) )
          (List.rev dids)
      in
      let bucket = Hashtbl.create 8 in
      let%lwt {failed; skipped; uploaded; missing; _} =
        Backup.backup_all ~upload:(upload_to bucket) ds
      in
      let%lwt () = deleting in
      check int "failed" 0 failed ;
      check int "skipped" 0 skipped ;
      check int "missing" 0 missing ;
      check bool "missed some" true (uploaded < List.length dids) ;
      List.iter
        (fun did ->
          check bool "wasn't created" false (Sys.file_exists (user_db_file did)) ;
          remove_db (user_db_file did) )
        dids ;
      check (list string) "no copies left" [] (copies_left ()) ;
      Lwt.return_unit )

(* created while a backup is running. its database is there a moment later *)
let test_new_account =
  with_data_store (fun ds ->
      let did = test_did "new" in
      let%lwt () = create_actor ds did in
      let bucket = Hashtbl.create 8 in
      let upload ~key ~file =
        Lwt.async (fun () ->
            let%lwt () = Lwt_unix.sleep 0.05 in
            if not (Sys.file_exists (user_db_file did)) then create_user_db did ;
            Lwt.return_unit ) ;
        upload_to bucket ~key ~file
      in
      let%lwt {missing; _} = Backup.backup_all ~upload ds in
      check int "missing" 0 missing ;
      ignore (find_account_backup bucket did) ;
      Lwt.return_unit )

(* what's left of a backup that was interrupted *)
let test_old_copies =
  with_data_store (fun ds ->
      let dir =
        Filename.concat Util.Constants.data_dir (Backup.temp_prefix ^ "old")
      in
      Sys.mkdir dir 0o700 ;
      List.iter
        (fun name -> write_file (Filename.concat dir name) "old")
        ["copy.db"; "copy.db-wal"; "copy.db-shm"; "copy.db-journal"] ;
      let bucket = Hashtbl.create 8 in
      let perms = ref [] in
      let upload ~key ~file =
        perms := (Unix.stat (Filename.dirname file)).st_perm :: !perms ;
        upload_to bucket ~key ~file
      in
      let%lwt _ = Backup.backup_all ~upload ds in
      check bool "removed" false (Sys.file_exists dir) ;
      check (list string) "no copies left" [] (copies_left ()) ;
      check bool "only readable by us" true
        (!perms <> [] && List.for_all (fun perm -> perm = 0o700) !perms) ;
      Lwt.return_unit )

(* every transaction changes both tables, and is large enough to move changes from the
   wal to the database often. the tables never have more than 20 rows, and it stops
   after 400 transactions, so this can't write more than 40 MB *)
let test_concurrent_writes () =
  Lwt_main.run
    (with_temp_file (fun file ->
         let%lwt pool =
           Util.Sqlite.connect ~create:true (Util.Sqlite.uri_of_file file)
         in
         let tables = ["a"; "b"] in
         let%lwt () =
           Lwt_list.iter_s
             (fun table ->
               execute pool
                 (Printf.sprintf
                    "CREATE TABLE %s (id INTEGER PRIMARY KEY, n INTEGER, data \
                     BLOB)"
                    table ) )
             tables
         in
         let writing = ref true in
         let written = ref 0 in
         let rec write () =
           if !writing && !written < 400 then (
             let n = !written + 1 in
             let%lwt () =
               Util.Sqlite.use_pool pool (fun conn ->
                   let module C = (val conn : Caqti_lwt.CONNECTION) in
                   let change table =
                     C.exec
                       Caqti_request.Infix.(
                         Caqti_type.(t2 int int ->. unit)
                           ~oneshot:true
                           (Printf.sprintf
                              "INSERT OR REPLACE INTO %s VALUES (?, ?, \
                               randomblob(50000))"
                              table ) )
                       (n mod 20, n)
                   in
                   Util.Sqlite.transact conn (fun () ->
                       let open Lwt_result.Syntax in
                       let* () = change "a" in
                       change "b" ) )
             in
             written := n ;
             write () )
           else Lwt.return_unit
         in
         let writer = write () in
         let rec backup left =
           if left = 0 then Lwt.return_unit
           else
             let%lwt () =
               with_temp_file (fun copy ->
                   Sys.remove copy ;
                   let before = !written in
                   let%lwt damage =
                     Util.Sqlite.copy (Util.Sqlite.uri_of_file file) ~file:copy
                   in
                   check (option string) "not damaged" None damage ;
                   sqlite copy (fun db ->
                       let last table =
                         get db ("SELECT coalesce(max(n), 0) FROM " ^ table)
                         |> List.concat |> List.hd |> int_of_string
                       in
                       check int "whole transactions" (last "a") (last "b") ;
                       check bool "has everything from before" true
                         (last "a" >= before) ) ;
                   Lwt.return_unit )
             in
             backup (left - 1)
         in
         let%lwt () =
           Lwt.finalize
             (fun () -> backup 15)
             (fun () ->
               writing := false ;
               writer )
         in
         Util.Sqlite.close pool ) )

let test_copy () =
  let dir = Filename.temp_dir "pegasus backup" "%3A?#" in
  let file name = Filename.concat dir ("a%20b?c#" ^ name) in
  let uri = Util.Sqlite.uri_of_file (file "d.db") in
  check string "path" (file "d.db") (Util.Sqlite.file_of_uri uri) ;
  Fun.protect
    ~finally:(fun () -> Backup.remove_dir dir)
    (fun () ->
      Lwt_main.run
        ( ( match%lwt Util.Sqlite.copy uri ~file:(file "none.db") with
          | _ ->
              fail "copied a database that isn't there"
          | exception (Caqti_error.Exn _ | Sqlite3.Error _) ->
              Lwt.return_unit ) ;%lwt
          check (array string) "nothing was created" [||] (Sys.readdir dir) ;
          write_file (file "d.db") "" ;
          sqlite (file "d.db") (fun db ->
              exec db "CREATE TABLE a (n INTEGER, data BLOB)" ;
              exec db "INSERT INTO a VALUES (1, randomblob(20000))" ) ;
          let original = read_file (file "d.db") in
          (* a connection that's closed while the garbage collector runs used to crash
             the whole process *)
          let stop = Unix.gettimeofday () +. 1. in
          let rec copy_often name =
            if Unix.gettimeofday () < stop then (
              remove_db (file name) ;
              let%lwt damage = Util.Sqlite.copy uri ~file:(file name) in
              check (option string) "not damaged" None damage ;
              copy_often name )
            else Lwt.return_unit
          in
          let rec collect () =
            if Unix.gettimeofday () < stop then (
              Gc.full_major () ;
              let%lwt () = Lwt.pause () in
              collect () )
            else Lwt.return_unit
          in
          let%lwt () =
            Lwt.join
              [ collect ()
              ; copy_often "1.db"
              ; copy_often "2.db"
              ; copy_often "3.db" ]
          in
          check
            (list (pair string (list string)))
            "same data"
            (contents (file "d.db"))
            (contents (file "1.db")) ;
          check bool "the original wasn't changed" true
            (read_file (file "d.db") = original) ;
          Lwt.return_unit ) )

let test_free_space () =
  let free = Util.free_space Util.Constants.data_dir in
  check bool "some is free" true (free > 0) ;
  Backup.check_free_space 0 ;
  Backup.check_free_space 1_000_000 ;
  List.iter
    (fun size ->
      match Backup.check_free_space size with
      | () ->
          failf "%d bytes fit in %d" size free
      | exception Failure _ ->
          () )
    [free; free * 2] ;
  match Util.free_space "/nowhere/at/all" with
  | _ ->
      fail "found a folder that isn't there"
  | exception Unix.Unix_error (ENOENT, "statvfs", _) ->
      ()

(* what this does is what any other program that uses the database does *)
let open_and_close file =
  ignore (sqlite file (fun db -> get db "SELECT count(*) FROM actors"))

let test_other_processes =
  with_data_store (fun ds ->
      let did = test_did "processes" in
      let bucket = Hashtbl.create 8 in
      let%lwt _ = Backup.backup_all ~upload:(upload_to bucket) ds in
      let file = Util.Constants.pegasus_db_filepath in
      let run_other () =
        match%lwt
          Lwt_process.exec
            ( Sys.executable_name
            , [|Sys.executable_name; "open-and-close"; file|] )
        with
        | WEXITED 0 ->
            Lwt.return_unit
        | _ ->
            fail "the other process failed"
      in
      let%lwt () = run_other () in
      check bool "the wal is still there" true (Sys.file_exists (file ^ "-wal")) ;
      let%lwt () = create_actor ds did in
      check
        (list (list string))
        "others see changes" [[did]]
        (sqlite file (fun db ->
             get db
               (Printf.sprintf "SELECT did FROM actors WHERE did = '%s'" did) )
        ) ;
      Lwt.return_unit )

(* uploads *)

type request = {meth: string; path: string; query: string; body: string}

let kind {meth; query; _} =
  let has affix = Util.str_contains ~affix query in
  match meth with
  | "PUT" when has "partNumber=" ->
      `Part
  | "PUT" ->
      `Put
  | "POST" when has "uploads" ->
      `Init
  | "POST" ->
      `Complete
  | "DELETE" ->
      `Abort
  | "HEAD" ->
      `Head
  | _ ->
      `Other

(* as little of s3 as we need. [answer] can answer a request differently, or never *)
let with_s3 ?(answer = fun _ -> None) f () =
  let key = "backups/store/did_plc_a-1.db" in
  let requests = ref [] in
  let parts = Hashtbl.create 8 in
  let objects = Hashtbl.create 8 in
  let respond ?(status = `OK) ?(headers = []) body =
    let%lwt response =
      Cohttp_lwt_unix.Server.respond_string ~status
        ~headers:(Cohttp.Header.of_list headers)
        ~body ()
    in
    Lwt.return response
  in
  let handle request =
    match kind request with
    | `Put ->
        Hashtbl.replace objects request.path request.body ;
        respond ~headers:[("ETag", "\"1\"")] ""
    | `Init ->
        respond
          (Printf.sprintf
             "<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>%s</Key><UploadId>id</UploadId></InitiateMultipartUploadResult>"
             key )
    | `Part ->
        let number =
          Scanf.sscanf request.query "partNumber=%d&uploadId=id" Fun.id
        in
        Hashtbl.replace parts number request.body ;
        respond ~headers:[("ETag", Printf.sprintf "\"%d\"" number)] ""
    | `Complete ->
        let data =
          List.init (Hashtbl.length parts) (fun i -> Hashtbl.find parts (i + 1))
          |> String.concat ""
        in
        Hashtbl.replace objects request.path data ;
        respond
          (Printf.sprintf
             "<CompleteMultipartUploadResult><Location>x</Location><Bucket>bucket</Bucket><Key>%s</Key><ETag>e</ETag></CompleteMultipartUploadResult>"
             key )
    | `Abort ->
        Hashtbl.reset parts ;
        respond ~status:`No_content ""
    | `Head -> (
      match Hashtbl.find_opt objects request.path with
      | Some data ->
          respond
            ~headers:
              [ ("Content-Length", string_of_int (String.length data))
              ; ("ETag", "\"1\"")
              ; ("Last-Modified", "Mon, 28 Dec 2026 10:00:00 GMT") ]
            ""
      | None ->
          respond ~status:`Not_found "" )
    | `Other ->
        respond ~status:`Bad_request ""
  in
  let callback _ req body =
    let%lwt body = Cohttp_lwt.Body.to_string body in
    let uri = Cohttp.Request.uri req in
    let request =
      { meth= Cohttp.Code.string_of_method (Cohttp.Request.meth req)
      ; path= Uri.pct_decode (Uri.path uri)
      ; query= Option.value ~default:"" (Uri.verbatim_query uri)
      ; body }
    in
    requests := request :: !requests ;
    match answer (kind request, List.length !requests) with
    | Some `Never ->
        let forever, _ = Lwt.wait () in
        forever
    | Some (`Answer (status, body)) ->
        respond ~status body
    | Some (`Handle_and_answer (status, body)) ->
        let%lwt _ = handle request in
        respond ~status body
    | None ->
        handle request
  in
  Lwt_main.run
    (let socket = Lwt_unix.(socket PF_INET SOCK_STREAM 0) in
     let%lwt () =
       Lwt_unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0))
     in
     Lwt_unix.listen socket 5 ;
     let port =
       match Lwt_unix.getsockname socket with
       | ADDR_INET (_, port) ->
           port
       | _ ->
           assert false
     in
     let stop, stopper = Lwt.wait () in
     Lwt.async (fun () ->
         Cohttp_lwt_unix.Server.create ~stop
           ~mode:(`TCP (`Socket socket))
           (Cohttp_lwt_unix.Server.make ~callback ()) ) ;
     let region =
       Aws_s3.Region.vendor ~region_name:"test" ~port ~host:"127.0.0.1" ()
     in
     let config : Env.s3_config =
       { blobs_enabled= false
       ; backups_enabled= true
       ; backup_interval_s= 1.
       ; endpoint= None
       ; region= "test"
       ; bucket= "bucket"
       ; access_key= "access"
       ; secret_key= "secret"
       ; cdn_url= None
       ; credentials_obj=
           Aws_s3.Credentials.make ~access_key:"access" ~secret_key:"secret" ()
       ; endpoint_obj= Aws_s3.Region.endpoint ~inet:`V4 ~scheme:`Http region }
     in
     let upload data =
       with_temp_file (fun file ->
           write_file file data ;
           Backup.upload_file config ~key ~file )
     in
     let uploaded () = Hashtbl.find_opt objects ("/bucket/" ^ key) in
     let kinds () = List.rev_map kind !requests in
     Lwt.finalize
       (fun () -> f ~upload ~uploaded ~kinds)
       (fun () ->
         Lwt.wakeup_later stopper () ;
         Lwt.return_unit ) )

let data size = String.init size (fun i -> Char.chr (i * i / 7 mod 256))

let expect_ok = function Ok () -> () | Error e -> failf "upload failed: %s" e

let expect_error expected = function
  | Ok () ->
      fail "upload worked"
  | Error e ->
      check string "error" expected e

let count kind kinds = List.length (List.filter (( = ) kind) kinds)

let test_sizes () =
  let part = Backup.min_part_size in
  List.iter
    (fun (size, parts) ->
      with_s3
        (fun ~upload ~uploaded ~kinds ->
          let data = data size in
          let%lwt result = upload data in
          expect_ok result ;
          check bool "same data" true (uploaded () = Some data) ;
          check int "parts" parts (count `Part (kinds ())) ;
          check int "aborted" 0 (count `Abort (kinds ())) ;
          Lwt.return_unit )
        () )
    [(0, 0); (1, 0); (part, 0); (part + 1, 2); ((part * 2) + 12_345, 3)]

let temporary_error = `Answer (`Service_unavailable, "")

let test_temporary_errors () =
  let answer = function
    | (`Put | `Init | `Complete), 1 | `Part, (3 | 4) ->
        Some temporary_error
    | _ ->
        None
  in
  List.iter
    (fun size ->
      with_s3 ~answer
        (fun ~upload ~uploaded ~kinds:_ ->
          let data = data size in
          let%lwt result = upload data in
          expect_ok result ;
          check bool "same data" true (uploaded () = Some data) ;
          Lwt.return_unit )
        () )
    [100; Backup.min_part_size + 100]

let large = Backup.min_part_size + 100

let test_permanent_errors () =
  let upload ?(size = 100) answer f =
    with_s3
      ~answer:(fun (kind, _) -> answer kind)
      (fun ~upload ~uploaded ~kinds ->
        let%lwt result = upload (data size) in
        check bool "not uploaded" true (uploaded () = None) ;
        f result (kinds ()) ;
        Lwt.return_unit )
      ()
  in
  upload
    (fun _ -> Some temporary_error)
    (fun result kinds ->
      expect_error "throttled" result ;
      check int "tries" 3 (List.length kinds) ) ;
  upload
    (fun _ -> Some (`Answer (`Forbidden, "")))
    (fun result kinds ->
      expect_error "forbidden" result ;
      check int "tries" 1 (List.length kinds) ) ;
  upload
    (fun _ -> Some (`Answer (`Bad_gateway, "<html>not xml")))
    (fun result kinds ->
      check bool "failed" true (Result.is_error result) ;
      check int "tries" 3 (List.length kinds) ) ;
  upload ~size:large
    (function `Part -> Some temporary_error | _ -> None)
    (fun result kinds ->
      expect_error "throttled" result ;
      check int "aborted" 1 (count `Abort kinds) ) ;
  upload ~size:large
    (function
      | `Complete ->
          Some
            (`Answer
               ( `OK
               , "<Error><Code>InternalError</Code><Message>x</Message></Error>"
               ) )
      | _ ->
          None )
    (fun result kinds ->
      check bool "failed" true (Result.is_error result) ;
      check int "aborted" 1 (count `Abort kinds) )

(* the upload is there, but we weren't told *)
let test_lost_answer =
  with_s3
    ~answer:(function
      | `Complete, _ ->
          Some (`Handle_and_answer (`Bad_gateway, "<html>"))
      | _ ->
          None )
    (fun ~upload ~uploaded ~kinds ->
      let data = data large in
      let%lwt result = upload data in
      expect_ok result ;
      check bool "same data" true (uploaded () = Some data) ;
      check int "aborted" 0 (count `Abort (kinds ())) ;
      Lwt.return_unit )

let test_no_answer =
  with_s3
    ~answer:(fun _ -> Some `Never)
    (fun ~upload ~uploaded:_ ~kinds ->
      let timeout = !Backup.request_timeout in
      Backup.request_timeout := 0.2 ;
      let%lwt result =
        Lwt.finalize
          (fun () -> upload "data")
          (fun () ->
            Backup.request_timeout := timeout ;
            Lwt.return_unit )
      in
      expect_error "S3 took too long to answer" result ;
      check int "tries" 1 (List.length (kinds ())) ;
      Lwt.return_unit )

let () =
  match Sys.argv with
  | [|_; "open-and-close"; file|] ->
      open_and_close file
  | _ ->
      Backup.retry_delay := 0.01 ;
      run "backup"
        [ ("names", [test_case "unique" `Quick test_names])
        ; ( "databases"
          , [ test_case "recent changes" `Quick test_recent_changes
            ; test_case "unused files" `Quick test_unused_files
            ; test_case "every account" `Quick test_every_account
            ; test_case "a did with a port" `Quick test_did_with_port
            ; test_case "broken accounts" `Quick test_broken_accounts
            ; test_case "a damaged main database" `Quick
                test_damaged_main_database
            ; test_case "unlisted accounts" `Quick test_unlisted_accounts
            ; test_case "a damaged index" `Quick test_damaged_index
            ; test_case "failed uploads" `Quick test_failed_uploads
            ; test_case "deleted accounts" `Quick test_deleted_accounts
            ; test_case "a new account" `Quick test_new_account
            ; test_case "old copies" `Quick test_old_copies
            ; test_case "copying" `Quick test_copy
            ; test_case "free space" `Quick test_free_space
            ; test_case "concurrent writes" `Quick test_concurrent_writes
            ; test_case "other processes" `Quick test_other_processes ] )
        ; ( "uploads"
          , [ test_case "sizes" `Quick test_sizes
            ; test_case "temporary errors" `Quick test_temporary_errors
            ; test_case "permanent errors" `Quick test_permanent_errors
            ; test_case "a lost answer" `Quick test_lost_answer
            ; test_case "no answer" `Quick test_no_answer ] ) ]
