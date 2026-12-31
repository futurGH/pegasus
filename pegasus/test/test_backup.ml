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
            ; test_case "every account" `Quick test_every_account
            ; test_case "concurrent writes" `Quick test_concurrent_writes
            ; test_case "other processes" `Quick test_other_processes ] )
        ]
