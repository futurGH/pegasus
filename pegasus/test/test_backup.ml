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
  Fun.protect ~finally:(fun () -> ignore (Sqlite3.db_close db)) (fun () -> f db)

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

let with_temp_file f =
  let file = Filename.temp_file "pegasus-backup-test" ".db" in
  Lwt.finalize
    (fun () -> f file)
    (fun () ->
      Util.Sqlite.remove_files file ;
      Lwt.return_unit )

let uri_of_file file = Uri.of_string ("sqlite3://" ^ file)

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
                   Util.Sqlite.remove_files file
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
         ~created_at ~preferences:(`List []) )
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
      let%lwt _ = Backup.backup_all ~upload:(upload_to bucket) in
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
        let%lwt {failed; skipped; _} =
          Backup.backup_all ~upload:(upload_to bucket)
        in
        check int "failed" 0 failed ;
        check int "skipped" 0 skipped ;
        let compare name data file =
          with_restored data (fun restored ->
              check bool "wal mode" true (is_wal restored) ;
              check
                (list (pair string (list string)))
                name (contents file) (contents restored) ;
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
        Backup.backup_all ~upload:(upload_to bucket)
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
      let%lwt {failed; _} = Backup.backup_all ~upload:(upload_to bucket) in
      check int "failed" 0 failed ;
      ignore (find_backup bucket ("store/did_web_" ^ run_id ^ ".invalid_8080")) ;
      Lwt.return_unit )

let write_file file data =
  Out_channel.with_open_bin file (fun oc -> Out_channel.output_string oc data)

(* one account's problem isn't the others' *)
let test_broken_accounts =
  with_data_store (fun ds ->
      let good = test_did "zgood" in
      let missing = test_did "missing" in
      let damaged = test_did "damaged" in
      let truncated = test_did "truncated" in
      let empty = test_did "empty" in
      let invalid = "did:plc:../" ^ run_id in
      let%lwt () =
        Lwt_list.iter_s (create_actor ds)
          [good; missing; damaged; truncated; empty; invalid]
      in
      create_user_db good ;
      write_file (user_db_file damaged) (String.make 10_000 'x') ;
      create_user_db truncated ;
      let file = user_db_file truncated in
      write_file file (String.sub (read_file file) 0 5000) ;
      write_file (user_db_file empty) "" ;
      let bucket = Hashtbl.create 8 in
      let%lwt {failed; skipped; _} =
        Backup.backup_all ~upload:(upload_to bucket)
      in
      check int "failed" 3 failed ;
      check int "skipped" 0 skipped ;
      let expect name marks =
        let is_marked (key, _) = String.ends_with ~suffix:"-damaged.db" key in
        check (list bool) name marks
          ( find_backups bucket ("store/did_plc_" ^ name ^ run_id)
          |> List.map is_marked )
      in
      expect "zgood" [false] ;
      expect "empty" [false] ;
      expect "truncated" [true] ;
      expect "damaged" [] ;
      expect "missing" [] ;
      check bool "wasn't created" false (Sys.file_exists (user_db_file missing)) ;
      check (list string) "no copies left" [] (copies_left ()) ;
      Lwt.return_unit )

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
          Backup.backup_all ~upload:(fun ~key:_ ~file:_ ->
              incr tries ;
              if answers !tries then Lwt.return_ok ()
              else if !tries mod 2 = 0 then failwith "raised"
              else Lwt.return_error "refused" )
        in
        check (list string) "no copies left" [] (copies_left ()) ;
        Lwt.return (!tries, result)
      in
      let%lwt tries, {uploaded; failed; skipped} = run (fun _ -> false) in
      check int "gave up" Backup.max_failed_uploads tries ;
      check int "failed" Backup.max_failed_uploads failed ;
      check int "uploaded" 0 uploaded ;
      check bool "skipped the rest" true
        (skipped > 0 && skipped <= total + 1 - failed) ;
      let%lwt tries, {uploaded; failed; skipped} = run (fun n -> n mod 3 = 0) in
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
          (fun did -> create_user_db did ; create_actor ds did)
          dids
      in
      let deleting =
        Lwt_list.iter_s
          (fun did ->
            let%lwt () = Lwt_unix.sleep 0.003 in
            Util.Sqlite.remove_files (user_db_file did) ;
            Lwt.return_unit )
          (List.rev dids)
      in
      let bucket = Hashtbl.create 8 in
      let%lwt {failed; skipped; uploaded} =
        Backup.backup_all ~upload:(upload_to bucket)
      in
      let%lwt () = deleting in
      check int "failed" 0 failed ;
      check int "skipped" 0 skipped ;
      check bool "missed some" true (uploaded < List.length dids) ;
      List.iter
        (fun did ->
          check bool "wasn't created" false (Sys.file_exists (user_db_file did)) )
        dids ;
      check (list string) "no copies left" [] (copies_left ()) ;
      Lwt.return_unit )

(* what's left of a backup that was interrupted *)
let test_old_copies =
  with_data_store (fun _ ->
      let file =
        Filename.concat Util.Constants.data_dir (Backup.temp_prefix ^ "old.db")
      in
      write_file file "old" ;
      let bucket = Hashtbl.create 8 in
      let perms = ref [] in
      let upload ~key ~file =
        perms := (Unix.stat file).st_perm :: !perms ;
        upload_to bucket ~key ~file
      in
      let%lwt _ = Backup.backup_all ~upload in
      check bool "removed" false (Sys.file_exists file) ;
      check bool "only readable by us" true
        (!perms <> [] && List.for_all (fun perm -> perm = 0o600) !perms) ;
      Lwt.return_unit )

(* every transaction adds a row to both tables, and is large enough to move changes
   from the wal to the database often *)
let test_concurrent_writes () =
  Lwt_main.run
    (with_temp_file (fun file ->
         let%lwt pool = Util.Sqlite.connect ~create:true (uri_of_file file) in
         let%lwt () = execute pool "CREATE TABLE a (n INTEGER, data BLOB)" in
         let%lwt () = execute pool "CREATE TABLE b (n INTEGER, data BLOB)" in
         let writing = ref true in
         let written = ref 0 in
         let rec write () =
           if !writing then (
             let%lwt () =
               Util.Sqlite.use_pool pool (fun conn ->
                   let module C = (val conn : Caqti_lwt.CONNECTION) in
                   let insert table =
                     C.exec
                       Caqti_request.Infix.(
                         Caqti_type.(int ->. unit)
                           ~oneshot:true
                           (Printf.sprintf
                              "INSERT INTO %s VALUES (?, randomblob(100000))"
                              table ) )
                       !written
                   in
                   Util.Sqlite.transact conn (fun () ->
                       let open Lwt_result.Syntax in
                       let* () = insert "a" in
                       insert "b" ) )
             in
             incr written ; write () )
           else Lwt.return_unit
         in
         let writer = write () in
         let rec backup n previous =
           if n = 0 then Lwt.return_unit
           else
             with_temp_file (fun copy ->
                 let before = !written in
                 let%lwt damage =
                   Util.Sqlite.copy (uri_of_file file) ~file:copy
                 in
                 check (option string) "not damaged" None damage ;
                 sqlite copy (fun db ->
                     check
                       (list (list string))
                       "intact" [["ok"]]
                       (get db "PRAGMA integrity_check") ;
                     let count table =
                       get db ("SELECT count(*) FROM " ^ table)
                       |> List.concat |> List.hd |> int_of_string
                     in
                     check int "whole transactions" (count "a") (count "b") ;
                     check bool "has everything from before" true
                       (count "a" >= before && before >= previous) ) ;
                 backup (n - 1) before )
         in
         let%lwt () =
           Lwt.finalize
             (fun () -> backup 15 0)
             (fun () ->
               writing := false ;
               writer )
         in
         check bool "kept writing" true (!written > 15) ;
         Caqti_lwt_unix.Pool.drain pool ) )

let test_find_damage () =
  let dir = Filename.temp_dir "pegasus backup" "%3A?#" in
  let file = Filename.concat dir "a%20b?c#d.db" in
  let find () = Util.Sqlite.find_damage file in
  Fun.protect
    ~finally:(fun () ->
      Util.Sqlite.remove_files file ;
      Unix.rmdir dir )
    (fun () ->
      Lwt_main.run
        ( ( match%lwt find () with
          | _ ->
              fail "found a file that isn't there"
          | exception (Caqti_error.Exn _ | Sqlite3.Error _) ->
              Lwt.return_unit ) ;%lwt
          write_file file "" ;
          sqlite file (fun db ->
              exec db "CREATE TABLE a (n INTEGER, data BLOB)" ;
              exec db "INSERT INTO a VALUES (1, randomblob(20000))" ) ;
          (* a connection that's closed while the garbage collector runs used to crash
             the whole process *)
          let stop = Unix.gettimeofday () +. 1. in
          let rec check_often () =
            if Unix.gettimeofday () < stop then (
              let%lwt damage = find () in
              check (option string) "not damaged" None damage ;
              check_often () )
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
            Lwt.join [collect (); check_often (); check_often (); check_often ()]
          in
          check bool "wal mode" true (is_wal file) ;
          check (array string) "nothing next to it"
            [|Filename.basename file|]
            (Sys.readdir dir) ;
          write_file file (String.sub (read_file file) 0 9000) ;
          let%lwt damage = find () in
          check bool "truncated" true (Option.is_some damage) ;
          write_file file (String.make 9000 'x') ;
          let%lwt damage = find () in
          check bool "not a database" true (Option.is_some damage) ;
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
      let%lwt _ = Backup.backup_all ~upload:(upload_to bucket) in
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
            ; test_case "every account" `Quick test_every_account
            ; test_case "a did with a port" `Quick test_did_with_port
            ; test_case "broken accounts" `Quick test_broken_accounts
            ; test_case "failed uploads" `Quick test_failed_uploads
            ; test_case "deleted accounts" `Quick test_deleted_accounts
            ; test_case "old copies" `Quick test_old_copies
            ; test_case "finding damage" `Quick test_find_damage
            ; test_case "free space" `Quick test_free_space
            ; test_case "concurrent writes" `Quick test_concurrent_writes
            ; test_case "other processes" `Quick test_other_processes ] )
        ; ( "uploads"
          , [ test_case "sizes" `Quick test_sizes
            ; test_case "temporary errors" `Quick test_temporary_errors
            ; test_case "permanent errors" `Quick test_permanent_errors
            ; test_case "a lost answer" `Quick test_lost_answer
            ; test_case "no answer" `Quick test_no_answer ] ) ]
