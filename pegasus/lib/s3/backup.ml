open Lwt_result.Syntax

let timestamp_string () =
  let tm = Unix.gmtime (Unix.gettimeofday ()) in
  Printf.sprintf "%04d-%02d-%02d_%02d-%02d-%02d" (tm.Unix.tm_year + 1900)
    (tm.Unix.tm_mon + 1) tm.Unix.tm_mday tm.Unix.tm_hour tm.Unix.tm_min
    tm.Unix.tm_sec

(* the random part keeps every name unique *)
let backup_name () = timestamp_string () ^ "-" ^ Util.random_token ()

(* how files are uploaded. replaced by the tests *)
type upload = key:string -> file:string -> (unit, string) Lwt_result.t

let mb = 1024 * 1024

(* s3 wants at least 5 MB in every part except the last, and at most 10,000 parts *)
let min_part_size = 8 * mb

let max_parts = 10_000

let connect_timeout_ms = 30_000

(* for one part, so an upload that takes this long is slower than 30 KB/s *)
let request_timeout = ref 300.

let retry_delay = ref 2.

(* tries again after failures that could be temporary. a request that took too long
   isn't tried again, because its connection can stay open *)
let request (send : unit -> ('a, Aws_s3_lwt.S3.error) Lwt_result.t) :
    ('a, string) Lwt_result.t =
  let rec go tries =
    let fail ~temporary message =
      if temporary && tries < 3 then
        let%lwt () = Lwt_unix.sleep (!retry_delay *. float_of_int tries) in
        go (tries + 1)
      else Lwt.return_error message
    in
    match%lwt Lwt_unix.with_timeout !request_timeout send with
    | Ok result ->
        Lwt.return_ok result
    | Error ((Forbidden | Not_found | Redirect _) as e) ->
        fail ~temporary:false (Util.s3_error_to_string e)
    | Error ((Throttled | Unknown _ | Failed _) as e) ->
        fail ~temporary:true (Util.s3_error_to_string e)
    | exception Lwt_unix.Timeout ->
        fail ~temporary:false "S3 took too long to answer"
    | exception exn ->
        fail ~temporary:true (Printexc.to_string exn)
  in
  go 1

let read_part file ~offset ~length : string Lwt.t =
  Lwt_preemptive.detach
    (fun () ->
      In_channel.with_open_bin file (fun ic ->
          In_channel.seek ic (Int64.of_int offset) ;
          match In_channel.really_input_string ic length with
          | Some data ->
              data
          | None ->
              failwith "the copy ended early" ) )
    ()

(* uploads large files in parts, so that they don't have to fit in memory *)
let upload_file
    ({credentials_obj= credentials; endpoint_obj= endpoint; bucket; _} :
      Env.s3_config ) : upload =
 fun ~key ~file ->
  let module S3 = Aws_s3_lwt.S3 in
  let size = (Unix.LargeFile.stat file).st_size |> Int64.to_int in
  let part_size = max min_part_size ((size + max_parts - 1) / max_parts) in
  let upload_parts upload =
    let rec go ~part_number offset =
      if offset >= size then Lwt.return_ok ()
      else
        let%lwt data =
          read_part file ~offset ~length:(min part_size (size - offset))
        in
        let* () =
          request
            (S3.Multipart_upload.upload_part ~credentials ~connect_timeout_ms
               ~endpoint upload ~part_number ~data )
        in
        go ~part_number:(part_number + 1) (offset + part_size)
    in
    go ~part_number:1 0
  in
  let complete upload =
    match%lwt
      request
        (S3.Multipart_upload.complete ~credentials ~connect_timeout_ms ~endpoint
           upload )
    with
    | Ok _ ->
        Lwt.return_ok ()
    | Error e -> (
      (* it can have worked even if we didn't get to see the answer *)
      match%lwt
        request
          (S3.head ~credentials ~connect_timeout_ms ~endpoint ~bucket ~key)
      with
      | Ok uploaded when uploaded.size = size ->
          Lwt.return_ok ()
      | _ ->
          Lwt.return_error e )
  in
  if size <= part_size then
    let%lwt data = read_part file ~offset:0 ~length:size in
    let* _ =
      request
        (S3.put ~credentials ~connect_timeout_ms ~endpoint ~bucket ~key ~data)
    in
    Lwt.return_ok ()
  else
    let* upload =
      request
        (S3.Multipart_upload.init ~credentials ~connect_timeout_ms ~endpoint
           ~bucket ~key )
    in
    match%lwt
      try%lwt
        let* () = upload_parts upload in
        complete upload
      with exn -> Lwt.return_error (Printexc.to_string exn)
    with
    | Ok () ->
        Lwt.return_ok ()
    | Error e ->
        (* or the parts that did arrive would take up space until someone notices *)
        let%lwt _ =
          request
            (S3.Multipart_upload.abort ~credentials ~connect_timeout_ms
               ~endpoint upload )
        in
        Lwt.return_error e

let temp_prefix = ".backup-"

let remove_dir dir =
  let ignore_errors f x = try f x with Sys_error _ -> () in
  ignore_errors
    (fun dir ->
      Sys.readdir dir
      |> Array.iter (fun name ->
          ignore_errors Sys.remove (Filename.concat dir name) ) )
    dir ;
  ignore_errors Sys.rmdir dir

(* a copy stays behind if we're stopped in the middle of a backup *)
let remove_old_copies () =
  Sys.readdir Util.Constants.data_dir
  |> Array.iter (fun name ->
      if String.starts_with ~prefix:temp_prefix name then
        remove_dir (Filename.concat Util.Constants.data_dir name) )

let exn_to_string = function
  | Caqti_error.Exn e ->
      Caqti_error.show e
  | Failure message | Sqlite3.Error message ->
      message
  | Unix.Unix_error (e, _, file) ->
      Printf.sprintf "%s: %s" (Unix.error_message e) file
  | exn ->
      Printexc.to_string exn

(* the largest size that a copy of a database can have. it's 0 if there's no database *)
let database_size file =
  let size file =
    match Unix.LargeFile.stat file with
    | {st_size; _} ->
        Int64.to_int st_size
    | exception Unix.Unix_error (ENOENT, _, _) ->
        0
  in
  (* deleting an account leaves its -wal file behind *)
  match size file with
  | 0 ->
      0
  | n ->
      n + size (file ^ "-wal")

(* a full disk would make the server's own writes fail too, so a copy always leaves as
   much space as it takes, or 100 MB if it's large *)
let check_free_space size =
  let free = Util.free_space Util.Constants.data_dir in
  if free < size + min size (100 * mb) then
    failwith
      (Printf.sprintf
         "not enough disk space, the copy can take up to %d MB and %d MB are \
          free"
         ((size + mb - 1) / mb)
         (free / mb) )

type failure = Missing | Copying of string | Uploading of string

type backup = {key: string; damage: string option}

(* a damaged database is uploaded too, as most of it can still be fine. its name says
   so, and older backups are kept, because every backup has its own name *)
let backup_db ~(upload : upload) ~name db_uri : (backup, failure) Lwt_result.t =
  let size () = database_size (Util.Sqlite.file_of_uri db_uri) in
  (* it can also have been deleted while it was being copied *)
  let copying_failed exn =
    match size () with
    | 0 ->
        Lwt.return_error Missing
    | _ | (exception _) ->
        Lwt.return_error (Copying (exn_to_string exn))
  in
  match
    if size () = 0 then failwith "no database" ;
    check_free_space (size ()) ;
    (* only we can open this folder *)
    Filename.temp_dir ~temp_dir:Util.Constants.data_dir temp_prefix ""
  with
  | exception exn ->
      copying_failed exn
  | dir ->
      Lwt.finalize
        (fun () ->
          let file = Filename.concat dir "copy.db" in
          match%lwt Util.Sqlite.copy db_uri ~file with
          | exception exn ->
              copying_failed exn
          | damage -> (
              let key =
                Printf.sprintf "backups/%s-%s%s.db" name (backup_name ())
                  (if Option.is_some damage then "-damaged" else "")
              in
              match%lwt upload ~key ~file with
              | Ok () ->
                  Lwt.return_ok {key; damage}
              | Error e ->
                  Lwt.return_error (Uploading e)
              | exception exn ->
                  Lwt.return_error (Uploading (exn_to_string exn)) ) )
        (fun () -> remove_dir dir ; Lwt.return_unit)

(* s3 is probably down or refusing everything after this many failed uploads in a
   row. trying every other account could take hours *)
let max_failed_uploads = 3

type result =
  { uploaded: int  (** without the damaged ones *)
  ; damaged: int
  ; failed: int
  ; missing: int  (** accounts without a database *)
  ; skipped: int  (** because too many uploads had failed before *) }

type account = Did of string | File of string

let accounts_dir = Filename.concat Util.Constants.data_dir "store"

let account_files () =
  match Sys.readdir accounts_dir with
  | names ->
      Array.to_list names
      |> List.filter (String.ends_with ~suffix:".db")
      |> List.sort String.compare
  | exception Sys_error _ when not (Sys.file_exists accounts_dir) ->
      []

let account_file did =
  User_store.db_location did |> Util.Sqlite.file_of_uri |> Filename.basename

(* a damaged main database can be missing some accounts, or be unable to list them. their
   databases are backed up anyway *)
let list_accounts ~is_damaged ds : account list Lwt.t =
  let%lwt listed = Lwt_result.catch (fun () -> Data_store.list_dids ds) in
  match listed with
  | Ok dids when not is_damaged ->
      Lwt.return (List.map (fun did -> Did did) dids)
  | _ ->
      let dids = Result.value listed ~default:[] in
      let known = Hashtbl.create (List.length dids) in
      List.iter
        (fun did ->
          match account_file did with
          | name ->
              Hashtbl.replace known name ()
          | exception _ ->
              () )
        dids ;
      let unlisted =
        List.filter
          (fun name -> not (Hashtbl.mem known name))
          (account_files ())
      in
      ( match listed with
      | Error exn ->
          Log.err (fun log ->
              log
                "S3 backup can't list accounts, using every database in %s: %s"
                accounts_dir (exn_to_string exn) )
      | Ok _ ->
          List.iter
            (fun name ->
              Log.err (fun log ->
                  log
                    "S3 backup includes %s, which the damaged main database \
                     doesn't list"
                    name ) )
            unlisted ) ;
      Lwt.return
        ( List.map (fun did -> Did did) dids
        @ List.map
            (fun name -> File (Filename.concat accounts_dir name))
            unlisted )

let backup_all ~(upload : upload) ds : result Lwt.t =
  remove_old_copies () ;
  let uploaded = ref 0 in
  let damaged = ref 0 in
  let failed = ref 0 in
  let missing = ref 0 in
  let failed_in_a_row = ref 0 in
  let report ~name db_uri = function
    | Ok {key; damage= None} ->
        incr uploaded ;
        failed_in_a_row := 0 ;
        Log.info (fun log -> log "S3 backup uploaded: %s" key)
    | Ok {key; damage= Some damage} ->
        incr damaged ;
        failed_in_a_row := 0 ;
        Log.err (fun log ->
            log "S3 backup uploaded: %s, but %s is damaged: %s" key
              (Util.Sqlite.file_of_uri db_uri)
              damage )
    | Error Missing ->
        incr missing ;
        Log.err (fun log ->
            log "S3 backup is missing %s: no database in %s" name
              (Util.Sqlite.file_of_uri db_uri) )
    | Error (Copying e) ->
        incr failed ;
        Log.err (fun log -> log "S3 backup failed to copy %s: %s" name e)
    | Error (Uploading e) ->
        incr failed ;
        incr failed_in_a_row ;
        Log.err (fun log -> log "S3 backup failed to upload %s: %s" name e)
  in
  let backup_db ~name db_uri =
    try%lwt backup_db ~upload ~name db_uri
    with exn -> Lwt.return_error (Copying (exn_to_string exn))
  in
  (* first, so that every account in it has its own backup too *)
  let main = Util.Constants.pegasus_db_location in
  let%lwt result = backup_db ~name:"pegasus" main in
  report ~name:"pegasus" main result ;
  let is_damaged =
    match result with Ok {damage= Some _; _} -> true | _ -> false
  in
  let is_deleted = function
    | File file ->
        Lwt.return (not (Sys.file_exists file))
    | Did _ when is_damaged ->
        (* it could be there without being found *)
        Lwt.return_false
    | Did did -> (
      match%lwt Data_store.get_actor_by_identifier did ds with
      | actor ->
          Lwt.return (Option.is_none actor)
      | exception _ ->
          Lwt.return_false )
  in
  let rec backup_account ?(tries = 2) account =
    match
      match account with
      | Did did ->
          User_store.db_location did
      | File file ->
          Util.Sqlite.uri_of_file file
    with
    | exception exn ->
        incr failed ;
        let name = match account with Did did -> did | File file -> file in
        Log.err (fun log ->
            log "S3 backup failed to find the database of %S: %s" name
              (exn_to_string exn) ) ;
        Lwt.return_unit
    | db_uri -> (
        (* some s3 servers refuse names with a colon, because of how the library signs
           them. only dids with a port have one here *)
        let name =
          Filename.(remove_extension (basename (Util.Sqlite.file_of_uri db_uri)))
          |> String.map (function ':' -> '_' | c -> c)
        in
        let name = "store/" ^ name in
        match%lwt backup_db ~name db_uri with
        | Error Missing ->
            if%lwt is_deleted account then (
              Log.info (fun log ->
                  log "S3 backup skipped %s: it was just deleted" name ) ;
              Lwt.return_unit )
            else if tries > 1 then
              (* the account can be so new that its database isn't there yet *)
              let%lwt () = Lwt_unix.sleep 0.1 in
              backup_account ~tries:(tries - 1) account
            else (
              report ~name db_uri (Error Missing) ;
              Lwt.return_unit )
        | result ->
            report ~name db_uri result ; Lwt.return_unit )
  in
  let rec backup_accounts = function
    | [] ->
        Lwt.return 0
    | accounts when !failed_in_a_row >= max_failed_uploads ->
        Lwt.return (List.length accounts)
    | account :: accounts ->
        let%lwt () = backup_account account in
        backup_accounts accounts
  in
  let%lwt accounts = list_accounts ~is_damaged ds in
  let%lwt skipped = backup_accounts accounts in
  Lwt.return
    { uploaded= !uploaded
    ; damaged= !damaged
    ; failed= !failed
    ; missing= !missing
    ; skipped }

let do_backup config : unit Lwt.t =
  let run () =
    let%lwt ds = Data_store.connect () in
    match%lwt Lwt_result.catch (fun () -> Data_store.list_dids ds) with
    | Ok [] ->
        (* it would be the latest backup if a server has lost its databases and starts
           with new ones *)
        ( match account_files () with
        | [] ->
            Log.info (fun log -> log "S3 backup skipped: there are no accounts")
        | _ ->
            Log.err (fun log ->
                log
                  "S3 backup skipped: the main database has no accounts, but \
                   there are databases in %s"
                  accounts_dir ) ) ;
        Lwt.return_unit
    | _ ->
        Log.info (fun log -> log "starting S3 backup") ;
        let%lwt {uploaded; damaged; failed; missing; skipped} =
          backup_all ~upload:(upload_file config) ds
        in
        let details =
          [ (uploaded, "uploaded")
          ; (damaged, "damaged but uploaded")
          ; (failed, "failed")
          ; (missing, "missing")
          ; (skipped, "not tried") ]
          |> List.filter (fun (count, _) -> count > 0)
          |> List.map (fun (count, what) -> Printf.sprintf "%d %s" count what)
          |> String.concat ", "
        in
        if damaged + failed + missing + skipped = 0 then
          Log.info (fun log -> log "S3 backup completed: %s" details)
        else if skipped > 0 then
          Log.err (fun log ->
              log "S3 backup stopped after %d failed uploads in a row: %s"
                max_failed_uploads details )
        else Log.err (fun log -> log "S3 backup is incomplete: %s" details) ;
        Lwt.return_unit
  in
  try%lwt run ()
  with exn ->
    Log.err (fun log -> log "S3 backup failed: %s" (exn_to_string exn)) ;
    Lwt.return_unit

let queue_backups () : unit Lwt.t =
  match Env.s3_config with
  | Some ({backups_enabled= true; backup_interval_s; _} as config) ->
      let rec loop () =
        let%lwt () = do_backup config in
        let%lwt () = Lwt_unix.sleep backup_interval_s in
        loop ()
      in
      loop ()
  | _ ->
      Lwt.return_unit

let start () : unit = Lwt.async queue_backups
