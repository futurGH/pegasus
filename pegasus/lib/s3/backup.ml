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

(* a copy stays behind if we're stopped in the middle of a backup *)
let remove_old_copies () =
  Sys.readdir Util.Constants.data_dir
  |> Array.iter (fun name ->
      if String.starts_with ~prefix:temp_prefix name then
        try Sys.remove (Filename.concat Util.Constants.data_dir name)
        with Sys_error _ -> () )

let exn_to_string = function
  | Caqti_error.Exn e ->
      Caqti_error.show e
  | Failure message ->
      message
  | exn ->
      Printexc.to_string exn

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

type failure = Copying of string | Uploading of string

type backup = {key: string; damage: string option}

(* a damaged database is uploaded too, as most of it can still be fine. its name says
   so, and older backups are kept, because every backup has its own name *)
let backup_db ~(upload : upload) ~name db_uri : (backup, failure) Lwt_result.t =
  match
    Filename.temp_file ~temp_dir:Util.Constants.data_dir temp_prefix ".db"
  with
  | exception exn ->
      Lwt.return_error (Copying (exn_to_string exn))
  | file ->
      Lwt.finalize
        (fun () ->
          match%lwt
            Util.Sqlite.copy db_uri ~file ~check_size:check_free_space
          with
          | exception exn ->
              Lwt.return_error (Copying (exn_to_string exn))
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
        (fun () ->
          Util.Sqlite.remove_files file ;
          Lwt.return_unit )

(* s3 is probably down or refusing everything after this many failed uploads in a
   row. trying every other account could take hours *)
let max_failed_uploads = 3

type result =
  { uploaded: int
  ; failed: int
  ; skipped: int  (** because too many uploads had failed before *) }

let backup_all ~(upload : upload) : result Lwt.t =
  let%lwt ds = Data_store.connect () in
  remove_old_copies () ;
  let uploaded = ref 0 in
  let failed = ref 0 in
  let failed_in_a_row = ref 0 in
  let backup ?(can_be_missing = false) ~name db_uri =
    let file = Util.Sqlite.file_of_uri db_uri in
    match%lwt backup_db ~upload ~name db_uri with
    | Ok {key; damage= None} ->
        incr uploaded ;
        failed_in_a_row := 0 ;
        Log.info (fun log -> log "S3 backup uploaded: %s" key) ;
        Lwt.return_unit
    | Ok {key; damage= Some damage} ->
        incr failed ;
        failed_in_a_row := 0 ;
        Log.err (fun log ->
            log "S3 backup uploaded: %s, but %s is damaged: %s" key file damage ) ;
        Lwt.return_unit
    | Error (Copying _) when can_be_missing && not (Sys.file_exists file) ->
        Log.warn (fun log -> log "S3 backup skipped %s: no database" name) ;
        Lwt.return_unit
    | Error (Copying e) ->
        incr failed ;
        Log.err (fun log -> log "S3 backup failed to copy %s: %s" name e) ;
        Lwt.return_unit
    | Error (Uploading e) ->
        incr failed ;
        incr failed_in_a_row ;
        Log.err (fun log -> log "S3 backup failed to upload %s: %s" name e) ;
        Lwt.return_unit
  in
  let backup_account did =
    match User_store.db_location did with
    | exception exn ->
        incr failed ;
        Log.err (fun log ->
            log "S3 backup failed to find the database of %s: %s" did
              (exn_to_string exn) ) ;
        Lwt.return_unit
    | db_uri ->
        (* some s3 servers refuse names with a colon, because of how the library signs
           them. only dids with a port have one here *)
        let name =
          Filename.(remove_extension (basename (Util.Sqlite.file_of_uri db_uri)))
          |> String.map (function ':' -> '_' | c -> c)
        in
        (* it's missing if the account was deleted just now, or if creating it failed
           halfway *)
        backup ~can_be_missing:true ~name:("store/" ^ name) db_uri
  in
  let rec backup_accounts = function
    | [] ->
        Lwt.return 0
    | dids when !failed_in_a_row >= max_failed_uploads ->
        Lwt.return (List.length dids)
    | did :: dids ->
        let%lwt () = backup_account did in
        backup_accounts dids
  in
  (* first, so that every account in it has its own backup too *)
  let%lwt () = backup ~name:"pegasus" Util.Constants.pegasus_db_location in
  let%lwt dids = Data_store.list_dids ds in
  let%lwt skipped = backup_accounts dids in
  Lwt.return {uploaded= !uploaded; failed= !failed; skipped}

let do_backup config : unit Lwt.t =
  Log.info (fun log -> log "starting S3 backup") ;
  match%lwt backup_all ~upload:(upload_file config) with
  | {uploaded; failed= 0; skipped= 0} ->
      Log.info (fun log ->
          log "S3 backup completed, %d databases uploaded" uploaded ) ;
      Lwt.return_unit
  | {uploaded; failed; skipped= 0} ->
      Log.err (fun log ->
          log "S3 backup is incomplete: %d databases uploaded, %d failed"
            uploaded failed ) ;
      Lwt.return_unit
  | {uploaded; failed; skipped} ->
      Log.err (fun log ->
          log
            "S3 backup stopped after %d failed uploads in a row: %d databases \
             uploaded, %d failed, %d not tried"
            max_failed_uploads uploaded failed skipped ) ;
      Lwt.return_unit
  | exception exn ->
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
