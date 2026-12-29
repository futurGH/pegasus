type result =
  { migrated: int
  ; restored: int  (** weren't where they should be, but were somewhere else *)
  ; missing: int
  ; errors: int }

let nothing = {migrated= 0; restored= 0; missing= 0; errors= 0}

let add a b =
  { migrated= a.migrated + b.migrated
  ; restored= a.restored + b.restored
  ; missing= a.missing + b.missing
  ; errors= a.errors + b.errors }

let to_string {migrated; restored; missing; errors} =
  Printf.sprintf "%d migrated, %d found somewhere else, %d missing, %d errors"
    migrated restored missing errors

let check_pool = Lwt_pool.create 16 (fun () -> Lwt.return_unit)

let migrate_user ~did : result Lwt.t =
  if not (Blob_store.uploads_to_s3 ()) then (
    Log.err (fun log -> log "S3 blob storage not enabled") ;
    Lwt.return nothing )
  else (
    Log.info (fun log -> log "migrating blobs for user %s" did) ;
    let%lwt user_db = User_store.connect did in
    let result = ref nothing in
    let attempt cid f =
      let%lwt outcome =
        try%lwt f user_db cid
        with e ->
          Log.err (fun log ->
              log "blob migration error for %s: %s" (Cid.to_string cid)
                (Printexc.to_string e) ) ;
          Lwt.return {nothing with errors= 1}
      in
      result := add !result outcome ;
      Lwt.return_unit
    in
    let migrate_blob cid =
      attempt cid (fun user_db cid ->
          match%lwt User_store.move_blob_to_s3 user_db cid with
          | `Moved ->
              Lwt.return {nothing with migrated= 1}
          | `Try_again ->
              Lwt.return {nothing with errors= 1}
          | `Missing ->
              Lwt.return {nothing with missing= 1}
          | `Not_needed ->
              Lwt.return nothing )
    in
    let check_blob cid =
      Lwt_pool.use check_pool (fun () ->
          attempt cid (fun user_db cid ->
              match%lwt User_store.check_file user_db cid with
              | `Fine ->
                  Lwt.return nothing
              | `Moved ->
                  Lwt.return {nothing with restored= 1}
              | `Missing ->
                  Lwt.return {nothing with missing= 1}
              | `Failed ->
                  Lwt.return {nothing with errors= 1} ) )
    in
    let rec for_each list f cursor =
      match%lwt list user_db ~limit:100 ~cursor with
      | [] ->
          Lwt.return_unit
      | cids ->
          let%lwt () = f cids in
          for_each list f (Cid.to_string (List.hd (List.rev cids)))
    in
    let%lwt () =
      for_each User_store.list_local_blobs (Lwt_list.iter_s migrate_blob) ""
    in
    let%lwt () =
      for_each User_store.list_s3_blobs (Lwt_list.iter_p check_blob) ""
    in
    let%lwt () = User_store.stop_keeping_unused_files user_db in
    (* deletes the local files *)
    User_store.tidy_blobs user_db ;
    let%lwt () = User_store.wait_for_tidying user_db in
    Log.info (fun log ->
        log "blob migration complete for %s: %s" did (to_string !result) ) ;
    Lwt.return !result )

let migrate_all () : unit Lwt.t =
  if not (Blob_store.uploads_to_s3 ()) then (
    Log.err (fun log -> log "S3 blob storage not enabled") ;
    Lwt.return_unit )
  else (
    Log.info (fun log -> log "migrating all blobs to S3") ;
    let%lwt ds = Data_store.connect () in
    let rec migrate_batch total cursor =
      match%lwt Data_store.list_actors ~cursor ~limit:100 ds with
      | [] ->
          Lwt.return total
      | actors ->
          let%lwt total =
            Lwt_list.fold_left_s
              (fun total (actor : Data_store.Types.actor) ->
                let%lwt result =
                  try%lwt migrate_user ~did:actor.did
                  with e ->
                    (* the other accounts can still be migrated *)
                    Log.err (fun log ->
                        log "blob migration failed for %s: %s" actor.did
                          (Printexc.to_string e) ) ;
                    Lwt.return {nothing with errors= 1}
                in
                Lwt.return (add total result) )
              total actors
          in
          migrate_batch total (List.hd (List.rev actors)).did
    in
    let%lwt total = migrate_batch nothing "" in
    Log.info (fun log ->
        log "blob migration complete: %s in total" (to_string total) ) ;
    Lwt.return_unit )
