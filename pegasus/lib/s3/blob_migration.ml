let migrate_user ~did : (int * int) Lwt.t =
  match Env.s3_config with
  | Some config when config.blobs_enabled ->
      Log.info (fun log -> log "migrating blobs for user %s" did) ;
      let%lwt user_db = User_store.connect did in
      let migrated = ref 0 in
      let errors = ref 0 in
      let migrate_blob cid =
        let%lwt result =
          try%lwt User_store.move_blob_to_s3 user_db cid
          with e ->
            Log.err (fun log ->
                log "blob migration error for %s: %s" (Cid.to_string cid)
                  (Printexc.to_string e) ) ;
            Lwt.return `Try_again
        in
        ( match result with
        | `Moved ->
            incr migrated
        | `Try_again ->
            incr errors
        | `Not_moved ->
            () ) ;
        Lwt.return_unit
      in
      let rec migrate_batch cursor =
        match%lwt User_store.list_local_blobs user_db ~limit:100 ~cursor with
        | [] ->
            Lwt.return_unit
        | cids ->
            let%lwt () = Lwt_list.iter_s migrate_blob cids in
            migrate_batch (Cid.to_string (List.hd (List.rev cids)))
      in
      let%lwt () = migrate_batch "" in
      (* deletes the local files *)
      User_store.tidy_blobs user_db ;
      let%lwt () = User_store.wait_for_tidying user_db in
      Log.info (fun log ->
          log "blob migration complete for %s: %d migrated, %d errors" did
            !migrated !errors ) ;
      Lwt.return (!migrated, !errors)
  | _ ->
      Log.err (fun log -> log "S3 blob storage not enabled") ;
      Lwt.return (0, 0)

let migrate_all () : unit Lwt.t =
  match Env.s3_config with
  | Some config when config.blobs_enabled ->
      Log.info (fun log -> log "migrating all blobs to S3") ;
      let%lwt ds = Data_store.connect () in
      let total_migrated = ref 0 in
      let total_errors = ref 0 in
      let rec migrate_batch cursor =
        let%lwt actors = Data_store.list_actors ~cursor ~limit:100 ds in
        match actors with
        | [] ->
            Lwt.return_unit
        | actors ->
            let%lwt () =
              Lwt_list.iter_s
                (fun (actor : Data_store.Types.actor) ->
                  let%lwt migrated, errors =
                    try%lwt migrate_user ~did:actor.did
                    with e ->
                      (* the other accounts can still be migrated *)
                      Log.err (fun log ->
                          log "blob migration failed for %s: %s" actor.did
                            (Printexc.to_string e) ) ;
                      Lwt.return (0, 1)
                  in
                  total_migrated := !total_migrated + migrated ;
                  total_errors := !total_errors + errors ;
                  Lwt.return_unit )
                actors
            in
            let last = List.hd (List.rev actors) in
            migrate_batch last.did
      in
      let%lwt () = migrate_batch "" in
      Log.info (fun log ->
          log "blob migration complete: %d total migrated, %d total errors"
            !total_migrated !total_errors ) ;
      Lwt.return_unit
  | _ ->
      Log.err (fun log -> log "S3 blob storage not enabled") ;
      Lwt.return_unit
