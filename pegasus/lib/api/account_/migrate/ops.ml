(* local migration operations *)

let get_account_status = Server.CheckAccountStatus.get_account_status

let create_account ~email ~handle ~password ~did ~service_auth_token
    ?invite_code db =
  let open Lwt.Infix in
  let email = String.lowercase_ascii email in
  let%lwt verified =
    try%lwt
      Auth.verify_did_ownership ~nsid:"com.atproto.server.createAccount" ~did
        service_auth_token
      |> Lwt.map Result.ok
    with exn ->
      Log.info (fun log ->
          log "migration: could not verify ownership of %s: %s" did
            (Printexc.to_string exn) ) ;
      Lwt.return_error
        "We couldn't confirm with your current PDS that this account is yours. \
         Please try again in a moment."
  in
  match verified with
  | Error e ->
      Lwt.return_error e
  | Ok () -> (
    match%lwt Data_store.get_actor_by_identifier did db with
    | Some existing when existing.deactivated_at <> None ->
        Lwt.return_error
          "RESUMABLE: An incomplete migration exists for this account."
    | Some _ ->
        Lwt.return_error
          "An account with this DID already exists on this PDS. If you \
           previously migrated here, try logging in instead."
    | None -> (
      match%lwt Data_store.get_actor_by_identifier handle db with
      | Some _ ->
          Lwt.return_error
            ( "The handle @" ^ handle
            ^ " is already taken on this PDS. You may need to use a different \
               handle." )
      | None -> (
        match%lwt Data_store.get_actor_by_identifier email db with
        | Some _ ->
            Lwt.return_error "An account with this email already exists"
        | None -> (
            ( match
                ( Env.invite_required
                , invite_code
                , Option.bind invite_code (fun c ->
                      if String.length c = 0 then None else Some c ) )
              with
              | true, None, _ | true, _, None ->
                  Lwt.return_error "An invite code is required"
              | true, Some code, _ -> (
                match%lwt Data_store.get_invite ~code db with
                | Some i when i.remaining > 0 -> (
                  match%lwt Data_store.use_invite ~code db with
                  | Some _ ->
                      Lwt.return_ok ()
                  | None ->
                      Lwt.return_error "Failed to use invite code" )
                | _ ->
                    Lwt.return_error "Invalid invite code" )
              | false, _, _ ->
                  Lwt.return_ok () )
            >>= function
            | Error e ->
                Lwt.return_error e
            | Ok () ->
                let signing_key, signing_pubkey =
                  Kleidos.K256.generate_keypair ()
                in
                let sk_priv_mk = Kleidos.K256.privkey_to_multikey signing_key in
                let kem_key, _ = Kleidos.P256.generate_keypair () in
                let%lwt () =
                  Data_store.create_actor ~did ~handle ~email ~password
                    ~signing_key:sk_priv_mk
                    ~kem_key:(Kleidos.P256.privkey_to_multikey kem_key)
                    db
                in
                let%lwt () = Data_store.deactivate_actor did db in
                let () =
                  Util.mkfile_p
                    (Util.Constants.user_db_filepath did)
                    ~perm:0o644
                in
                let%lwt _ = Sequencer.sequence_identity db ~did ~handle () in
                let%lwt _ =
                  Sequencer.sequence_account db ~did ~active:false
                    ~status:`Deactivated ()
                in
                Lwt.return_ok (Kleidos.K256.pubkey_to_did_key signing_pubkey) )
        ) ) )

let friendly_exception = function
  | Failure message | Invalid_argument message ->
      message
  | exn ->
      Printexc.to_string exn

let import_repo ?signing_key ~did car_stream =
  let started = Unix.gettimeofday () in
  try%lwt
    let%lwt repo = Repository.load ~create:true did in
    match%lwt Repository.import_car ?signing_key repo car_stream with
    | Ok _ ->
        Log.info (fun log ->
            log "migration %s: repository imported in %.3fs" did
              (Unix.gettimeofday () -. started) ) ;
        Lwt.return_ok ()
    | Error e ->
        Log.err (fun log ->
            log "migration %s: repository import failed after %.3fs: %s" did
              (Unix.gettimeofday () -. started)
              (Printexc.to_string e) ) ;
        Lwt.return_error ("Failed to import repository: " ^ friendly_exception e)
  with exn ->
    Log.err (fun log ->
        log "migration %s: repository import raised after %.3fs: %s" did
          (Unix.gettimeofday () -. started)
          (Printexc.to_string exn) ) ;
    Lwt.return_error ("Failed to import repository: " ^ friendly_exception exn)

(* whether the repo that's here is the one on the old PDS *)
let is_repo_current ~did client =
  let%lwt local =
    try%lwt
      let%lwt {commit; _} = Repository.load did in
      Lwt.return (Option.map (fun (cid, _) -> Cid.to_string cid) commit)
    with _ -> Lwt.return_none
  in
  match local with
  | None ->
      Lwt.return_false
  | Some local -> (
    match%lwt Remote.get_latest_commit ~did client with
    | Ok latest ->
        Lwt.return (latest = local)
    | Error e ->
        Log.warn (fun log -> log "migration %s: %s" did e) ;
        Lwt.return_false )

(* copies the repo from the old PDS, unless the one that's here is the same *)
let sync_repo ?signing_key ~did client db =
  if%lwt is_repo_current ~did client then Lwt.return_ok `Current
  else
    match%lwt Remote.fetch_repo ~did client with
    | Error e ->
        Lwt.return_error e
    | Ok car_stream -> (
      (* another browser could have finished the move by now *)
      match%lwt
        Data_store.get_actor_by_identifier did db
      with
      | Some {deactivated_at= None; _} ->
          Lwt.return_error State.already_active
      | _ ->
          import_repo ?signing_key ~did car_stream
          |> Lwt_result.map (fun () -> `Imported) )

(* the repo on the old PDS replaces the one that's here. that's wrong if records
   went missing there, for example because an earlier move didn't copy them, and
   nothing else tells that apart from the person having deleted them *)
let choose_repo ~did client : State.local_repo Lwt.t =
  if%lwt is_repo_current ~did client then Lwt.return State.Replace
  else
    let%lwt here =
      try%lwt
        let%lwt {db= us; _} = Repository.load did in
        User_store.count_records us
      with _ -> Lwt.return 0
    in
    if here = 0 then Lwt.return State.Replace
    else
      match%lwt Remote.count_records client with
      | Ok there when 2 * there < here ->
          Lwt.return (State.Ask {here; there})
      | Ok _ ->
          Lwt.return State.Replace
      | Error e ->
          Log.warn (fun log -> log "migration %s: %s" did e) ;
          Lwt.return State.Replace

let import_blobs_batch ~did ~cids client =
  let%lwt user_db = User_store.connect ~create:true did in
  let cids = List.sort_uniq String.compare cids in
  let pool = Lwt_pool.create 6 (fun () -> Lwt.return_unit) in
  let fetch_one cid_str =
    let rec attempt remaining =
      match%lwt Remote.fetch_blob ~did ~cid:cid_str client with
      | Error _ when remaining > 1 ->
          let%lwt () = Lwt_unix.sleep (0.15 *. float_of_int (4 - remaining)) in
          attempt (remaining - 1)
      | Error e ->
          Log.warn (fun log ->
              log "migration %s: blob %s failed after retries: %s" did cid_str e ) ;
          Lwt.return_error cid_str
      | Ok (data, mimetype) -> (
        match Cid.of_string cid_str with
        | Error e ->
            Log.warn (fun log ->
                log "migration %s: source returned invalid blob CID %s: %s" did
                  cid_str e ) ;
            Lwt.return_error cid_str
        | Ok cid -> (
            let actual = Cid.create cid.codec data in
            if not (Cid.equal actual cid) then (
              Log.warn (fun log ->
                  log "migration %s: blob contents do not match CID %s" did
                    cid_str ) ;
              Lwt.return_error cid_str )
            else
              try%lwt
                let%lwt storage = Blob_store.put ~did ~cid ~data in
                Lwt.return_ok
                  (cid, mimetype, Blob_store.storage_to_string storage)
              with exn ->
                Log.warn (fun log ->
                    log "migration %s: failed to store blob %s: %s" did cid_str
                      (Printexc.to_string exn) ) ;
                Lwt.return_error cid_str ) )
    in
    Lwt_pool.use pool (fun () -> attempt 3)
  in
  let%lwt results = Lwt_list.map_p fetch_one cids in
  let stored = List.filter_map Result.to_option results in
  let imported = List.length stored in
  let failed = List.length cids - imported in
  match%lwt
    Lwt.catch
      (fun () ->
        let%lwt () = User_store.put_blobs user_db stored in
        Lwt.return_ok () )
      (fun exn -> Lwt.return_error exn)
  with
  | Ok () ->
      Log.info (fun log ->
          log "migration %s: blob batch complete imported=%d failed=%d" did
            imported failed ) ;
      Lwt.return (imported, failed)
  | Error exn ->
      Log.err (fun log ->
          log "migration %s: failed to index blob batch: %s" did
            (Printexc.to_string exn) ) ;
      Lwt.return (0, List.length cids)

let list_missing_blobs ~did ~limit ?cursor () =
  try%lwt
    let%lwt {db= us; _} = Repository.load did in
    let cursor = Option.value ~default:"" cursor in
    let%lwt blobs = User_store.list_missing_blobs ~limit ~cursor us in
    let cids = List.map (fun (_, cid) -> Cid.to_string cid) blobs in
    let next_cursor =
      if List.length blobs >= limit then List.nth_opt cids (List.length cids - 1)
      else None
    in
    Lwt.return_ok (cids, next_cursor)
  with exn ->
    Lwt.return_error ("Failed to list missing blobs: " ^ Printexc.to_string exn)

let check_account_status ~did =
  try%lwt
    match%lwt get_account_status did with
    | Ok status ->
        Lwt.return_ok status
    | _ ->
        Lwt.return_error "Failed to load account data"
  with exn ->
    Lwt.return_error
      ("Failed to check account status: " ^ Printexc.to_string exn)

let count_missing_blobs ~did =
  try%lwt
    let%lwt {db= us; _} = Repository.load did in
    let%lwt count = User_store.count_missing_blobs us in
    Lwt.return_ok count
  with exn ->
    Lwt.return_error ("Failed to count missing blobs: " ^ Printexc.to_string exn)

(* an account that was here before can have a new handle by now. returns the one
   to use, which is the one from before if the DID document has none *)
let update_handle ~did ~handle db =
  let handle = String.lowercase_ascii handle in
  match%lwt
    Lwt.both
      (Data_store.get_actor_by_identifier did db)
      (Data_store.get_actor_by_identifier handle db)
  with
  | None, _ ->
      Lwt.return_error "Account not found"
  | Some actor, _
    when actor.handle = handle || not (Record_validator.is_handle handle) ->
      Lwt.return_ok actor.handle
  | _, Some _ ->
      Lwt.return_error
        ( "The handle @" ^ handle
        ^ " is already taken on this PDS. You may need to use a different \
           handle." )
  | Some _, None ->
      let%lwt () = Data_store.update_actor_handle ~did ~handle db in
      Lwt.return_ok handle

(* accounts that move here get the login they have on their old PDS. one that was
   here before still has its login from then. only for accounts whose identity
   already points here, so errors are only logged *)
let update_login ~did ~email ~new_password_hash db =
  let ignore_errors what f =
    try%lwt f ()
    with exn ->
      Log.warn (fun log ->
          log "migration %s: failed to update %s: %s" did what
            (Printexc.to_string exn) ) ;
      Lwt.return_unit
  in
  let%lwt () =
    match new_password_hash with
    | Some password_hash ->
        ignore_errors "password" (fun () ->
            Data_store.update_password_hash ~did ~password_hash db )
    | None ->
        Lwt.return_unit
  in
  ignore_errors "email" (fun () ->
      let email = String.lowercase_ascii email in
      let%lwt actor = Data_store.get_actor_by_identifier did db in
      match actor with
      | Some actor
        when String.lowercase_ascii actor.email <> email
             (* what's used when the old PDS doesn't tell us the address *)
             && not
                  (String.starts_with
                     ~prefix:(String.lowercase_ascii did ^ "@")
                     email ) ->
          Data_store.update_email ~did ~email db
      | _ ->
          Lwt.return_unit )

let activate_account did db =
  let%lwt () = Data_store.activate_actor did db in
  let%lwt _ =
    Sequencer.sequence_account db ~did ~active:true ~status:`Active ()
  in
  let%lwt _ = Sequencer.sequence_identity ~did db () in
  Lwt.return_unit

let submit_plc_operation ~did ~handle ~kem_key
    ~(operation : Plc.signed_operation) db =
  match operation with
  | Tombstone _ ->
      Lwt.return_error "Cannot submit tombstone operation during migration"
  | Operation op -> (
    match
      Result.bind (Plc.validate_operation ~handle (Operation op)) (fun () ->
          (* this is what publishes our key, so there's none to drop yet *)
          Plc.validate_kem_key ~kem_key ~published_methods:[] operation )
    with
    | Ok () -> (
      match%lwt Plc.submit_operation did operation with
      | Ok () ->
          let%lwt _ = Sequencer.sequence_identity db ~did () in
          let%lwt _ = Id_resolver.Did.resolve ~skip_cache:true did in
          Lwt.return_ok ()
      | Error (status, msg) ->
          Lwt.return_error
            (Printf.sprintf "PLC submission failed (%d): %s" status msg) )
    | Error e ->
        Lwt.return_error e )
