(* local migration operations *)

let get_account_status = Server.CheckAccountStatus.get_account_status

(* what the old PDS says is only used if it's an address *)
let is_email_address email =
  (not (String.exists (function '"' | '<' | ' ' -> true | _ -> false) email))
  &&
  match Emile.of_string email with
  | Ok {name= None; _} ->
      true
  | Ok _ | Error _ ->
      false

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
          "This account is still active on this PDS from before. Sign in here, \
           deactivate it on your account page, and then start again."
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
                let%lwt signing_key =
                  Data_store.create_migrating_actor ~did ~handle ~email
                    ~password db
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
                Lwt.return_ok (Plc.did_key_of_multikey signing_key) ) ) ) )

let friendly_exception = function
  | Failure message
  | Invalid_argument message
  | Repository.Keys_unavailable message ->
      message
  | exn ->
      Printexc.to_string exn

(* returns the rev of the repo that's here now *)
let import_repo ?signing_keys ?before_replacing ~did car_stream =
  let started = Unix.gettimeofday () in
  let%lwt result =
    try%lwt
      let%lwt repo = Repository.load ~create:true did in
      Repository.import_car ?signing_keys ?before_replacing repo car_stream
    with exn -> Lwt.return_error exn
  in
  let elapsed = Unix.gettimeofday () -. started in
  ( match result with
  | Ok _ ->
      Log.info (fun log ->
          log "migration %s: repository imported in %.3fs" did elapsed )
  | Error e ->
      Log.err (fun log ->
          log "migration %s: repository import failed after %.3fs: %s" did
            elapsed (Printexc.to_string e) ) ) ;
  Lwt.return
    (Result.map
       (fun ({commit; _} : Repository.t) ->
         Option.map (fun (_, commit) -> commit.User_store.Types.rev) commit )
       result )

let get_local_commit did =
  try%lwt
    let%lwt {commit; _} = Repository.load did in
    Lwt.return
      (Option.map
         (fun (cid, commit) -> (Cid.to_string cid, commit.User_store.Types.rev))
         commit )
  with _ -> Lwt.return_none

let count_local_records did =
  try%lwt
    let%lwt {db= us; _} = Repository.load did in
    User_store.count_records us
  with _ -> Lwt.return 0

(* the repo on the old PDS replaces the one that's here. that's wrong if records
   went missing there, for example because an earlier move didn't copy them, and
   nothing else tells that apart from the person having deleted them *)
let is_much_smaller ~here ~there = 2 * there < here

exception Much_smaller of {here: int; there: int}

type sync_result =
  | Unchanged of State.t
  | Imported of State.t
  | Undecided of State.t  (** the person has to say which copy to use *)

type sync_error =
  | Failed of string
  | Kept_copy_gone
      (** the person chose the copy that was here, but it was replaced *)

(* a did:web account doesn't have a history of keys, so the one it had when the
   move was started has to do *)
let signing_keys ~old_signing_key did =
  let%lwt keys = Repository.published_signing_keys did in
  match old_signing_key with
  | Some key when String.starts_with ~prefix:"did:web:" did ->
      let earlier () = Lwt.return [Kleidos.parse_multikey_str key] in
      Lwt.return {keys with earlier}
  | _ ->
      Lwt.return keys

(* makes the repo that's here the same as the one on the old PDS, unless the person
   chose to keep it *)
let sync_repo ?signing_keys:keys (state : State.t) client db :
    (sync_result, sync_error) Lwt_result.t =
  let did = state.did in
  let signing_keys =
    Option.value keys
      ~default:(signing_keys ~old_signing_key:state.old_signing_key)
  in
  let ask ~here ~there =
    let%lwt head =
      get_local_commit did
      |> Lwt.map (Option.fold ~none:"" ~some:(fun (cid, _) -> cid))
    in
    Lwt.return_ok (Undecided {state with local_repo= Ask {here; there; head}})
  in
  (* it can take minutes until all of the repo has arrived. by then, the account
     could have been moved, used and deleted from another browser *)
  let before_replacing ~record_count (commit : User_store.Types.signed_commit) =
    let%lwt () =
      match%lwt State.check_unfinished state db with
      | Ok _ ->
          Lwt.return_unit
      | Error e ->
          Lwt.fail_with e
    in
    ( match state.imported_rev with
    | Some imported when commit.rev < imported ->
        failwith
          "your old PDS sent an older copy than it did before. Please try \
           again in a moment."
    | _ ->
        () ) ;
    if state.local_repo = Undecided then
      let%lwt here = count_local_records did in
      if is_much_smaller ~here ~there:record_count then
        Lwt.fail (Much_smaller {here; there= record_count})
      else Lwt.return_unit
    else Lwt.return_unit
  in
  let import () =
    match%lwt Remote.fetch_repo ~did client with
    | Error e ->
        Lwt.return_error (Failed e)
    | Ok car_stream -> (
      match%lwt import_repo ~signing_keys ~before_replacing ~did car_stream with
      | Ok imported_rev ->
          Lwt.return_ok (Imported {state with local_repo= Replace; imported_rev})
      | Error (Much_smaller {here; there}) ->
          ask ~here ~there
      | Error e ->
          Lwt.return_error
            (Failed ("Failed to import repository: " ^ friendly_exception e)) )
  in
  match%lwt State.check_unfinished state db with
  | Error e ->
      Lwt.return_error (Failed e)
  | Ok _ -> (
      let%lwt local = get_local_commit did in
      match (state.local_repo, local) with
      | Keep {head}, Some (cid, _) when cid = head ->
          Lwt.return_ok (Unchanged state)
      | Keep _, _ ->
          Lwt.return_error Kept_copy_gone
      | local_repo, _ -> (
          let%lwt there =
            match%lwt Remote.get_latest_commit ~did client with
            | Ok cid ->
                Lwt.return_some cid
            | Error e ->
                Log.warn (fun log -> log "migration %s: %s" did e) ;
                Lwt.return_none
          in
          match local with
          | Some (cid, rev) when Some cid = there ->
              Lwt.return_ok
                (Unchanged
                   {state with local_repo= Replace; imported_rev= Some rev} )
          | _ when local_repo <> Undecided ->
              import ()
          | _ -> (
              let%lwt here = count_local_records did in
              (* if this fails, they're counted once the repo has arrived *)
              let%lwt there =
                if here = 0 then Lwt.return_none
                else
                  match%lwt Remote.count_records client with
                  | Ok there ->
                      Lwt.return_some there
                  | Error e ->
                      Log.warn (fun log -> log "migration %s: %s" did e) ;
                      Lwt.return_none
              in
              match there with
              | Some there when is_much_smaller ~here ~there ->
                  ask ~here ~there
              | _ ->
                  import () ) ) )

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

let list_missing_blobs ~did ~limit ~cursor =
  try%lwt
    let%lwt {db= us; _} = Repository.load did in
    let%lwt blobs = User_store.list_missing_blobs ~limit ~cursor us in
    Lwt.return_ok (List.map (fun (_, cid) -> Cid.to_string cid) blobs)
  with exn ->
    Lwt.return_error ("Failed to list missing blobs: " ^ Printexc.to_string exn)

let list_all_missing_blobs ~did =
  let limit = 1000 in
  let rec go acc cursor =
    let%lwt cids =
      list_missing_blobs ~did ~limit ~cursor
      |> Lwt.map (Result.value ~default:[])
    in
    let acc = List.rev_append cids acc in
    if List.length cids < limit then Lwt.return acc else go acc (List.hd acc)
  in
  go [] ""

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

type login_update =
  { password_updated: bool
  ; email_in_use: string option
        (** the one from the old PDS, if another account here has it *) }

(* accounts that move here get the login they have on their old PDS. one that was
   here before still has its login from then. only for accounts whose identity
   already points here, so errors are only logged *)
let update_login ~did ~email ~new_password_hash db =
  let ignore_errors what ~default f =
    try%lwt f ()
    with exn ->
      Log.warn (fun log ->
          log "migration %s: failed to update %s: %s" did what
            (Printexc.to_string exn) ) ;
      Lwt.return default
  in
  let%lwt password_updated =
    match new_password_hash with
    | Some password_hash ->
        ignore_errors "password" ~default:false (fun () ->
            let%lwt () =
              Data_store.update_password_hash ~did ~password_hash db
            in
            Lwt.return_true )
    | None ->
        Lwt.return_false
  in
  let%lwt email_in_use =
    ignore_errors "email" ~default:None (fun () ->
        let email = String.lowercase_ascii email in
        let%lwt actor, owner =
          Lwt.both
            (Data_store.get_actor_by_identifier did db)
            (Data_store.get_actor_by_identifier email db)
        in
        match (actor, owner) with
        | Some actor, _
          when String.lowercase_ascii actor.email = email
               (* what's used when the old PDS doesn't tell us the address *)
               || String.starts_with
                    ~prefix:(String.lowercase_ascii did ^ "@")
                    email
               || not (is_email_address email) ->
            Lwt.return_none
        | Some _, Some _ ->
            Lwt.return_some email
        | Some _, None ->
            let%lwt () = Data_store.update_email ~did ~email db in
            Lwt.return_none
        | None, _ ->
            Lwt.return_none )
  in
  Lwt.return {password_updated; email_in_use}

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
