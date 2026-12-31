(* local migration operations *)

let get_account_status = Server.CheckAccountStatus.get_account_status

(* what's used if there's no other address *)
let no_email ~did = String.lowercase_ascii (did ^ "@" ^ Env.hostname)

(* whether the identity of an account that's here has pointed here before. a tool doesn't
   always say when it has moved one, so the directory is asked too, which also knows the
   operations that were undone later *)
let has_lived_here ?endpoint (actor : Data_store.Types.actor) db :
    (bool, string) Lwt_result.t =
  let did = actor.did in
  match%lwt Data_store.is_identity_confirmed ~did db with
  | true ->
      Lwt.return_ok true
  | false when not (String.starts_with ~prefix:"did:plc:" did) ->
      Lwt.return_ok false
  | false -> (
    match%lwt Plc.get_signing_keys ?endpoint ~with_undone:true did with
    | Ok keys ->
        let key = Plc.did_key_of_multikey actor.signing_key in
        Lwt.return_ok (List.exists (fun k -> "did:key:" ^ k = key) keys)
    | Error e ->
        Log.warn (fun log ->
            log "migration %s: failed to look up its keys: %s" did e ) ;
        Lwt.return_error
          "We couldn't look up your account in the PLC directory. Try again in \
           a few minutes." )

(* whether an active account is only waiting for its move. tools can activate one before its
   identity points here, and the owner might not have a way to sign in to it. a did:web can
   have pointed here in the meantime without anyone telling this server, so that's never
   known of one *)
let was_activated_early ~has_lived_here (actor : Data_store.Types.actor) db :
    (bool, string) Lwt_result.t =
  if String.starts_with ~prefix:"did:plc:" actor.did then
    has_lived_here actor db |> Lwt_result.map not
  else Lwt.return_ok false

let create_account ?(has_lived_here = fun actor db -> has_lived_here actor db)
    ~email ~handle ~password ~did ~service_auth_token ?invite_code db =
  let open Lwt.Infix in
  (* takes the place of an address the old PDS doesn't have *)
  let email =
    match Identity_util.validate_email email with
    | Some email ->
        email
    | None ->
        no_email ~did
  in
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
  | Ok () when not (User_store.is_supported_did did) ->
      Lwt.return_error "This PDS can't host an account with this DID."
  | Ok () -> (
      let resumable =
        "RESUMABLE: An incomplete migration exists for this account."
      in
      match%lwt Data_store.get_actor_by_identifier did db with
      | Some existing when existing.deactivated_at <> None ->
          Lwt.return_error resumable
      | Some existing -> (
        match%lwt was_activated_early ~has_lived_here existing db with
        | Ok true ->
            let%lwt _ = Server.DeactivateAccount.deactivate_account ~did db in
            Lwt.return_error resumable
        | Ok false ->
            Lwt.return_error
              "Your account is still active on this PDS from when it was here \
               before. Sign in here, deactivate it on your account page, and \
               then start the migration again."
        | Error e ->
            Lwt.return_error e )
      | None -> (
        match%lwt Data_store.get_actor_by_handle handle db with
        | Some _ ->
            Lwt.return_error
              ( "The handle @" ^ handle
              ^ " is already taken on this PDS. You may need to use a \
                 different handle." )
        | None -> (
          match%lwt Data_store.get_actor_by_email email db with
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
                  match%lwt Data_store.find_invite ~code db with
                  | Some i when i.remaining > 0 ->
                      Lwt.return_ok (Some i.code)
                  | _ ->
                      Lwt.return_error "Invalid invite code" )
                | false, _, _ ->
                    Lwt.return_ok None )
              >>= function
              | Error e ->
                  Lwt.return_error e
              | Ok invite_code -> (
                match%lwt
                  Server.CreateAccount.adding_actor ~did ~handle ~email db
                    (fun () ->
                      Data_store.create_migrating_actor ?invite_code ~did
                        ~handle ~email ~password db )
                with
                | Error InviteUseFailure ->
                    Lwt.return_error "Failed to use invite code"
                | Error _ ->
                    Lwt.return_error
                      "Another account with this handle or email address was \
                       just created. Please try again."
                | Ok signing_key ->
                    let%lwt _ =
                      Sequencer.sequence_identity db ~did ~handle ()
                    in
                    let%lwt _ =
                      Sequencer.sequence_account db ~did ~active:false
                        ~status:`Deactivated ()
                    in
                    Lwt.return_ok (Plc.did_key_of_multikey signing_key) ) ) ) )
      )

let friendly_exception = function
  | Failure message
  | Invalid_argument message
  | Repository.Keys_unavailable message
  | Errors.InternalServerError (_, message) ->
      message
  (* these have a query in them *)
  | Caqti_error.Exn _ as exn ->
      Log.err (fun log -> log "migration: %s" (Printexc.to_string exn)) ;
      Option.value
        (Util.Sqlite.explain_error exn)
        ~default:"this PDS can't use its database"
  | exn ->
      Incoming_repo.explain_error exn

let describe_commit ({commit; _} : Repository.t) =
  Option.map
    (fun (cid, commit) -> (Cid.to_string cid, commit.User_store.Types.rev))
    commit

(* none if there's no repo here. fails if there is one, but it can't be read *)
let get_local_commit did =
  try%lwt Repository.load did |> Lwt.map describe_commit
  with Errors.InvalidRequestError _ -> Lwt.return_none

(* returns the cid and rev of the commit that's here now *)
let import_repo ?signing_keys ?before_replacing ~did car_stream =
  let started = Unix.gettimeofday () in
  let%lwt result =
    try%lwt
      let%lwt repo = Repository.load did in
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
  Lwt.return (Result.map describe_commit result)

let count_local_records did =
  try%lwt
    let%lwt {db= us; _} = Repository.load did in
    User_store.count_records us
  with Errors.InvalidRequestError _ -> Lwt.return 0

(* the repo on the old PDS replaces the one that's here. that's wrong if records
   went missing there, for example because an earlier move didn't copy them, and
   nothing else tells that apart from the person having deleted them *)
let is_much_smaller ~here ~there = 2 * there < here

exception Much_smaller of State.local_repo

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

(* moves take turns at what needs a lot of memory. nobody can have all of the turns,
   or a slow old PDS would keep everyone else waiting *)
module Turns = struct
  type for_address = {turns: unit Lwt_pool.t; mutable users: int}

  type t = {all: unit Lwt_pool.t; addresses: (string, for_address) Hashtbl.t}

  let create ?(max = 4) () =
    {all= Lwt_pool.create max Lwt.return; addresses= Hashtbl.create 16}

  (* [address] is where the person is *)
  let take {all; addresses} ~address f =
    let used =
      match Hashtbl.find_opt addresses address with
      | Some used ->
          used
      | None ->
          let used = {turns= Lwt_pool.create 2 Lwt.return; users= 0} in
          Hashtbl.replace addresses address used ;
          used
    in
    used.users <- used.users + 1 ;
    Lwt.finalize
      (fun () -> Lwt_pool.use used.turns (fun () -> Lwt_pool.use all f))
      (fun () ->
        used.users <- used.users - 1 ;
        if used.users = 0 then Hashtbl.remove addresses address ;
        Lwt.return_unit )
end

let repo_imports = Turns.create ()

(* like State.check_unfinished, but also makes sure that the account has a database.
   it's missing if the move stopped right after the account was saved. the lock is
   because an account that's being deleted shouldn't get a new one *)
let check_unfinished (state : State.t) db =
  let database = Util.Constants.user_db_filepath state.did in
  if Sys.file_exists database then State.check_unfinished state db
  else
    User_store.with_account_lock state.did (fun () ->
        match%lwt State.check_unfinished state db with
        | Error e ->
            Lwt.return_error e
        | Ok actor -> (
          match Util.mkfile_p database ~perm:0o644 with
          | () ->
              Lwt.return_ok actor
          | exception exn ->
              Log.err (fun log ->
                  log "migration %s: failed to create the database: %s"
                    state.did (Printexc.to_string exn) ) ;
              Lwt.return_error
                "This PDS can't save your data right now. Please try again \
                 later, or contact its administrator." ) )

(* makes the repo that's here the same as the one on the old PDS, unless the person
   chose to keep it. [pds] is what the person calls the old PDS at this point *)
let sync_repo ?signing_keys:keys ?(pds = "current PDS") ~address
    (state : State.t) client db : (sync_result, sync_error) Lwt_result.t =
  let did = state.did in
  let signing_keys =
    Option.value keys
      ~default:(signing_keys ~old_signing_key:state.old_signing_key)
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
          (Printf.sprintf
             "your %s sent an older copy than it did before. Please try again \
              in a moment."
             pds )
    | _ ->
        () ) ;
    if state.local_repo = Undecided then
      let%lwt here = count_local_records did in
      if is_much_smaller ~here ~there:record_count then
        let%lwt commit = get_local_commit did in
        let head = Option.fold ~none:"" ~some:fst commit in
        Lwt.fail (Much_smaller (Ask {here; there= record_count; head}))
      else Lwt.return_unit
    else Lwt.return_unit
  in
  let import () =
    Turns.take repo_imports ~address
    @@ fun () ->
    match%lwt Remote.fetch_repo ~pds ~did client with
    | Error e ->
        Lwt.return_error (Failed e)
    | Ok (car_stream, close) -> (
      match%lwt
        Lwt.finalize
          (fun () -> import_repo ~signing_keys ~before_replacing ~did car_stream)
          close
      with
      | Ok commit ->
          Lwt.return_ok
            (Imported
               { state with
                 local_repo= Replace
               ; imported_rev= Option.map snd commit
               ; head= Option.map fst commit } )
      | Error (Much_smaller local_repo) ->
          Lwt.return_ok (Undecided {state with local_repo})
      | Error e ->
          Lwt.return_error
            (Failed ("Failed to import repository: " ^ friendly_exception e)) )
  in
  let read_local_commit did =
    try%lwt get_local_commit did |> Lwt.map Result.ok
    with exn ->
      Lwt.return_error
        (Failed
           ( "Failed to read your repository on this PDS: "
           ^ friendly_exception exn ) )
  in
  match%lwt check_unfinished state db with
  | Error e ->
      Lwt.return_error (Failed e)
  | Ok _ -> (
      let open Lwt_result.Syntax in
      let* local = read_local_commit did in
      match (state.local_repo, local) with
      | Keep {head}, Some (cid, _) when cid = head ->
          Lwt.return_ok (Unchanged {state with head= Some head})
      | Keep _, _ ->
          Lwt.return_error Kept_copy_gone
      | _, Some (cid, rev) -> (
        match%lwt Remote.get_latest_commit ~did client with
        | Ok there when there = cid ->
            Lwt.return_ok
              (Unchanged
                 { state with
                   local_repo= Replace
                 ; imported_rev= Some rev
                 ; head= Some cid } )
        | Ok _ ->
            import ()
        | Error e ->
            Log.warn (fun log -> log "migration %s: %s" did e) ;
            import () )
      | _, None ->
          import () )

type blob_batch =
  { imported: int
  ; too_large: int  (** for this PDS *)
  ; bytes: int
  ; last_tried: string  (** the ones after it weren't *)
  ; problem: State.blob_problem option
  ; wait_until: float option
        (** if there were too many requests, when to go on *) }

(* seconds until no more blobs are asked for. other people wait for their turn, and
   browsers don't wait forever *)
let max_batch_duration = ref 30.

let blob_imports = Turns.create ()

(* one batch at a time for each account, so that the same files aren't copied twice *)
let importing_blobs = Util.Keyed_lock.create ()

let import_blobs_batch ~address ~did ~cids client =
  Util.Keyed_lock.with_lock importing_blobs did
  @@ fun () ->
  Turns.take blob_imports ~address
  @@ fun () ->
  let cids = List.sort_uniq String.compare cids in
  let pool = Lwt_pool.create 6 (fun () -> Lwt.return_unit) in
  let until = Unix.gettimeofday () +. !max_batch_duration in
  let is_late () = Unix.gettimeofday () > until in
  let wait_until = ref None in
  let last_tried = ref "" in
  let too_large = ref 0 in
  let bytes = ref 0 in
  (* where to get a blob: from the public repo, which is none, or from a space. any will
     do that has it, but the old PDS might not have every one of them. there's nowhere if
     another request has copied it while this one waited for its turn *)
  let list_places cid_str =
    match Cid.of_string cid_str with
    | Ok cid -> (
        let%lwt user_db = User_store.connect did in
        match%lwt User_store.get_blob_metadata user_db cid with
        | Some _ ->
            Lwt.return_nil
        | None when Env.spaces_enabled -> (
          match%lwt User_store.list_spaces_with_blob user_db cid ~limit:3 with
          | [] ->
              Lwt.return [None]
          | spaces ->
              Lwt.return (List.map Option.some spaces) )
        | None ->
            Lwt.return [None] )
    | Error _ ->
        Lwt.return [None]
  in
  let store cid_str mimetype (file : Util.Temp_file.t) =
    match Cid.of_string cid_str with
    | Error e ->
        Log.warn (fun log ->
            log "migration %s: source returned invalid blob CID %s: %s" did
              cid_str e ) ;
        Lwt.return_false
    | Ok cid when not (User_store.has_hash cid (Util.Temp_file.sha256 file)) ->
        Log.warn (fun log ->
            log "migration %s: blob contents do not match CID %s" did cid_str ) ;
        Lwt.return_false
    | Ok cid -> (
      try%lwt
        let%lwt user_db = User_store.connect did in
        let%lwt mimetype =
          match mimetype with
          | Some mimetype ->
              Lwt.return mimetype
          | None -> (
            match%lwt User_store.get_declared_mimetype user_db cid with
            | Some mimetype ->
                Lwt.return mimetype
            | None ->
                let%lwt start = Util.Temp_file.read_at file 0 in
                Lwt.return (Util.Mime_sniff.sniff start) )
        in
        let%lwt () = User_store.store_blob user_db cid mimetype file in
        bytes := !bytes + file.size ;
        Lwt.return_true
      with exn ->
        Log.warn (fun log ->
            log "migration %s: failed to store blob %s: %s" did cid_str
              (Printexc.to_string exn) ) ;
        Lwt.return_false )
  in
  let fetch_one cid_str =
    let rec attempt ~places remaining =
      let space = List.nth places (remaining mod List.length places) in
      match%lwt
        Blob_store.with_new_file ~did (fun file ->
            match%lwt
              Remote.fetch_blob ?space ~did ~cid:cid_str client file
            with
            | Ok mimetype ->
                store cid_str mimetype file |> Lwt_result.ok
            | Error e ->
                Lwt.return_error e )
      with
      | Ok is_stored ->
          Lwt.return is_stored
      | Error (Remote.Wait_until time) ->
          wait_until := Some time ;
          Lwt.return_false
      | Error Too_large ->
          incr too_large ;
          Log.warn (fun log ->
              log "migration %s: blob %s is larger than PDS_BLOB_UPLOAD_LIMIT"
                did cid_str ) ;
          Lwt.return_false
      | Error (Unavailable _) when remaining > 1 && not (is_late ()) ->
          let%lwt () = Lwt_unix.sleep (0.15 *. float_of_int (4 - remaining)) in
          attempt ~places (remaining - 1)
      | Error (Unavailable e) ->
          Log.warn (fun log ->
              log "migration %s: blob %s failed after retries: %s" did cid_str e ) ;
          Lwt.return_false
    in
    Lwt_pool.use pool (fun () ->
        if !wait_until <> None || is_late () then Lwt.return_false
        else (
          last_tried := cid_str ;
          match%lwt list_places cid_str with
          | [] ->
              Lwt.return_false
          | places ->
              attempt ~places 3
          | exception exn ->
              (* the account can have been deleted *)
              Log.warn (fun log ->
                  log "migration %s: failed to look for blob %s: %s" did cid_str
                    (Printexc.to_string exn) ) ;
              Lwt.return_false ) )
  in
  let%lwt stored = Lwt_list.filter_p fetch_one cids in
  let imported = List.length stored in
  Log.info (fun log ->
      log "migration %s: blob batch complete imported=%d missing=%d" did
        imported
        (List.length cids - imported) ) ;
  let problem : State.blob_problem option =
    if !wait_until <> None then Some Too_many_requests
    else if is_late () then Some No_answer
    else None
  in
  Lwt.return
    { imported
    ; too_large= !too_large
    ; bytes= !bytes
    ; last_tried= !last_tried
    ; problem
    ; wait_until= !wait_until }

(* the ones that are used in spaces don't matter if nobody can use spaces *)
let list_missing_blobs ~did ~limit ~cursor =
  try%lwt
    let%lwt {db= us; _} = Repository.load did in
    let%lwt cids =
      if Env.spaces_enabled then
        User_store.list_all_missing_blobs ~limit ~cursor us
      else
        User_store.list_missing_blobs ~limit ~cursor us
        |> Lwt.map (List.map snd)
    in
    Lwt.return_ok (List.map Cid.to_string cids)
  with exn ->
    Lwt.return_error ("Failed to list missing blobs: " ^ friendly_exception exn)

let list_all_missing_blobs ~did =
  let open Lwt_result.Syntax in
  let limit = 1000 in
  let rec go acc cursor =
    let* cids = list_missing_blobs ~did ~limit ~cursor in
    let acc = List.rev_append cids acc in
    if List.length cids < limit then Lwt.return_ok acc else go acc (List.hd acc)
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
      ("Failed to check account status: " ^ friendly_exception exn)

let count_missing_blobs ?cursor ~did () =
  try%lwt
    let%lwt {db= us; _} = Repository.load did in
    let%lwt count =
      if Env.spaces_enabled then User_store.count_all_missing_blobs ?cursor us
      else User_store.count_missing_blobs ?cursor us
    in
    Lwt.return_ok count
  with exn ->
    Lwt.return_error ("Failed to count missing blobs: " ^ friendly_exception exn)

(* an account that was here before can have a new handle by now, and it can change
   until the identity moves. returns the one to use, which is the one from before
   if the DID document has none, or one that couldn't be chosen here *)
let update_handle ~did ~handle db =
  let handle = String.lowercase_ascii handle in
  match%lwt
    Lwt.both
      (Data_store.get_actor_by_identifier did db)
      (Data_store.get_actor_by_handle handle db)
  with
  | None, _ ->
      Lwt.return_error State.not_here
  | Some actor, _
    when actor.handle = handle
         || (not (Record_validator.is_handle handle))
         || Result.is_error (Identity_util.validate_handle handle) ->
      Lwt.return_ok actor.handle
  | _, Some _ ->
      Lwt.return_error
        ( "The handle @" ^ handle
        ^ " is already taken on this PDS. You may need to use a different \
           handle." )
  | Some _, None ->
      let%lwt () = Data_store.update_actor_handle ~did ~handle db in
      Lwt.return_ok handle

(* the address from the old PDS, unless another account here has it, which is the second
   one then *)
let find_email ~did ~email db =
  match Identity_util.validate_email email with
  | None ->
      Lwt.return (no_email ~did, None)
  | Some email -> (
    match%lwt Data_store.get_actor_by_email email db with
    | Some owner when owner.did <> did ->
        Lwt.return (no_email ~did, Some email)
    | _ ->
        Lwt.return (email, None) )

(** an account that isn't active still, but since another time than before *)
type renewed = {before: int; now: int}

type continued =
  { handle: string  (** the one to use *)
  ; new_password_hash: string option
        (** if the password isn't the one that the account had here *)
  ; renewed: renewed option }

(* for an account that's here already, but isn't active: from before it moved away, or
   from a move that wasn't finished. its owner has just signed in to the old PDS, so
   whatever was signed in here before isn't anymore *)
let continue_account ?(has_lived_here = fun actor db -> has_lived_here actor db)
    ~did ~handle ~email ~password db : (continued, string) Lwt_result.t =
  let open Lwt_result.Syntax in
  let* handle = update_handle ~did ~handle db in
  let find_actor () =
    match%lwt Data_store.get_actor_by_identifier did db with
    | Some ({deactivated_at= Some _; _} as actor) ->
        Lwt.return_ok actor
    | Some _ ->
        Lwt.return_error State.already_active
    | None ->
        Lwt.return_error State.not_here
  in
  match%lwt Data_store.try_login ~id:did ~password db with
  | Some _ ->
      let%lwt () = Data_store.end_sessions ~did db in
      Lwt.return_ok {handle; new_password_hash= None; renewed= None}
  | None ->
      let* actor = find_actor () in
      let* has_lived_here = has_lived_here actor db in
      let password_hash = Bcrypt.hash password |> Bcrypt.string_of_hash in
      let%lwt email, _ = find_email ~did ~email db in
      User_store.with_account_lock did
      @@ fun () ->
      (* it can have been moved from another browser in the meantime *)
      let* latest = find_actor () in
      let* () =
        if
          latest.sessions_since = actor.sessions_since
          && latest.deactivated_at = actor.deactivated_at
        then Lwt.return_ok ()
        else
          Lwt.return_error
            "Your account is also being migrated in another tab or browser. \
             Please close this page everywhere else, and try again."
      in
      let%lwt renewed =
        if has_lived_here then
          (* it has things that are only here, and its identity isn't yet. so the new
             password has to wait for that. if the move isn't finished, the owner can
             still get a code by email. pages that were left open have to start over *)
          let now = Util.Time.now_ms () in
          let%lwt () =
            Data_store.replace_login ~did ~email db
              ~password_hash:
                (Bcrypt.hash (Util.random_token ()) |> Bcrypt.string_of_hash)
              ~also:
                (Data_store.Queries.deactivate_actor ~did ~deactivated_at:now)
          in
          Lwt.return
            (Option.map (fun before -> {before; now}) actor.deactivated_at)
        else
          let%lwt () =
            Server.DeleteAccount.delete_data ~did db ~also:(fun db ->
                Data_store.insert_migrating_actor ~did ~handle ~email
                  ~password_hash db
                |> Lwt_result.map ignore )
          in
          let%lwt () = Data_store.replace_login ~did ~email ~password_hash db in
          Lwt.return_none
      in
      Lwt.return_ok {handle; new_password_hash= Some password_hash; renewed}

type login_update =
  { password_updated: bool
  ; email_in_use: string option
        (** the one from the old PDS, if another account here has it *) }

(* accounts that move here get the login they have on their old PDS, and nobody stays
   signed in from before. one that was here before can still have its login from then.
   only for accounts whose identity already points here, so errors are only logged *)
let update_login ~did ~email ~new_password_hash db =
  let ignore_errors what ~default f =
    try%lwt f ()
    with exn ->
      Log.warn (fun log ->
          log "migration %s: failed to update %s: %s" did what
            (Printexc.to_string exn) ) ;
      Lwt.return default
  in
  match new_password_hash with
  | Some password_hash ->
      ignore_errors "login"
        ~default:{password_updated= false; email_in_use= None} (fun () ->
          let%lwt email, email_in_use = find_email ~did ~email db in
          let%lwt () = Data_store.replace_login ~did ~email ~password_hash db in
          Lwt.return {password_updated= true; email_in_use} )
  | None ->
      let%lwt email_in_use =
        ignore_errors "email" ~default:None (fun () ->
            match%lwt
              Lwt.both
                (Data_store.get_actor_by_identifier did db)
                (find_email ~did ~email db)
            with
            | Some actor, (email, None)
              when String.lowercase_ascii actor.email <> email
                   && email <> no_email ~did ->
                let%lwt () = Data_store.update_email ~did ~email db in
                Lwt.return_none
            | _, (_, email_in_use) ->
                Lwt.return email_in_use )
      in
      let%lwt () =
        ignore_errors "sessions" ~default:() (fun () ->
            Data_store.end_sessions ~did db )
      in
      Lwt.return {password_updated= false; email_in_use}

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
