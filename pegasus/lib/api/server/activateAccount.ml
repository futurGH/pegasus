(* a repo that was moved here is still signed with the key from its last host, which
   nobody accepts anymore. so it's signed again, and relays are told with a #sync,
   because it might not be the one that they got from the last host *)
let renew_repo (repo : Repository.t) db =
  let sequence_sync (cid, (commit : User_store.Types.signed_commit), block) =
    let%lwt blocks =
      Car.blocks_to_stream cid (Lwt_seq.return (cid, block))
      |> Car.collect_stream
    in
    Sequencer.sequence_sync db ~did:repo.did ~rev:commit.rev ~blocks ()
  in
  try%lwt Repository.renew_commit repo sequence_sync |> Lwt.map ignore
  with exn ->
    (* the next write does the same *)
    Log.err (fun log ->
        log "failed to sign the repo of %s again: %s" repo.did
          (Printexc.to_string exn) ) ;
    Lwt.return_unit

(* whether another host signed the latest commit *)
let is_moved (repo : Repository.t) =
  match repo.commit with
  | Some (_, commit) -> (
    try
      not
        (Repository.verify_commit_signature commit
           ~public_key:(Kleidos.derive_pubkey repo.key) )
    with _ -> true )
  | None ->
      false

(* for an active account, in case the server stopped right after activating it *)
let renew_if_moved ~did db =
  let%lwt repo = Repository.load did in
  let%lwt () = User_store.delete_dropped_blobs repo.db in
  if is_moved repo then renew_repo repo db else Lwt.return_unit

(* [prepare] can refuse. nothing else can change the account's repo between that and
   the account being active *)
let activate_if ~did db ~(prepare : unit -> ('a, 'e) Lwt_result.t) :
    ('a, 'e) Lwt_result.t =
  let activate () =
    let%lwt repo = Repository.load ~ensure_active:false did in
    let is_new = is_moved repo || repo.actor.deactivated_at <> None in
    let%lwt () = Sequencer.activate_account db ~did ~is_new in
    Lwt.return (if is_new then Some repo else None)
  in
  let open Lwt_result.Syntax in
  let* prepared, to_renew =
    User_store.with_account_lock did (fun () ->
        let* prepared = prepare () in
        let%lwt to_renew = activate () in
        Lwt.return_ok (prepared, to_renew) )
  in
  let%lwt () =
    match to_renew with
    | Some repo ->
        let%lwt () = renew_repo repo db in
        User_store.delete_dropped_blobs repo.db
    | None ->
        Lwt.return_unit
  in
  Lwt.return_ok prepared

(* an account that's still being moved here doesn't always have a repo yet *)
let has_repo did =
  if Sys.file_exists (Util.Constants.user_db_filepath did) then
    let%lwt {commit; _} = Repository.load did in
    Lwt.return (commit <> None)
  else Lwt.return_false

type activate_error = NoRepo

(* it doesn't matter where the account's identity points to. its owner can also use this
   for an account that was moved to another pds *)
let activate_account ~did db =
  let%lwt () =
    match%lwt Data_store.get_actor_by_identifier did db with
    (* it was interrupted while it was being created *)
    | Some {deactivated_at= Some since; _} when since = Data_store.being_created
      -> (
      try%lwt CreateAccount.create_repo did |> Lwt.map ignore
      with exn ->
        (* another request can have done it *)
        if%lwt has_repo did then Lwt.return_unit else Lwt.reraise exn )
    | _ ->
        Lwt.return_unit
  in
  activate_if ~did db ~prepare:(fun () ->
      match%lwt Data_store.get_actor_by_identifier did db with
      | None ->
          Lwt.return_error NoRepo
      | Some _ ->
          let%lwt has_repo = has_repo did in
          Lwt.return (if has_repo then Ok () else Error NoRepo) )

let handler =
  Xrpc.handler ~auth:Bearer (fun ctx ->
      let did = Auth.get_authed_did_exn ctx.auth in
      match%lwt activate_account ~did ctx.db with
      | Ok () ->
          Dream.empty `OK
      | Error NoRepo ->
          Errors.invalid_request ~name:"RepoNotFound"
            "import a repository before activating this account" )
