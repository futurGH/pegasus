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
        renew_repo repo db
    | None ->
        Lwt.return_unit
  in
  Lwt.return_ok prepared

type activate_error =
  | NoRepo
  | Elsewhere of string option  (** the pds that the identity points to *)
  | UnknownLocation

(* for people *)
let activate_error_to_string = function
  | NoRepo ->
      "This account has no posts here yet, so it can't be activated. If you're \
       moving it here, finish that first at " ^ Env.hostname
      ^ "/account/migrate."
  | Elsewhere pds ->
      let host = Option.bind pds (fun pds -> Uri.host (Uri.of_string pds)) in
      Printf.sprintf
        "This account belongs to %s now, so it can't be activated here. To \
         move it here, go to %s/account/migrate."
        (Option.value host ~default:"another PDS")
        Env.hostname
  | UnknownLocation ->
      "We couldn't check whether this account still belongs to this PDS. \
       Please try again in a few minutes."

(* an account that's still being moved here doesn't always have a repo yet *)
let has_repo did =
  if Sys.file_exists (Util.Constants.user_db_filepath did) then
    let%lwt {commit; _} = Repository.load did in
    Lwt.return (commit <> None)
  else Lwt.return_false

let activate_account ?resolve ~did db =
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
      if%lwt has_repo did then (
        match%lwt Identity_util.locate ?resolve did with
        | Ok Here ->
            Lwt.return_ok ()
        | Ok (Elsewhere pds) ->
            Lwt.return_error (Elsewhere pds)
        | Error e ->
            Log.warn (fun log ->
                log "failed to look up %s to activate it: %s" did e ) ;
            Lwt.return_error UnknownLocation )
      else Lwt.return_error NoRepo )

let respond ?resolve (ctx : Xrpc.context) =
  let did = Auth.get_authed_did_exn ctx.auth in
  match%lwt activate_account ?resolve ~did ctx.db with
  | Ok () ->
      Dream.empty `OK
  | Error NoRepo ->
      Errors.invalid_request ~name:"RepoNotFound"
        "import a repository before activating this account"
  | Error (Elsewhere _) ->
      Errors.invalid_request "the account's did doesn't point to this pds"
  | Error UnknownLocation ->
      Errors.internal_error ~msg:"failed to resolve the account's did" ()

let handler = Xrpc.handler ~auth:BearerOrDeactivated (fun ctx -> respond ctx)
