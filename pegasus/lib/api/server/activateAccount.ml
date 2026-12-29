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

type activate_error =
  | NoRepo
  | Elsewhere of string option  (** the pds that the identity points to *)
  | OtherKey of string  (** the did:key that the identity should have *)
  | UnknownLocation

(* for the account's owner *)
let describe_activate_error ~did error =
  let is_did_web = String.starts_with ~prefix:"did:web:" did in
  let how_to_move =
    Printf.sprintf "To move it here, go to %s/account/migrate." Env.hostname
  in
  match error with
  | NoRepo ->
      "This account has no posts here yet, so it can't be activated. "
      ^ how_to_move
  | Elsewhere pds -> (
      let how_to_move_by_hand =
        if is_did_web then
          Printf.sprintf
            " If you've already moved it, change the PDS in its did.json to %s."
            Env.host_endpoint
        else ""
      in
      match Option.bind pds (fun pds -> Uri.host (Uri.of_string pds)) with
      | None | Some "" ->
          "This account's identity doesn't name a PDS, so it can't be \
           activated." ^ how_to_move_by_hand
      | Some host
        when String.(lowercase_ascii host = lowercase_ascii Env.hostname) ->
          Printf.sprintf
            "This account's identity points to %s, but it has to be %s."
            (Option.get pds) Env.host_endpoint
      | Some host ->
          Printf.sprintf
            "This account belongs to %s now, so it can't be activated here. \
             %s%s"
            host how_to_move how_to_move_by_hand )
  | OtherKey key when is_did_web ->
      Printf.sprintf
        "This account's did.json has the wrong signing key, so nobody could \
         verify its posts. Change its publicKeyMultibase to %s, then try \
         again."
        (Str.string_after key (String.length "did:key:"))
  | OtherKey key ->
      Printf.sprintf
        "This account's identity has the wrong signing key, so nobody could \
         verify its posts. Please contact the PDS administrator. The right key \
         is %s."
        key
  | UnknownLocation when is_did_web ->
      "We couldn't load this account's did.json. Check that it's online and \
       valid JSON, and try again."
  | UnknownLocation ->
      "We couldn't check whether this account still belongs to this PDS. \
       Please try again in a few minutes."

(* an account that's still being moved here doesn't always have a repo yet *)
let has_repo did =
  if Sys.file_exists (Util.Constants.user_db_filepath did) then
    let%lwt {commit; _} = Repository.load did in
    Lwt.return (commit <> None)
  else Lwt.return_false

let activate_account ?(resolve = Id_resolver.Did.resolve ~skip_cache:true) ~did
    db =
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
  if%lwt has_repo did then
    (* another server decides how long this takes, so the account isn't locked yet *)
    match%lwt resolve did with
    | Error e ->
        Log.warn (fun log ->
            log "failed to look up %s to activate it: %s" did e ) ;
        Lwt.return_error UnknownLocation
    | Ok doc ->
        activate_if ~did db ~prepare:(fun () ->
            let%lwt actor = Data_store.get_actor_by_identifier did db in
            let%lwt has_repo = has_repo did in
            Lwt.return
              ( match actor with
              | Some actor when has_repo -> (
                match Identity_util.find_location doc ~actor with
                | Here ->
                    Ok ()
                | Here_with_other_key _ ->
                    Error (OtherKey (Plc.did_key_of_multikey actor.signing_key))
                | Elsewhere pds ->
                    Error (Elsewhere pds) )
              | _ ->
                  (* it was deleted in the meantime *)
                  Error NoRepo ) )
  else Lwt.return_error NoRepo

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
  | Error (OtherKey _) ->
      Errors.invalid_request
        "the account's did has another signing key than the account"
  | Error UnknownLocation ->
      Errors.internal_error ~msg:"failed to resolve the account's did" ()

let handler = Xrpc.handler ~auth:BearerOrDeactivated (fun ctx -> respond ctx)
