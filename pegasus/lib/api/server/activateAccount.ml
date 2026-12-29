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

let activate_account ~did db =
  let%lwt repo = Repository.load ~ensure_active:false did in
  let is_moved =
    match repo.commit with
    | Some (_, commit) -> (
      try
        not
          (Repository.verify_commit_signature commit
             ~public_key:(Kleidos.derive_pubkey repo.key) )
      with _ -> true )
    | None ->
        false
  in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt _ = Sequencer.sequence_account db ~did ~active:true () in
  if is_moved || repo.actor.deactivated_at <> None then
    let%lwt _ = Sequencer.sequence_identity db ~did () in
    renew_repo repo db
  else Lwt.return_unit

let handler =
  Xrpc.handler ~auth:Bearer (fun ctx ->
      let did = Auth.get_authed_did_exn ctx.auth in
      let%lwt () = activate_account ~did ctx.db in
      Dream.empty `OK )
