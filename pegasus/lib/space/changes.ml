(* changes of spaces, and of repos in them, together with everyone who has to hear of
   them. the authority of a space is told when a repo in it changes, and it tells the apps
   that are registered for the space *)

module Lexicon = Lexicons.Com.Atproto.Space.NotifySpaceUpdate.Main
module Space_uri = Util.Space_uri
module Tid = Mist.Tid

let notice_of_update
    ({writer= {did= repo; state; space_rev}; previous= prev_space_rev; _} :
      Store.update ) : Tid.t * Lexicon.update =
  ( space_rev
  , match state with
    | Written {rev= repo_rev; data} ->
        RepoWrite {repo; repo_rev; data; space_rev; prev_space_rev}
    | Removed ->
        RepoRemoved {repo; space_rev; prev_space_rev} )

(* does everything that [f] does in a transaction of the account's store, and then has
   everyone told about it. nothing is said to apps unless [tell_apps] *)
let save ~tell_apps db store (f : Store.tx -> 'a Lwt.t) : 'a Lwt.t =
  (* what has to arrive is written down before the changes are saved *)
  let prepare_updates (tx : Store.tx) (space, updates) =
    let now = !Clock.now () in
    let%lwt active = Store.list_active_registrations tx.conn space ~now in
    let%lwt expired = Store.claim_expired_registrations tx space ~now in
    let updates = List.map notice_of_update updates in
    let space_rev, _ = List.nth updates (List.length updates - 1) in
    let%lwt () = Outbox.put_expirations space ~space_rev expired db in
    Lwt.return (space, active, updates)
  in
  let%lwt result, updates =
    Store.transact store (fun tx ->
        let%lwt result = f tx in
        let%lwt () =
          Outbox.put_repo_notices ~did:tx.store.did
            (List.sort_uniq compare tx.changed_elsewhere)
            db
        in
        let updates_by_space =
          List.map
            (fun ({space; _} : Store.update) -> space)
            (if tell_apps then tx.updates else [])
          |> List.sort_uniq compare
          |> List.map (fun space ->
              ( space
              , List.rev
                  (List.filter
                     (fun (update : Store.update) -> update.space = space)
                     tx.updates ) ) )
        in
        let%lwt updates =
          Lwt_list.map_s (prepare_updates tx) updates_by_space
        in
        Lwt.return (result, updates) )
  in
  Outbox.wake () ;
  List.iter
    (fun (space, active, updates) -> Updates.send space active updates)
    updates ;
  Lwt.return result

(* for requests of the account [did]. fails if it was deactivated or deleted since they
   were authorized *)
let transact ~did db (f : Store.tx -> 'a Lwt.t) : 'a Lwt.t =
  let%lwt store = User_store.connect did in
  save ~tell_apps:true db store (fun tx ->
      let%lwt () = Repository.assert_active ~did db in
      f tx )

(* for what [actor] brings along from another server. the account isn't always active yet,
   but it still has to be the one whose request was authorized, which can be a while ago
   if there was a lot to receive. someone could've deleted it and created it again *)
let import (actor : Data_store.Types.actor) db (f : Store.tx -> 'a Lwt.t) :
    'a Lwt.t =
  let did = actor.did in
  let find_actor () =
    match%lwt Data_store.get_actor_by_identifier did db with
    | Some found when found.created_at = actor.created_at ->
        Lwt.return found
    | _ ->
        Errors.invalid_request ~name:"RepoNotFound" "the account was deleted"
  in
  let%lwt {deactivated_at; _} = find_actor () in
  let%lwt store = User_store.connect did in
  save ~tell_apps:(deactivated_at = None) db store (fun tx ->
      let%lwt _ = find_actor () in
      f tx )

(* for an account that's about to be active here, maybe for the first time. the authority
   of every space that it has written to is told about its repo, since it can be on another
   server than before, and apps are told what had to wait until now. this has to be done in
   the same transaction as activating it, with the lock of the account. [Outbox.wake] sends
   what that added *)
let announce_account ~did : (Caqti_lwt.connection -> _ Lwt_result.t) Lwt.t =
  let%lwt store = User_store.connect did in
  let%lwt spaces =
    Util.Sqlite.transaction ~immediate:true store.db (fun conn ->
        let%lwt () = Store.renew_deletions conn in
        Store.list_spaces_of_others store conn )
  in
  Lwt.return (fun conn ->
      let open Lwt_result.Syntax in
      let* () = Outbox.renew_app_notices ~did conn in
      Outbox.add_repo_notices ~did spaces conn )

(* the apps that are registered for a space are told if it's deleted, also the ones whose
   registration has expired *)
let delete_space (space : Space_uri.space) db : unit Lwt.t =
  let%lwt () =
    transact ~did:space.authority db (fun tx ->
        let%lwt registrations = Store.list_registrations tx.conn space in
        let%lwt () = Outbox.put_deletions space registrations db in
        (* it's fine if it was deleted before *)
        Lwt.map ignore (Store.delete_space tx space) )
  in
  Updates.forget_space space ; Lwt.return_unit

(* takes registrations of apps away. [f] returns the ones that it has deleted *)
let delete_registrations (space : Space_uri.space)
    (f : Store.tx -> Store.registration list Lwt.t) : unit Lwt.t =
  let%lwt store = User_store.connect space.authority in
  let%lwt deleted = Store.transact store f in
  Updates.forget_registrations space deleted ;
  Lwt.return_unit

(* for when the server that has [repo], which can be this one, says that there's something
   new in it. raises SpaceNotFound if the repo isn't allowed to be in the space, too, since
   it's nobody else's business that there is one. [limit_new_writers] is called before
   one is added that the space's authority has never heard of. [is_here] is whether the
   repo is on this server too. its rev is right then, also if it's from when the clock was
   ahead. if it's on another server since, that one's revs can be lower, and are the right
   ones

   a writer that was removed is only back with a newer rev than before. but after a few
   days, nobody knows that rev anymore, see retention.ml. so then the last thing that they
   wrote is enough, if they may write at all *)
let receive ?(limit_new_writers = ignore) ?(is_here = false)
    (space : Space_uri.space) ~repo ~rev ~data db : unit Lwt.t =
  if (not is_here) && Clock.is_in_future rev then
    Errors.invalid_request ~name:"FutureRev" "repoRev is in the future" ;
  let%lwt signing_key, is_active =
    match%lwt Data_store.get_actor_by_identifier space.authority db with
    | None ->
        Store.space_not_found ()
    | Some {deactivated_at= None; signing_key; _} ->
        Lwt.return (signing_key, true)
    | Some {signing_key; _} -> (
      (* it could be about to move here, or have moved away. the server that it's at
         now is the one that has to know *)
      match%lwt
        Remote.find_host ~did:space.authority db
      with
      | Ok (Here _) ->
          Lwt.return (signing_key, false)
      | Ok (Elsewhere _ | Nowhere) | Error _ ->
          Errors.upstream_failure
            ("the account " ^ space.authority ^ " isn't active on this server")
      )
  in
  let%lwt store = User_store.connect space.authority in
  (* [answer] is what a managing app said *)
  let rec go answer =
    let%lwt managing_app =
      save ~tell_apps:is_active db store (fun tx ->
          let%lwt policy =
            match%lwt Store.get_space tx.conn space with
            | Some (Active {policy; _}) ->
                Lwt.return (Policy.of_yojson policy)
            | Some (Deleted _) | None ->
                Store.space_not_found ()
          in
          let%lwt known = Store.get_writer_rev tx.conn space ~did:repo in
          let%lwt member = Store.get_member tx.conn space ~did:repo in
          let add () =
            if known = None && member = None then limit_new_writers () ;
            let%lwt () = Store.put_writer tx space ~did:repo ~rev ~data in
            Lwt.return_none
          in
          let is_known =
            Option.fold known ~none:false ~some:(fun known ->
                known = rev || (known > rev && not (Clock.is_in_future known)) )
          in
          match policy with
          | _ when is_known ->
              Lwt.return_none
          | Error _ ->
              Store.space_not_found ()
          | Ok policy -> (
            match (Policy.may_write policy space ~did:repo ~member, answer) with
            | Allowed, _ ->
                add ()
            | Refused, _ ->
                Store.space_not_found ()
            | Ask managing_app, Some (asked, (access : Policy.access))
              when managing_app = asked ->
                if access.write then add () else Store.space_not_found ()
            | Ask _, Some _ ->
                Errors.upstream_failure
                  "the app that manages this space changed meanwhile. try again"
            | Ask managing_app, None ->
                Lwt.return_some managing_app ) )
    in
    match managing_app with
    | None ->
        Lwt.return_unit
    | Some managing_app ->
        let%lwt access =
          Managing_app.check_access space ~managing_app ~did:(Some repo)
            ~client_id:None
            ~signing_key:(Kleidos.parse_multikey_str signing_key)
        in
        go (Some (managing_app, access))
  in
  go None
