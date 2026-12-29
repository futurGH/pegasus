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

(* other servers' clocks can be a bit ahead of this one's. a repo can't have a rev that's
   far in the future, or it couldn't change anymore until then *)
let max_clock_skew = 5 * Util.Time.minute

(* for when the server that has [repo], which can be this one, says that there's something
   new in it. raises SpaceNotFound if the repo isn't allowed to be in the space, too, since
   it's nobody else's business that there is one. [limit_new_writers] is called before
   one is added that the space's authority has never heard of *)
let receive ?(limit_new_writers = ignore) (space : Space_uri.space) ~repo ~rev
    ~data db : unit Lwt.t =
  if
    Int64.to_int (fst (Tid.to_timestamp_ms rev))
    > !Clock.now () + max_clock_skew
  then Errors.invalid_request ~name:"FutureRev" "repoRev is in the future" ;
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
          match policy with
          | _
            when Option.fold known ~none:false ~some:(fun known -> known >= rev)
            ->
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
