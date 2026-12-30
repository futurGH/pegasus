(* what has to be done about spaces after databases were replaced with their backups.

   what's in them can be older than what apps and other servers know. they go by revs, and
   ignore everything that isn't newer. so everything gets a new rev, and they're told about
   it. this server is also one of those others: the backup of the account that a space
   belongs to can be older than what someone else here has written to it.

   this can't find out who wrote to a space from another server since the backup was made.
   that server only tells this one about it when they write again *)

module Space_uri = Util.Space_uri

(* backups that this server makes have a mark already. this is for other copies. nothing
   else can be using the databases, so the server has to be stopped *)

let mark_account did : (unit, string) Lwt_result.t =
  if not (User_store.has_file did) then
    Lwt.return_error "there's no database for this account"
  else
    match%lwt
      User_store.peek did (fun conn -> Util.Sqlite.set_from_backup conn true)
    with
    | result ->
        Lwt.return result
    | exception exn ->
        Lwt.return_error
          (Option.value
             (Util.Sqlite.explain_error exn)
             ~default:(Printexc.to_string exn) )

(* the main database and those of all accounts. returns how many of these that worked for,
   and what went wrong with others *)
let mark_all () : (int * (string * string) list) Lwt.t =
  let%lwt db = Data_store.connect () in
  let%lwt dids = Data_store.list_dids db in
  let%lwt () =
    Util.Sqlite.use_pool db (fun conn -> Util.Sqlite.set_from_backup conn true)
  in
  Lwt_list.fold_left_s
    (fun (count, failed) did ->
      match%lwt mark_account did with
      | Ok () ->
          Lwt.return (count + 1, failed)
      | Error reason ->
          Lwt.return (count, (did, reason) :: failed) )
    (0, []) dids

(* false for the ones that can't be read. these are in the log anyway once they're needed *)
let is_restored did : bool Lwt.t =
  let%lwt () = Lwt.pause () in
  match%lwt User_store.peek did Util.Sqlite.is_from_backup with
  | Ok is_restored ->
      Lwt.return is_restored
  | Error _ ->
      Lwt.return_false
  | exception (Lwt.Canceled as exn) ->
      Lwt.reraise exn
  | exception _ ->
      Lwt.return_false

(* gives everything that the account has in spaces a new rev, and tells everyone about it.
   if the account isn't active, they're told once it is *)
let renew did db : unit Lwt.t =
  match%lwt Data_store.get_actor_by_identifier did db with
  | None ->
      Lwt.return_unit
  | Some {deactivated_at; _} ->
      let%lwt store = User_store.connect did in
      let%lwt repos, own =
        Store.read store (fun conn ->
            let%lwt repos = Store.list_spaces_of_others store conn in
            let%lwt own = Store.list_own_spaces conn in
            Lwt.return (repos, own) )
      in
      let save f =
        let%lwt () =
          Changes.save ~tell_apps:(deactivated_at = None) db store f
        in
        (* the account's own requests come in between *)
        Lwt.pause ()
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun space ->
            save (fun tx ->
                let%lwt before = Store.get_space_rev tx.conn space in
                let%lwt () = Store.renew_writers tx space ~latest:None in
                let%lwt () = Store.add_last_update tx space ~before in
                Store.renew_repo tx space ~previous:None ) )
          own
      in
      Lwt_list.iter_s
        (fun space -> save (fun tx -> Store.renew_repo tx space ~previous:None))
        repos

(* the spaces of others that an account here has a repo in. none if they can't be looked up.
   that doesn't have to work for the others to be done *)
let list_repos did : Space_uri.space list Lwt.t =
  let list conn =
    let open Lwt_result.Syntax in
    let* tables = User_store.Queries.count_tables ~name:"space_repo" conn in
    if tables = 0 then Lwt.return_ok []
    else
      Store.Queries.list_repos conn
      |> Lwt_result.map (List.filter_map Space_uri.parse_space)
  in
  let failed reason =
    if User_store.has_file did then
      Log.err (fun log ->
          log
            "couldn't look up which spaces %s has written to: %s. their lists \
             of writers can be out of date until it writes to them again"
            did reason ) ;
    Lwt.return_nil
  in
  match%lwt User_store.peek did list with
  | Ok repos ->
      Lwt.return
        (List.filter
           (fun (space : Space_uri.space) -> space.authority <> did)
           repos )
  | Error reason ->
      failed reason
  | exception (Lwt.Canceled as exn) ->
      Lwt.reraise exn
  | exception exn ->
      failed
        (Option.value
           (Util.Sqlite.explain_error exn)
           ~default:(Printexc.to_string exn) )

(* one account with trouble doesn't keep the others from this. returns the ones that it
   worked for *)
let for_each what dids (f : string -> unit Lwt.t) : string list Lwt.t =
  Lwt_list.filter_s
    (fun did ->
      try%lwt
        let%lwt () = f did in
        Lwt.return_true
      with
      | Lwt.Canceled as exn ->
          Lwt.reraise exn
      | _ when not (User_store.has_file did) ->
          Lwt.return_true
      | exn ->
          Log.err (fun log ->
              log "couldn't %s of %s: %s" what did (Printexc.to_string exn) ) ;
          Lwt.return_false )
    dids

let forget_mark conn = Util.Sqlite.set_from_backup conn false

let tell_others ~is_main_restored ~dids ~restored db : unit Lwt.t =
  if is_main_restored then
    Log.warn (fun log ->
        log
          "pegasus.db is from a backup. it can have older keys than the ones \
           that accounts have published since, and apps can't read the spaces \
           of these accounts then. run kem-keys check to find them" ) ;
  Log.info (fun log ->
      log
        "the databases of %d accounts are from a backup. telling others what \
         these have in spaces now"
        (List.length restored) ) ;
  let%lwt renewed =
    for_each "announce the spaces" restored (fun did -> renew did db)
  in
  let is_restored = Hashtbl.create 64 in
  List.iter (fun did -> Hashtbl.replace is_restored did ()) restored ;
  let others =
    List.filter (fun did -> not (Hashtbl.mem is_restored did)) dids
  in
  (* the lists of the restored accounts can be older than what others here have written.
     what's still to be sent is in the main database, so without the latest one, that can
     be about anything *)
  let%lwt told =
    for_each "announce the repos in spaces" others (fun did ->
        let%lwt () = Lwt.pause () in
        let%lwt repos = list_repos did in
        Outbox.put_repo_notices ~did
          (List.filter
             (fun ({authority; _} : Space_uri.space) ->
               is_main_restored || Hashtbl.mem is_restored authority )
             repos )
          db )
  in
  Outbox.wake () ;
  (* if the server is stopped before this, or the notices couldn't be saved, all of it is
     done again the next time that it's started *)
  if List.compare_lengths told others < 0 then Lwt.return_unit
  else
    let%lwt _ =
      for_each "finish restoring the database" renewed (fun did ->
          let%lwt store = User_store.connect did in
          User_store.with_write_lock store (fun () ->
              Util.Sqlite.use_pool store.db forget_mark ) )
    in
    let%lwt () = Util.Sqlite.use_pool db forget_mark in
    Log.info (fun log -> log "finished telling others what was restored") ;
    Lwt.return_unit

let run db : unit Lwt.t =
  let%lwt is_main_restored =
    Util.Sqlite.use_pool db Util.Sqlite.is_from_backup
  in
  let%lwt dids = Data_store.list_dids db in
  let%lwt restored = Lwt_list.filter_s is_restored dids in
  if is_main_restored || not (List.is_empty restored) then
    tell_others ~is_main_restored ~dids ~restored db
  else Lwt.return_unit

let start db =
  Lwt.async (fun () ->
      try%lwt run db
      with exn ->
        Log.err (fun log ->
            log
              "couldn't tell others what's in spaces after restoring a backup: \
               %s"
              (Printexc.to_string exn) ) ;
        Lwt.return_unit )
