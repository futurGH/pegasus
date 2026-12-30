(* deletes what's only kept for a while, once a day:

   - the log of an account's repo in a space, for apps that only need what's new. after
     that they have to read all of the repo
   - writers that were removed from a space. apps find out about that from the list of
     them, and have to read all of it if they haven't for longer than this
   - that there was a space, after it was deleted. apps find out when they want to read it
     again, and delete what they have of it. so this waits until all that were registered
     for it have been told, or can't be

   the registrations of apps aren't deleted here, also if they've expired, because these
   apps have to be told if the space is deleted. there's a limit on how many of them a space
   can have *)

module Space_uri = Util.Space_uri

(* in milliseconds *)

let log_age = ref (Env.space_log_days * Util.Time.day)

(* the protocol asks for at least three. an app that goes by that can still be reading the
   list when they're over *)
let removed_writer_age = ref (4 * Util.Time.day)

(* telling apps takes three and a half days at most. the rest is for the ones that weren't
   registered, or couldn't be told *)
let deleted_space_age = ref (30 * Util.Time.day)

(* rows that are deleted at once, which takes a few milliseconds *)
let batch_size = ref 1000

(* after each batch and account, so that this only takes up a small part of the time, however
   much there is to do *)
let pause started =
  !Clock.sleep
    (Float.min 1. (Float.max 0.001 (10. *. (Unix.gettimeofday () -. started))))

let rec in_batches (f : 'a -> 'a option Lwt.t) (from : 'a) : unit Lwt.t =
  let started = Unix.gettimeofday () in
  let%lwt next = f from in
  let%lwt () = pause started in
  match next with None -> Lwt.return_unit | Some next -> in_batches f next

(* the log is only needed from here on *)
let log_start ~now = Store.rev_at (now - !log_age)

(* what was done, for the log *)
type counts = {mutable logs: int; mutable writers: int; mutable spaces: int}

(* [is_active] is whether the account is. nobody can find out that a space was deleted, or
   read its list of writers, while it isn't *)
let clean_space (store : User_store.t) (space : Space_uri.space) ~is_active ~now
    counts db : Store.outdated -> unit Lwt.t =
  let limit = !batch_size in
  function
  | Log ->
      let before = log_start ~now in
      counts.logs <- counts.logs + 1 ;
      in_batches
        (fun () ->
          let%lwt has_more =
            Store.transact store (fun tx ->
                Store.forget_ops tx space ~before ~limit )
          in
          Lwt.return (if has_more then Some () else None) )
        ()
  | Removed_writers when not is_active ->
      Lwt.return_unit
  | Removed_writers ->
      counts.writers <- counts.writers + 1 ;
      in_batches
        (fun cursor ->
          Store.transact store (fun tx ->
              Store.forget_removed_writers tx space ~cursor
                ~removed_by:(now - !removed_writer_age)
                ~limit ) )
        ""
  | Deleted_space ->
      let%lwt is_told =
        if is_active then Lwt.map not (Outbox.has_deletion space db)
        else Lwt.return_false
      in
      if is_told then
        let%lwt is_forgotten =
          Store.transact store (fun tx ->
              Store.forget_deleted_space tx space
                ~deleted_by:(now - !deleted_space_age) )
        in
        Lwt.return (if is_forgotten then counts.spaces <- counts.spaces + 1)
      else Lwt.return_unit

let clean_account did counts db : unit Lwt.t =
  let now = !Clock.now () in
  match%lwt
    User_store.peek did
      (Store.list_outdated ~log_start:(log_start ~now)
         ~removed_by:(now - !removed_writer_age)
         ~deleted_by:(now - !deleted_space_age) )
  with
  | Error reason ->
      failwith reason
  | Ok [] ->
      Lwt.return_unit
  | Ok outdated -> (
    match%lwt Data_store.get_actor_by_identifier did db with
    | None ->
        Lwt.return_unit
    | Some {deactivated_at; _} ->
        let%lwt store = User_store.connect did in
        Lwt_list.iter_s
          (fun (uri, kind) ->
            match Space_uri.parse_space uri with
            | Some space ->
                clean_space store space ~is_active:(deactivated_at = None) ~now
                  counts db kind
            | None ->
                Lwt.return_unit )
          outdated )

let clean_all db : unit Lwt.t =
  let counts = {logs= 0; writers= 0; spaces= 0} in
  let%lwt () = Data_store.delete_expired_space_tokens db in
  let%lwt dids = Data_store.list_dids db in
  let%lwt () =
    Lwt_list.iter_s
      (fun did ->
        let started = Unix.gettimeofday () in
        let%lwt () =
          try%lwt clean_account did counts db with
          (* it has nothing here, or was deleted meanwhile *)
          | _ when not (User_store.has_file did) ->
              Lwt.return_unit
          | exn ->
              Log.err (fun log ->
                  log
                    "couldn't delete what %s doesn't need for spaces anymore: \
                     %s"
                    did (Printexc.to_string exn) ) ;
              Lwt.return_unit
        in
        pause started )
      dids
  in
  Log.info (fun log ->
      log
        "finished the daily clean-up for spaces. logs that were shortened: %d, \
         spaces with writers who were removed: %d, deleted spaces that were \
         forgotten: %d"
        counts.logs counts.writers counts.spaces ) ;
  Lwt.return_unit

(* if the server wasn't running for a long time, apps are only told now that a space was
   deleted, and then ask about it. that has to be over before it's forgotten *)
let first_delay = 60. *. 60.

let interval = 24. *. 60. *. 60.

let start db =
  let rec loop delay =
    let%lwt () = !Clock.sleep delay in
    let%lwt () =
      try%lwt clean_all db
      with exn ->
        Log.err (fun log ->
            log "couldn't delete what isn't needed for spaces anymore: %s"
              (Printexc.to_string exn) ) ;
        Lwt.return_unit
    in
    loop interval
  in
  Lwt.async (fun () -> loop first_delay)
