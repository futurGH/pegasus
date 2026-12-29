(* sends the notices in the outbox, and tries again if that doesn't work *)

module Lexicon = Lexicons.Com.Atproto.Space
module Space_uri = Util.Space_uri

type outcome =
  | Arrived
  | Not_owed  (** it isn't true anymore *)
  | Refused of string  (** there's no point in trying again *)
  | Failed of string
  | On_hold  (** the account that it's from is deactivated *)

let outcome_of_answer : Remote.answer -> outcome = function
  | Accepted _ ->
      Arrived
  | Rejected reason ->
      Refused reason
  | Unavailable reason ->
      Failed reason

(* tells the authority of a space about the state of [actor]'s repo in it *)
let tell_authority (actor : Data_store.Types.actor) (space : Space_uri.space)
    ({rev; hash} : Store.repo) db : outcome Lwt.t =
  let data = Lthash.digest hash in
  let tell : Remote.host -> outcome Lwt.t = function
    | Nowhere ->
        Lwt.return (Refused "the account isn't on this server")
    | Here _ -> (
      match%lwt Changes.receive space ~repo:actor.did ~rev ~data db with
      | () ->
          Lwt.return Arrived
      | exception Errors.InvalidRequestError (name, _) ->
          Lwt.return (Refused name) )
    | Elsewhere endpoint ->
        let nsid = Lexicon.NotifyRepoUpdate.Main.nsid in
        let token =
          Jwt.generate_service_jwt ~did:actor.did ~lxm:nsid
            ~aud:(Token.audience_of_authority space.authority)
            ~signing_key:(Kleidos.parse_multikey_str actor.signing_key)
        in
        Remote.call ~token ~endpoint ~nsid
          (Lexicon.NotifyRepoUpdate.Main.input_to_yojson
             { space= Space_uri.space_to_string space
             ; repo= actor.did
             ; repo_rev= rev
             ; data } )
        |> Lwt.map outcome_of_answer
  in
  let did = space.authority in
  match%lwt Remote.find_host ~did db with
  | Error reason ->
      Lwt.return (Failed reason)
  | Ok host -> (
      let%lwt outcome = tell host in
      match (outcome, host) with
      | (Refused _ | Failed _), Elsewhere _ -> (
        (* it could have moved *)
        match%lwt
          Remote.find_host ~skip_cache:true ~did db
        with
        | Ok newer when newer <> host ->
            tell newer
        | Ok _ | Error _ ->
            Lwt.return outcome )
      | _ ->
          Lwt.return outcome )

let tell_app ({endpoint; token} : Store.registration) ~space update :
    outcome Lwt.t =
  let open Lexicon.NotifySpaceUpdate.Main in
  Remote.call ~endpoint ~nsid (input_to_yojson {space; token; update})
  |> Lwt.map outcome_of_answer

let deliver ({did; space= uri; kind; _} : Outbox.notice) db : outcome Lwt.t =
  match%lwt Data_store.get_actor_by_identifier did db with
  | None ->
      Lwt.return Not_owed
  | Some {deactivated_at= Some _; _} ->
      Lwt.return On_hold
  | Some actor -> (
      let space = Option.get (Space_uri.parse_space uri) in
      let%lwt store = User_store.connect did in
      match kind with
      | Repo_changed -> (
        match%lwt Store.read store (fun conn -> Store.get_repo conn space) with
        | None ->
            Lwt.return Not_owed
        | Some repo ->
            tell_authority actor space repo db )
      | Space_deleted app -> (
        match%lwt Store.read store (fun conn -> Store.get_space conn space) with
        | Some (Deleted _) ->
            tell_app app ~space:uri (SpaceDeleted ())
        | Some (Active _) | None ->
            Lwt.return Not_owed )
      | Registration_expired (app, space_rev) ->
          if%lwt
            Store.read store (fun conn ->
                Store.is_registration_expired conn space app
                  ~now:(!Clock.now ()) )
          then tell_app app ~space:uri (RegistrationExpired {space_rev})
          else Lwt.return Not_owed )

(* an app that can't be told that its registration has expired, or doesn't want to be,
   isn't told anything anymore *)
let give_up (notice : Outbox.notice) db : unit Lwt.t =
  let%lwt () =
    match (notice.kind, Space_uri.parse_space notice.space) with
    | Registration_expired (app, _), Some space ->
        let%lwt store = User_store.connect notice.did in
        Store.transact store (fun tx ->
            Store.delete_registration tx space app ~expired_by:(!Clock.now ()) )
    | _ ->
        Lwt.return_unit
  in
  Outbox.remove notice db

let process (notice : Outbox.notice) db : unit Lwt.t =
  let%lwt outcome =
    try%lwt deliver notice db with
    | Lwt.Canceled as exn ->
        Lwt.reraise exn
    | exn ->
        Lwt.return (Failed (Printexc.to_string exn))
  in
  let log_failure what reason =
    Log.warn (fun log ->
        log "%s %s about a space of %s (attempt %d): %s" what notice.recipient
          notice.did (notice.attempts + 1) reason )
  in
  let is_last = notice.expires_at <= !Clock.now () in
  match outcome with
  | Arrived | Not_owed ->
      Outbox.remove notice db
  | Refused reason ->
      log_failure "gave up telling" reason ;
      give_up notice db
  | Failed reason when is_last ->
      log_failure "gave up telling" reason ;
      give_up notice db
  | On_hold when is_last ->
      give_up notice db
  | Failed reason ->
      log_failure "couldn't tell" reason ;
      Outbox.try_later notice db
  | On_hold ->
      Outbox.try_later notice db

(* at once *)
let max_running = ref 40

(* where someone's notices go is up to them, and a server can take a while to answer. so
   that nobody has to wait for that, there's a limit for the same sender or recipient, and
   some room is only for senders that have nothing on the way yet, who are also first *)
let max_running_for_one = ref 8

let max_running_for_busy = ref 30

let running : (int, Outbox.notice) Hashtbl.t = Hashtbl.create 16

let count_running condition =
  Hashtbl.fold
    (fun _ notice n -> if condition notice then n + 1 else n)
    running 0

(* the values of [f] that at least [count] running notices have *)
let find_busy ~count f =
  Hashtbl.to_seq_values running
  |> Seq.map f |> List.of_seq |> List.sort_uniq compare
  |> List.filter (fun value ->
      count_running (fun notice -> f notice = value) >= count )

let recipient ({recipient; _} : Outbox.notice) = recipient

let count_from sender =
  count_running (fun notice -> Outbox.sender notice = sender)

(* whether there's room for a notice *)
let can_start (notice : Outbox.notice) =
  let from_sender = count_from (Outbox.sender notice) in
  ( Hashtbl.length running
  < if from_sender = 0 then !max_running else !max_running_for_busy )
  && from_sender < !max_running_for_one
  && count_running (fun other -> other.recipient = notice.recipient)
     < !max_running_for_one

(* the first ones are from those who have the fewest on the way by then *)
let take_turns (notices : Outbox.notice list) : Outbox.notice list =
  let counts = Hashtbl.create 16 in
  List.map
    (fun notice ->
      let sender = Outbox.sender notice in
      let count =
        match Hashtbl.find_opt counts sender with
        | Some count ->
            count
        | None ->
            count_from sender
      in
      Hashtbl.replace counts sender (count + 1) ;
      (count, notice) )
    notices
  |> List.stable_sort (fun (a, _) (b, _) -> Int.compare a b)
  |> List.map snd

let start (notice : Outbox.notice) db =
  Hashtbl.replace running notice.id notice ;
  Lwt.async (fun () ->
      let%lwt () =
        try%lwt process notice db
        with exn ->
          Log.err (fun log ->
              log "couldn't process a notice about a space: %s"
                (Printexc.to_string exn) ) ;
          (* it's still there, and would be next again *)
          !Clock.sleep 60.
      in
      Hashtbl.remove running notice.id ;
      (* another one could have waited for that *)
      Outbox.has_new := true ;
      Outbox.wake () ;
      Lwt.return_unit )

(* that many are looked at together *)
let batch_size = ref 200

(* starts to send everything that it's time for, as far as there's room *)
let rec start_due db : unit Lwt.t =
  let count = Hashtbl.length running in
  if count >= !max_running then Lwt.return_unit
  else
    let max_for_sender =
      if count < !max_running_for_busy then !max_running_for_one else 1
    in
    let%lwt due =
      Outbox.list_due db ~limit:!batch_size
        ~ids:(List.of_seq (Hashtbl.to_seq_keys running))
        ~senders:(find_busy ~count:max_for_sender Outbox.sender)
        ~recipients:(find_busy ~count:!max_running_for_one recipient)
    in
    let started =
      List.filter
        (fun notice ->
          let can_start = can_start notice in
          if can_start then start notice db ;
          can_start )
        (take_turns due)
    in
    (* there can be others after them, for which there's still room *)
    if
      List.compare_length_with due !batch_size >= 0
      && not (List.is_empty started)
    then start_due db
    else Lwt.return_unit

(* sends everything that it's time for, and returns once that's done *)
let rec run_due db : unit Lwt.t =
  Outbox.has_new := false ;
  let%lwt () = start_due db in
  if !Outbox.has_new then run_due db
  else if Hashtbl.length running = 0 then Lwt.return_unit
  else
    let%lwt () = Lwt_condition.wait Outbox.woken in
    run_due db

let run ?(poll_interval = 10.) db =
  let rec loop () =
    Outbox.has_new := false ;
    let started = Unix.gettimeofday () in
    let%lwt () = start_due db in
    (* with lots of them that takes a while, and everyone else needs the database too *)
    let%lwt () =
      Lwt_unix.sleep (Float.min 1. (10. *. (Unix.gettimeofday () -. started)))
    in
    let%lwt () =
      if !Outbox.has_new then Lwt.return_unit
      else
        Lwt.pick [Lwt_unix.sleep poll_interval; Lwt_condition.wait Outbox.woken]
    in
    loop ()
  in
  let rec restart () =
    let%lwt () =
      try%lwt loop () with
      | Lwt.Canceled as exn ->
          Lwt.reraise exn
      | exn ->
          Log.err (fun log ->
              log "sending notices about spaces was interrupted: %s"
                (Printexc.to_string exn) ) ;
          Lwt_unix.sleep 60.
    in
    restart ()
  in
  restart ()

let start_worker db = Lwt.async (fun () -> run db)
