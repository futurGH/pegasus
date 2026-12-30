(* sends the notices in the outbox, and tries again if that doesn't work *)

module Lexicon = Lexicons.Com.Atproto.Space
module Space_uri = Util.Space_uri

type outcome =
  | Arrived
  | Not_owed  (** it isn't true anymore *)
  | Refused of string  (** there's no point in trying again *)
  | Refused_for_now of string  (** that could be over soon, or not be from it *)
  | Failed of string  (** there was no answer *)
  | On_hold  (** the account that it's from is deactivated *)

(* how often a notice is tried at least, also after its time is over, which can be because
   the server wasn't running. with the usual delays, that takes an hour or two, or more
   than a day if it's for an app *)
let min_attempts = 8

(* whether the authority of a space doesn't want to know about a repo, however often it's
   told. [attempts] is how many have failed before.

   the authority can have moved a moment ago, which this server only finds out if it looks
   that up again half a minute later. so nothing is final the first time. other
   implementations have no name of their own for someone who may not write, and that one
   can also be from what's in front of the server.

   everything else can be over a minute later, and nobody would notice if this was given up:
   the clock of one of the servers is wrong, a key that was replaced is still known there,
   or what's in front of the server has a problem *)
let is_final error ~attempts =
  match error with
  | "SpaceNotFound" | "SpaceDeleted" ->
      attempts > 0
  | "Forbidden" ->
      attempts + 1 >= min_attempts
  | _ ->
      false

(* tells the authority of a space about the state of [actor]'s repo in it *)
let tell_authority (actor : Data_store.Types.actor) (space : Space_uri.space)
    ({rev; hash} : Store.repo) ~attempts db : outcome Lwt.t =
  let data = Lthash.digest hash in
  let outcome_of_answer : Remote.answer -> outcome = function
    | Accepted _ ->
        Arrived
    | Rejected {reason; error= Some error} when is_final error ~attempts ->
        Refused reason
    | Rejected {reason; _} ->
        Refused_for_now reason
    | Unavailable reason ->
        Failed reason
  in
  let tell : Remote.host -> outcome Lwt.t = function
    | Nowhere ->
        let reason = "the account isn't on this server" in
        Lwt.return
          (if attempts > 0 then Refused reason else Refused_for_now reason)
    | Here _ -> (
      match%lwt
        Changes.receive space ~is_here:true ~repo:actor.did ~rev ~data db
      with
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
        Remote.tell ~token ~endpoint ~nsid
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
      | (Refused _ | Refused_for_now _ | Failed _), Elsewhere _ -> (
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

(* an app that doesn't want to know this is told a few more times, since nothing shows
   whether it was the app that refused. what's in front of it can have names for errors too,
   and an app that never hears that a space was deleted keeps everything in it *)
let tell_app ({endpoint; token} : Store.registration) ~space update :
    outcome Lwt.t =
  let open Lexicon.NotifySpaceUpdate.Main in
  let%lwt answer =
    Remote.tell ~endpoint ~nsid (input_to_yojson {space; token; update})
  in
  Lwt.return
    ( match answer with
    | Accepted _ ->
        Arrived
    | Rejected {reason; _} ->
        Refused_for_now reason
    | Unavailable reason ->
        Failed reason )

let deliver ({did; space= uri; kind; attempts; _} : Outbox.notice) db :
    outcome Lwt.t =
  match%lwt Data_store.get_actor_by_identifier did db with
  | None ->
      Lwt.return Not_owed
  | Some {deactivated_at= Some _; _} ->
      Lwt.return On_hold
  | Some actor -> (
      let space = Option.get (Space_uri.parse_space uri) in
      let%lwt store = User_store.connect did in
      (* the change that this is about could still be about to be saved *)
      let read f = Store.read_when_saved store f in
      match kind with
      | Repo_changed -> (
        match%lwt read (fun conn -> Store.get_repo conn space) with
        | None ->
            Lwt.return Not_owed
        | Some repo ->
            tell_authority actor space repo ~attempts db )
      | Space_deleted app -> (
        match%lwt read (fun conn -> Store.get_space conn space) with
        | Some (Deleted _) ->
            tell_app app ~space:uri (SpaceDeleted ())
        | Some (Active _) | None ->
            Lwt.return Not_owed )
      | Registration_expired (app, space_rev) ->
          if%lwt
            read (fun conn ->
                Store.is_registration_expired conn space app
                  ~now:(!Clock.now ()) )
          then tell_app app ~space:uri (RegistrationExpired {space_rev})
          else Lwt.return Not_owed )

(* an app that can't be told that its registration has expired isn't told anything anymore *)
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
  let started = Unix.gettimeofday () in
  let%lwt outcome =
    try%lwt deliver notice db with
    | Lwt.Canceled as exn ->
        Lwt.reraise exn
    | exn ->
        Lwt.return (Failed (Printexc.to_string exn))
  in
  ( match outcome with
  | (Arrived | Refused _ | Refused_for_now _ | Failed _)
    when Util.Syntax.is_did notice.recipient ->
      Room.note_speed notice.recipient
        ~answered:(match outcome with Failed _ -> false | _ -> true)
        ~seconds:(Unix.gettimeofday () -. started)
  | _ ->
      () ) ;
  let log_failure what reason =
    let whom =
      match (notice.kind, Space_uri.parse_space notice.space) with
      | Repo_changed, Some {authority; _} ->
          authority
      | _ ->
          notice.recipient
    in
    Log.warn (fun log ->
        log "%s %s about a space of %s (attempt %d): %s" what whom notice.did
          (notice.attempts + 1) reason )
  in
  let is_expired = notice.expires_at <= !Clock.now () in
  match outcome with
  | Arrived | Not_owed ->
      Outbox.remove notice db
  | Refused reason ->
      log_failure "gave up telling" reason ;
      give_up notice db
  | (Refused_for_now reason | Failed reason)
    when is_expired && notice.attempts + 1 >= min_attempts ->
      log_failure "gave up telling" reason ;
      give_up notice db
  (* authorities are told about the repos of an account when it's active again. nobody else
     tells the apps *)
  | On_hold when is_expired && not (Outbox.is_for_app notice.kind) ->
      Outbox.remove notice db
  | Refused_for_now reason | Failed reason ->
      log_failure "couldn't tell" reason ;
      Outbox.try_later notice db
  | On_hold ->
      Outbox.try_later notice db

(* an account whose notices go to servers that don't answer only makes its own ones wait *)
let room =
  Room.create
    {all= 40; busy= 30; unproven= 30; unproven_busy= 20; sender= 8; host= 8}

let running : (int, unit) Hashtbl.t = Hashtbl.create 16

(* the first ones are from the senders whose turn it is by then *)
let take_turns (notices : Outbox.notice list) : Outbox.notice list =
  let turns = Hashtbl.create 16 in
  List.map
    (fun notice ->
      let sender = Outbox.sender notice in
      let ((count, last) as turn) =
        match Hashtbl.find_opt turns sender with
        | Some turn ->
            turn
        | None ->
            Room.get_turn room sender
      in
      Hashtbl.replace turns sender (count + 1, last) ;
      (turn, notice) )
    notices
  |> List.stable_sort (fun (a, _) (b, _) -> compare a b)
  |> List.map snd

(* false if there's no place for it *)
let start (notice : Outbox.notice) db : bool =
  let sender = Outbox.sender notice and host = notice.recipient in
  let has_place = Room.has_place room ~sender ~host in
  if has_place then (
    let place = Room.take room ~sender ~host in
    Hashtbl.replace running notice.id () ;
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
        Room.leave room place ;
        (* another one could have waited for that *)
        Outbox.has_new := true ;
        Outbox.wake () ;
        Lwt.return_unit ) ) ;
  has_place

(* that many are looked at together *)
let batch_size = ref 200

(* finding out that nobody else is waiting can mean looking at all notices. so afterwards
   that's not done for so many times as long as it took *)
let time_without_turns = ref 20.

let turns_again_at = ref 0.

(* starts to send everything that it's time for, as far as there's room. it starts with
   what has waited the longest. but if there are hosts that take long to answer, everyone
   has a turn before it's anyone's turn again, however much they have waiting *)
let rec start_due db : unit Lwt.t =
  if List.compare_length_with room.taken room.limits.all >= 0 then
    Lwt.return_unit
  else
    let look ~in_turn =
      Outbox.list_due db ~limit:!batch_size
        ~ids:(List.of_seq (Hashtbl.to_seq_keys running))
        ~full:(Room.get_full ~in_turn room)
    in
    let started_at = Unix.gettimeofday () in
    let unproven = Room.count_unproven room in
    let in_turn =
      unproven > 0
      && unproven < room.limits.unproven
      && Hashtbl.length room.served > 0
      && started_at >= !turns_again_at
    in
    let%lwt due =
      match%lwt look ~in_turn with
      | [] when in_turn ->
          let now = Unix.gettimeofday () in
          turns_again_at := now +. (!time_without_turns *. (now -. started_at)) ;
          Hashtbl.reset room.served ;
          look ~in_turn:false
      | due ->
          Lwt.return due
    in
    let started =
      List.filter (fun notice -> start notice db) (take_turns due)
    in
    (* there can be others after them, for which there's still room *)
    if
      (in_turn || List.compare_length_with due !batch_size >= 0)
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
          Util.Time.wait_to_start_over ()
    in
    restart ()
  in
  restart ()

let start_worker db = Lwt.async (fun () -> run db)
