(* telling the apps that are registered for a space about each change of its writers.

   they can tell that they've missed one, since each comes with the rev that the space had
   before it. they also get its latest rev whenever they renew their registration, which
   is every few minutes. so nothing of this is saved, and it's not tried for long.

   where apps are and how fast they answer is up to people that this server knows nothing
   about. so nobody has to wait for an app, except for other slow ones *)

module Lexicon = Lexicons.Com.Atproto.Space.NotifySpaceUpdate.Main
module Tid = Mist.Tid

type state =
  | Idle
  | Ready  (** in [ready] *)
  | Sending  (** in [sending] *)
  | Paused  (** after a failure *)

type app =
  { space: string
  ; registration: Store.registration
  ; host: string
  ; mutable expires_at: int
  ; mutable waiting: (Tid.t * Lexicon.update) list  (** the first one is next *)
  ; mutable state: state
  ; mutable failures: int  (** in a row *)
  ; mutable is_slow: bool  (** the last time *) }

(* at once *)
let max_sending = ref 60

let max_sending_to_slow = ref 30

let max_sending_to_host = ref 10

(* for each app. if there are more, it only gets the last one, and finds the others in
   the list of writers *)
let max_waiting = 20

(* for apps that aren't slow, in seconds *)
let max_time = ref 2.

(* the ones that have something to wait for, or that are slow *)
let apps : (string * string * string, app) Hashtbl.t = Hashtbl.create 16

let ready : app list ref = ref []

let sending : app list ref = ref []

let key {space; registration= {endpoint; token}; _} = (space, endpoint, token)

let count condition apps =
  List.fold_left (fun n app -> if condition app then n + 1 else n) 0 apps

let can_start app =
  count (fun other -> other.host = app.host) !sending < !max_sending_to_host
  && ( (not app.is_slow)
     || count (fun a -> a.is_slow) !sending < !max_sending_to_slow )

let last_one list = List.drop (List.length list - 1) list

(* in milliseconds *)
let pause_after ~failures =
  Int.min (5 * Util.Time.minute)
    (10 * 1000 * Int.shift_left 1 (Int.min 10 (failures - 1)))

let forget_app app =
  app.waiting <- [] ;
  app.state <- Idle ;
  match Hashtbl.find_opt apps (key app) with
  | Some current when current == app ->
      Hashtbl.remove apps (key app)
  | _ ->
      ()

let rec start_next () =
  if List.compare_length_with !sending !max_sending < 0 then
    match List.find_opt can_start !ready with
    | None ->
        ()
    | Some app ->
        ready := List.filter (( != ) app) !ready ;
        app.state <- Sending ;
        sending := app :: !sending ;
        Lwt.async (fun () -> send_next app) ;
        start_next ()

(* it has to be neither ready nor sending *)
and go_on app =
  if app.expires_at <= !Clock.now () then forget_app app
  else if not (List.is_empty app.waiting) then (
    app.state <- Ready ;
    ready := !ready @ [app] ;
    start_next () )
  else if app.is_slow then app.state <- Idle
  else forget_app app

and send_next app : unit Lwt.t =
  match app.waiting with
  | [] ->
      Lwt.return_unit
  | ((_, update) as first) :: rest ->
      app.waiting <- rest ;
      let started = Unix.gettimeofday () in
      let {endpoint; token} : Store.registration = app.registration in
      let%lwt answer =
        try%lwt
          Remote.call ~endpoint ~nsid:Lexicon.nsid
            (Lexicon.input_to_yojson {space= app.space; token; update})
        with exn -> Lwt.return (Remote.Unavailable (Printexc.to_string exn))
      in
      let took = Unix.gettimeofday () -. started in
      sending := List.filter (( != ) app) !sending ;
      app.is_slow <- took > !max_time ;
      ( match answer with
      | Accepted _ ->
          app.failures <- 0 ;
          go_on app
      | Rejected reason ->
          Log.info (fun log ->
              log "%s refused to be told about a space: %s" app.host reason ) ;
          app.failures <- 0 ;
          go_on app
      | Unavailable reason ->
          Log.info (fun log ->
              log "couldn't tell %s about a space: %s" app.host reason ) ;
          app.is_slow <- true ;
          app.failures <- app.failures + 1 ;
          (* it has missed something now, and only needs to know that *)
          app.waiting <- last_one (first :: app.waiting) ;
          app.state <- Paused ;
          Lwt.async (fun () ->
              let ms = !Clock.jitter (pause_after ~failures:app.failures) in
              let%lwt () = !Clock.sleep (float_of_int ms /. 1000.) in
              (* it could be gone by now *)
              if app.state = Paused then go_on app ;
              Lwt.return_unit ) ) ;
      start_next () ; Lwt.return_unit

(* slow ones are only kept while they're registered *)
let forget_expired () =
  let now = !Clock.now () in
  Hashtbl.filter_map_inplace
    (fun _ app ->
      if app.state = Idle && app.expires_at <= now then None else Some app )
    apps

(* the apps come with the time when their registration expires. the updates are in the
   order that they happened in *)
let send ~space (registrations : (Store.registration * int) list)
    (updates : (Tid.t * Lexicon.update) list) : unit =
  if not (List.is_empty updates) then (
    forget_expired () ;
    List.iter
      (fun ((registration : Store.registration), expires_at) ->
        let app =
          let {endpoint; token} : Store.registration = registration in
          match Hashtbl.find_opt apps (space, endpoint, token) with
          | Some app ->
              app
          | None ->
              let app =
                { space
                ; registration
                ; host= Remote.host_of_endpoint endpoint
                ; expires_at
                ; waiting= []
                ; state= Idle
                ; failures= 0
                ; is_slow= false }
              in
              Hashtbl.replace apps (key app) app ;
              app
        in
        app.expires_at <- expires_at ;
        app.waiting <- app.waiting @ updates ;
        if
          app.state = Paused
          || List.compare_length_with app.waiting max_waiting > 0
        then app.waiting <- last_one app.waiting ;
        if app.state = Idle then go_on app )
      registrations )

(* for when a space was deleted *)
let forget_space space =
  let deleted =
    Hashtbl.fold
      (fun _ app deleted ->
        if app.space = space then app :: deleted else deleted )
      apps []
  in
  List.iter
    (fun app ->
      ready := List.filter (( != ) app) !ready ;
      (* if one is being sent, it isn't tried again *)
      app.expires_at <- 0 ;
      forget_app app )
    deleted
