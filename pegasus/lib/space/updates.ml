(* telling the apps that are registered for a space about each change of its writers.

   they can tell that they've missed one, since each comes with the rev that the space had
   before it. they also get its latest rev whenever they renew their registration, which
   is every few minutes. so nothing of this is saved, and it's not tried for long *)

module Lexicon = Lexicons.Com.Atproto.Space.NotifySpaceUpdate.Main
module Tid = Mist.Tid

type state =
  | Idle
  | Ready  (** in [ready] *)
  | Sending
  | Paused  (** after a failure *)

type app =
  { space: string
  ; authority: string
  ; registration: Store.registration
  ; host: string
  ; mutable expires_at: int
  ; mutable waiting: (Tid.t * Lexicon.update) list  (** the first one is next *)
  ; mutable state: state
  ; mutable failures: int  (** in a row *) }

(* a space's authority counts as the sender. anyone can register lots of apps for a space
   that everyone can read *)
let room =
  Room.create
    {all= 60; busy= 45; unproven= 30; unproven_busy= 20; sender= 30; host= 10}

(* for each app. if there are more, it only gets the last one, and finds the others in
   the list of writers *)
let max_waiting = 20

(* the ones that have something to wait for *)
let apps : (string * string * string, app) Hashtbl.t = Hashtbl.create 16

(* by authority, and by how fast their hosts were. the ones that aren't ready anymore are
   skipped *)
let ready : (string, (Room.speed * app Queue.t) list) Hashtbl.t =
  Hashtbl.create 16

let key {space; registration= {endpoint; token}; _} = (space, endpoint, token)

let last_one list = List.drop (List.length list - 1) list

(* in milliseconds *)
let pause_after ~failures =
  Int.min (5 * Util.Time.minute)
    (10 * 1000 * Int.shift_left 1 (Int.min 10 (failures - 1)))

(* if something is being sent, it isn't tried again, and nothing comes after it *)
let forget_app app =
  app.expires_at <- 0 ;
  app.waiting <- [] ;
  app.state <- Idle ;
  match Hashtbl.find_opt apps (key app) with
  | Some current when current == app ->
      Hashtbl.remove apps (key app)
  | _ ->
      ()

let add_ready app =
  let queues =
    match Hashtbl.find_opt ready app.authority with
    | Some queues ->
        queues
    | None ->
        let queues =
          List.map
            (fun speed -> (speed, Queue.create ()))
            [Room.Quick; Fine; Unknown; Slow]
        in
        Hashtbl.replace ready app.authority queues ;
        queues
  in
  app.state <- Ready ;
  Queue.add app (List.assoc (Room.get_speed app.host) queues)

(* how many apps in a queue are looked at for one that there's a place for. the others
   are looked at the next time *)
let max_looks = 20

(* the next app of an authority that there's a place for *)
let take_ready authority : app option =
  let rec look queue left =
    match Queue.take_opt queue with
    | None ->
        None
    | Some app when app.state <> Ready ->
        look queue left
    | Some app when Room.has_place room ~sender:authority ~host:app.host ->
        Some app
    | Some app ->
        Queue.add app queue ;
        if left > 1 then look queue (left - 1) else None
  in
  match Hashtbl.find_opt ready authority with
  | None ->
      None
  | Some queues ->
      let found =
        List.find_map
          (fun (_, queue) -> look queue (Int.min max_looks (Queue.length queue)))
          queues
      in
      if List.for_all (fun (_, queue) -> Queue.is_empty queue) queues then
        Hashtbl.remove ready authority ;
      found

let rec start_next () =
  let next =
    if List.compare_length_with room.taken room.limits.all >= 0 then None
    else
      Hashtbl.fold (fun authority _ list -> authority :: list) ready []
      |> List.map (fun authority -> (Room.get_turn room authority, authority))
      |> List.sort compare
      |> List.find_map (fun (_, authority) -> take_ready authority)
  in
  match next with
  | None ->
      ()
  | Some app ->
      app.state <- Sending ;
      let place = Room.take room ~sender:app.authority ~host:app.host in
      Lwt.async (fun () -> send_next app place) ;
      start_next ()

(* it has to be neither ready nor sending. nothing is waiting if it was forgotten *)
and go_on app =
  if app.expires_at <= !Clock.now () || List.is_empty app.waiting then
    forget_app app
  else (add_ready app ; start_next ())

and send_next app place : unit Lwt.t =
  let%lwt () =
    match app.waiting with
    | [] ->
        Lwt.return_unit
    | ((_, update) as first) :: rest -> (
        app.waiting <- rest ;
        let {endpoint; token} : Store.registration = app.registration in
        let%lwt answer =
          try%lwt
            Remote.tell ~endpoint ~nsid:Lexicon.nsid
              (Lexicon.input_to_yojson {space= app.space; token; update})
          with exn -> Lwt.return (Remote.Unavailable (Printexc.to_string exn))
        in
        match answer with
        | Accepted _ ->
            app.failures <- 0 ;
            Lwt.return_unit
        | Rejected {reason; _} ->
            Log.info (fun log ->
                log "%s refused to be told about a space: %s" app.host reason ) ;
            app.failures <- 0 ;
            Lwt.return_unit
        | Unavailable reason ->
            Log.info (fun log ->
                log "couldn't tell %s about a space: %s" app.host reason ) ;
            app.failures <- app.failures + 1 ;
            (* it has missed something now, and only needs to know that *)
            app.waiting <- last_one (first :: app.waiting) ;
            app.state <- Paused ;
            Lwt.async (fun () ->
                let ms = !Clock.jitter (pause_after ~failures:app.failures) in
                let%lwt () = !Clock.sleep (float_of_int ms /. 1000.) in
                go_on app ; Lwt.return_unit ) ;
            Lwt.return_unit )
  in
  Room.leave room place ;
  if app.state <> Paused then go_on app ;
  start_next () ;
  Lwt.return_unit

(* the apps come with the time when their registration expires. the updates are in the
   order that they happened in *)
let send (space : Util.Space_uri.space)
    (registrations : (Store.registration * int) list)
    (updates : (Tid.t * Lexicon.update) list) : unit =
  let uri = Util.Space_uri.space_to_string space in
  if not (List.is_empty updates) then
    List.iter
      (fun ((registration : Store.registration), expires_at) ->
        let app =
          let {endpoint; token} : Store.registration = registration in
          match Hashtbl.find_opt apps (uri, endpoint, token) with
          | Some app ->
              app
          | None ->
              let app =
                { space= uri
                ; authority= space.authority
                ; registration
                ; host= Remote.host_of_endpoint endpoint
                ; expires_at
                ; waiting= []
                ; state= Idle
                ; failures= 0 }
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
        if app.state = Idle then add_ready app )
      registrations ;
  start_next ()

(* for when a space was deleted *)
let forget_space (space : Util.Space_uri.space) =
  let uri = Util.Space_uri.space_to_string space in
  Hashtbl.fold
    (fun _ app list -> if app.space = uri then app :: list else list)
    apps []
  |> List.iter forget_app

(* for apps that shouldn't hear of a space anymore. it has to be called once their
   registrations are gone *)
let forget_registrations (space : Util.Space_uri.space) registrations =
  let uri = Util.Space_uri.space_to_string space in
  List.iter
    (fun ({endpoint; token} : Store.registration) ->
      Option.iter forget_app (Hashtbl.find_opt apps (uri, endpoint, token)) )
    registrations
