(* things that are opened when somebody uses them, and closed again once nobody has for
   a while. when a group has too many open, it closes the one that nobody has used for
   the longest time, and until that's done the next one has to wait *)

exception Ended

type state =
  | Closed
  | Changing of unit Lwt.t  (** waits for a place, or is being closed *)
  | Open

(* in seconds. it goes on steadily, also when someone changes the time *)
let now () = Int64.to_float (Mtime_clock.now_ns ()) /. 1e9

type t =
  { group: group
  ; close: unit -> unit Lwt.t
  ; mutable state: state
  ; mutable users: int  (** also those who wait until it's open *)
  ; mutable last_used: float
  ; mutable ended: exn option  (** what others get if it's closed for good *)
  ; unused: unit Lwt_condition.t }

and group =
  { max_open: int
  ; mutable max_idle: float  (** in seconds *)
  ; max_wait: float  (** in seconds *)
  ; mutable places: t list  (** the ones that are open or being closed *)
  ; waiting: (t * unit Lwt.u) Queue.t  (** for a place *)
  ; mutable places_given: int
  ; mutable is_closing_unused: bool
  ; mutable is_watching_queue: bool }

(* if all places are taken by ones that are being used, and none becomes free within
   [max_wait], the next one is opened anyway. otherwise, everyone would have to wait for
   somebody who never finishes, or who waits for another place *)
let create_group ?(max_open = max_int) ?(max_idle = Float.infinity)
    ?(max_wait = 1.) () : group =
  { max_open
  ; max_idle
  ; max_wait
  ; places= []
  ; waiting= Queue.create ()
  ; places_given= 0
  ; is_closing_unused= false
  ; is_watching_queue= false }

(* [close] is only called while nobody uses it. whoever uses it opens it, if it isn't
   open by then *)
let create group ~close : t =
  { group
  ; close
  ; state= Closed
  ; users= 0
  ; last_used= 0.
  ; ended= None
  ; unused= Lwt_condition.create () }

let is_open t = match t.state with Open -> true | Closed | Changing _ -> false

(* closing can have to wait for the disk, and there's only a limited number of threads
   for that *)
let max_closing = 4

let give_place group =
  let t, opened = Queue.pop group.waiting in
  group.places <- t :: group.places ;
  group.places_given <- group.places_given + 1 ;
  t.state <- Open ;
  Lwt.wakeup_later opened ()

let find_unused group : t option =
  List.fold_left
    (fun found t ->
      match found with
      | _ when t.state <> Open || t.users > 0 ->
          found
      | Some {last_used; _} when last_used <= t.last_used ->
          found
      | _ ->
          Some t )
    None group.places

let rec close_now t : unit Lwt.t =
  let {group; _} = t in
  let closed, set_closed = Lwt.wait () in
  t.state <- Changing closed ;
  let%lwt () =
    try%lwt Lwt.no_cancel (t.close ())
    with exn ->
      Logs.err (fun log -> log "failed to close: %s" (Printexc.to_string exn)) ;
      Lwt.return_unit
  in
  group.places <- List.filter (( != ) t) group.places ;
  t.state <- Closed ;
  Lwt.wakeup_later set_closed () ;
  use_places group ;
  Lwt.return_unit

(* lets the first ones in the queue go on if there are places for them, and makes room
   for the rest *)
and use_places group : unit =
  if not (Queue.is_empty group.waiting) then
    if List.compare_length_with group.places group.max_open < 0 then (
      give_place group ; use_places group )
    else
      let closing = List.filter (fun t -> t.state <> Open) group.places in
      if List.length closing < Int.min max_closing (Queue.length group.waiting)
      then
        match find_unused group with
        | Some t ->
            Lwt.async (fun () -> close_now t) ;
            use_places group
        | None ->
            ()

let rec close_unused group : unit Lwt.t =
  match find_unused group with
  | Some t when t.last_used +. group.max_idle <= now () ->
      let%lwt () = close_now t in
      close_unused group
  | _ when List.is_empty group.places ->
      group.is_closing_unused <- false ;
      Lwt.return_unit
  | _ ->
      let%lwt () = Lwt_unix.sleep (group.max_idle /. 4.) in
      close_unused group

let rec watch_queue group : unit Lwt.t =
  if Queue.is_empty group.waiting then (
    group.is_watching_queue <- false ;
    Lwt.return_unit )
  else
    let {places_given; _} = group in
    let%lwt () = Lwt_unix.sleep group.max_wait in
    if places_given = group.places_given && not (Queue.is_empty group.waiting)
    then give_place group ;
    watch_queue group

let rec wait_until_open t : unit Lwt.t =
  let {group; _} = t in
  match (t.ended, t.state) with
  | Some exn, _ ->
      Lwt.fail exn
  | None, Open ->
      Lwt.return_unit
  | None, Changing changed ->
      let%lwt () = changed in
      wait_until_open t
  | None, Closed ->
      let opened, set_opened = Lwt.wait () in
      t.state <- Changing opened ;
      Queue.push (t, set_opened) group.waiting ;
      use_places group ;
      if (not (Queue.is_empty group.waiting)) && not group.is_watching_queue
      then (
        group.is_watching_queue <- true ;
        Lwt.async (fun () -> watch_queue group) ) ;
      if group.max_idle < Float.infinity && not group.is_closing_unused then (
        group.is_closing_unused <- true ;
        Lwt.async (fun () -> close_unused group) ) ;
      let%lwt () = opened in
      wait_until_open t

(* it stays open until [f] is done *)
let use t (f : unit -> 'a Lwt.t) : 'a Lwt.t =
  t.users <- t.users + 1 ;
  Lwt.finalize
    (fun () ->
      let%lwt () = wait_until_open t in
      f () )
    (fun () ->
      t.users <- t.users - 1 ;
      t.last_used <- now () ;
      if t.users = 0 then (
        Lwt_condition.broadcast t.unused () ;
        use_places t.group ) ;
      Lwt.return_unit )

(* closes it for good, once everyone who's using it is done. whoever wants to use it
   after this gets the exception [because] *)
let end_ ?(because = Ended) t : unit Lwt.t =
  let rec close () =
    if t.users > 0 then
      let%lwt () = Lwt_condition.wait t.unused in
      close ()
    else
      match t.state with
      | Open ->
          close_now t
      | Changing changed ->
          let%lwt () = changed in
          close ()
      | Closed ->
          Lwt.return_unit
  in
  if Option.is_none t.ended then t.ended <- Some because ;
  close ()
