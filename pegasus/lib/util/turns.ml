(* for work that keeps the processor or the database busy for a while. everyone who's
   doing that slows down everything else, so only a few can at once, and each owner only
   once *)
type t =
  { max: int
  ; mutable running: string list  (** their owners *)
  ; mutable waiting: (string * unit Lwt.u) list  (** the first one is next *) }

type turn = {turns: t; owner: string; mutable is_running: bool}

let create ~max = {max; running= []; waiting= []}

let can_start t owner =
  List.compare_length_with t.running t.max < 0 && not (List.mem owner t.running)

(* starts everyone who doesn't have to wait anymore *)
let start_next t =
  let is_waiting (owner, start) =
    if can_start t owner then (
      t.running <- owner :: t.running ;
      Lwt.wakeup_later start () ;
      false )
    else true
  in
  t.waiting <- List.filter is_waiting t.waiting

let start turn =
  let started, start = Lwt.wait () in
  turn.turns.waiting <- turn.turns.waiting @ [(turn.owner, start)] ;
  start_next turn.turns ;
  let%lwt () = started in
  turn.is_running <- true ;
  Lwt.return_unit

let stop turn =
  if turn.is_running then (
    turn.is_running <- false ;
    turn.turns.running <-
      List.filter (fun owner -> owner <> turn.owner) turn.turns.running ;
    (* everyone else goes first now, however much more this owner has to do *)
    let own, others =
      List.partition (fun (owner, _) -> owner = turn.owner) turn.turns.waiting
    in
    turn.turns.waiting <- others @ own ;
    start_next turn.turns )

let count_waiting turns ~owner =
  List.length (List.filter (fun (other, _) -> other = owner) turns.waiting)

let with_turn turns ~owner (f : turn -> 'a Lwt.t) : 'a Lwt.t =
  let turn = {turns; owner; is_running= false} in
  let%lwt () = start turn in
  Lwt.finalize (fun () -> f turn) (fun () -> stop turn ; Lwt.return_unit)

(* others can go on while [f] waits for something *)
let while_waiting turn (f : unit -> 'a Lwt.t) : 'a Lwt.t =
  stop turn ;
  let%lwt result = f () in
  let%lwt () = start turn in
  Lwt.return result

(* the same for each item of something that comes from someone else *)
let rec while_reading turn (stream : 'a Lwt_seq.t) : 'a Lwt_seq.t =
 fun () ->
  match%lwt while_waiting turn stream with
  | Lwt_seq.Nil ->
      Lwt.return Lwt_seq.Nil
  | Cons (item, rest) ->
      Lwt.return (Lwt_seq.Cons (item, while_reading turn rest))

(* imports of archives and repos, whatever they're for *)
let imports = create ~max:2
