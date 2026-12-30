(* for work that keeps the processor or the database busy for a while. everyone who's
   doing that slows down everything else, so only a few can at once, and each owner only
   once, unless it has another limit.

   owners can belong to a group. the groups take turns, however many owners each has, and
   so do the owners in a group *)
type group =
  { name: string
  ; mutable members: (string * unit Lwt.u) list
        (** the owners of what's waiting. the first one is next *) }

type t =
  { max: int
  ; max_of_owner: int
  ; max_of_group: int
  ; mutable running: (string * string) list  (** their groups and owners *)
  ; mutable waiting: group list  (** the first one is next *)
  ; is_waiting: unit Lwt_condition.t  (** when someone has to wait *) }

type turn = {turns: t; owner: string; group: string; mutable is_running: bool}

let create_with_limits ~max ~max_of_owner ~max_of_group =
  { max
  ; max_of_owner
  ; max_of_group
  ; running= []
  ; waiting= []
  ; is_waiting= Lwt_condition.create () }

let create ~max = create_with_limits ~max ~max_of_owner:1 ~max_of_group:max

(* [group] is the owner's own if there's none *)
let create_turn ?group turns ~owner =
  {turns; owner; group= Option.value group ~default:owner; is_running= false}

exception Waited_too_long

let stop_waiting t group member =
  group.members <- List.filter (( != ) member) group.members ;
  if List.is_empty group.members then
    t.waiting <- List.filter (( != ) group) t.waiting

(* the first one goes behind everyone else once one of its owners had a turn *)
let move_behind t ~group ~owner =
  match List.partition (fun {name; _} -> name = group) t.waiting with
  | [({members; _} as group)], others ->
      let is_own (other, _) = other = owner in
      ( if List.exists is_own members then
          let own, others = List.partition is_own members in
          group.members <- others @ own ) ;
      t.waiting <- others @ [group]
  | _ ->
      ()

(* the first one that could start while [running] are, and its group *)
let find_next t ~running =
  let is_below max is_same =
    List.compare_length_with (List.filter is_same running) max < 0
  in
  let find_member group =
    if is_below t.max_of_group (fun (name, _) -> name = group.name) then
      List.find_opt
        (fun (owner, _) ->
          is_below t.max_of_owner (fun (_, other) -> other = owner) )
        group.members
      |> Option.map (fun member -> (group, member))
    else None
  in
  if is_below t.max (Fun.const true) then List.find_map find_member t.waiting
  else None

(* starts everyone who doesn't have to wait anymore *)
let rec start_next t =
  let next = find_next t ~running:t.running in
  match next with
  | None ->
      ()
  | Some (group, ((owner, start) as member)) ->
      stop_waiting t group member ;
      move_behind t ~group:group.name ~owner ;
      t.running <- (group.name, owner) :: t.running ;
      Lwt.wakeup_later start () ;
      start_next t

(* raises Waited_too_long if it still has to wait after [max_wait] seconds *)
let start ?max_wait turn =
  let {turns; owner; group; _} = turn in
  let started, start = Lwt.wait () in
  let member = (owner, start) in
  let group =
    match List.find_opt (fun {name; _} -> name = group) turns.waiting with
    | Some group ->
        group.members <- group.members @ [member] ;
        group
    | None ->
        let group = {name= group; members= [member]} in
        turns.waiting <- turns.waiting @ [group] ;
        group
  in
  start_next turns ;
  if Lwt.is_sleeping started then Lwt_condition.broadcast turns.is_waiting () ;
  let%lwt () =
    match max_wait with
    | None ->
        started
    | Some seconds ->
        Lwt.no_cancel (Lwt.pick [started; Lwt_unix.sleep seconds])
  in
  (* both can happen at the same moment *)
  if Lwt.is_sleeping started then (
    stop_waiting turns group member ;
    Lwt.fail Waited_too_long )
  else (
    turn.is_running <- true ;
    Lwt.return_unit )

(* all that are running, without this one *)
let others {turns; owner; group; is_running} =
  let is_own = ( = ) (group, owner) in
  let rec remove = function
    | [] ->
        []
    | turn :: others when is_own turn ->
        others
    | other :: others ->
        other :: remove others
  in
  if is_running then remove turns.running else turns.running

let stop turn =
  if turn.is_running then (
    let {turns; owner; group; _} = turn in
    turns.running <- others turn ;
    turn.is_running <- false ;
    move_behind turns ~group ~owner ;
    start_next turns )

(* whether someone who's waiting could start if this one stopped *)
let is_wanted turn =
  Option.is_some (find_next turn.turns ~running:(others turn))

let rec until_wanted turn : unit Lwt.t =
  if is_wanted turn then Lwt.return_unit
  else
    let%lwt () = Lwt_condition.wait turn.turns.is_waiting in
    until_wanted turn

let count_waiting_in_group turns ~group =
  match List.find_opt (fun {name; _} -> name = group) turns.waiting with
  | Some {members; _} ->
      List.length members
  | None ->
      0

let count_waiting turns ~owner =
  List.fold_left
    (fun count {members; _} ->
      List.fold_left
        (fun count (other, _) -> if other = owner then count + 1 else count)
        count members )
    0 turns.waiting

let with_turn turns ~owner (f : turn -> 'a Lwt.t) : 'a Lwt.t =
  let turn = create_turn turns ~owner in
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
