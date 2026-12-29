(* who gets to send something next.

   where notices go, and how long it takes until they're answered, is up to people that
   this server knows nothing about. so only so many are on the way at once, in all, from
   each sender, and to each host. some of the places are only for senders that have
   nothing on the way, and some only for hosts that have answered in time. so whoever is
   slow, or never answers, only makes others wait who aren't known to be better *)

(* how a host answered the last time, from the best to the worst *)
type speed = Quick | Fine | Unknown | Slow

(* in seconds *)

let max_quick = ref 0.5

let max_fine = ref 2.

let speeds : (string, speed) Hashtbl.t = Hashtbl.create 64

(* if there are more, they all have to show it again *)
let max_speeds = ref 5000

let get_speed host =
  Option.value (Hashtbl.find_opt speeds host) ~default:Unknown

let is_proven host = get_speed host < Unknown

let note_speed host ~answered ~seconds =
  let speed =
    if (not answered) || seconds > !max_fine then Slow
    else if seconds > !max_quick then Fine
    else Quick
  in
  if Hashtbl.length speeds >= !max_speeds && not (Hashtbl.mem speeds host) then
    Hashtbl.reset speeds ;
  Hashtbl.replace speeds host speed

let list_proven () =
  Hashtbl.fold
    (fun host _ hosts -> if is_proven host then host :: hosts else hosts)
    speeds []

(* how many can be on the way at once *)
type limits =
  { all: int
  ; busy: int  (** all, for a sender that has something on the way already *)
  ; unproven: int  (** to hosts that aren't proven *)
  ; unproven_busy: int
  ; sender: int
  ; host: int }

type place = {sender: string; host: string; proven: bool}

type t =
  { mutable limits: limits
  ; mutable taken: place list
  ; served: (string, int) Hashtbl.t
        (** when each sender was last given a place, by counting them *)
  ; mutable turns: int }

let create limits = {limits; taken= []; served= Hashtbl.create 16; turns= 0}

let count room is_it =
  List.fold_left (fun n place -> if is_it place then n + 1 else n) 0 room.taken

let count_from room sender = count room (fun place -> place.sender = sender)

let count_unproven room = count room (fun place -> not place.proven)

let has_place room ~sender ~host =
  let {limits; taken; _} = room in
  let from_sender = count_from room sender in
  let is_first = from_sender = 0 in
  List.compare_length_with taken (if is_first then limits.all else limits.busy)
  < 0
  && from_sender < limits.sender
  && count room (fun place -> place.host = host) < limits.host
  && ( is_proven host
     || count_unproven room
        < if is_first then limits.unproven else limits.unproven_busy )

let take room ~sender ~host : place =
  if Hashtbl.length room.served >= 5000 then Hashtbl.reset room.served ;
  let place = {sender; host; proven= is_proven host} in
  room.taken <- place :: room.taken ;
  room.turns <- room.turns + 1 ;
  Hashtbl.replace room.served sender room.turns ;
  place

let leave room place =
  room.taken <- List.filter (fun other -> other != place) room.taken

(* those who have the least on the way are first, and then those who were last given a
   place the longest ago *)
let get_turn room sender =
  ( count_from room sender
  , Option.value (Hashtbl.find_opt room.served sender) ~default:0 )

(* who there's no place for now *)
type full =
  { senders: string list
  ; hosts: string list
  ; unproven: [`Senders of string list | `Everyone]
        (** who can't send to a host that isn't proven *) }

(* with [in_turn], whoever was given a place before has to wait too, but only if it's for
   a host that isn't proven *)
let get_full ~in_turn room : full =
  let {limits; taken; _} = room in
  let list f ~at_least =
    List.map f taken
    |> List.sort_uniq String.compare
    |> List.filter (fun value ->
        count room (fun place -> f place = value) >= at_least )
  in
  let sender place = place.sender in
  let unproven = count_unproven room in
  { senders=
      list sender
        ~at_least:
          ( if List.compare_length_with taken limits.busy < 0 then limits.sender
            else 1 )
  ; hosts= list (fun place -> place.host) ~at_least:limits.host
  ; unproven=
      ( if unproven >= limits.unproven then `Everyone
        else
          let busy =
            if unproven >= limits.unproven_busy then list sender ~at_least:1
            else []
          in
          let served =
            if in_turn then List.of_seq (Hashtbl.to_seq_keys room.served)
            else []
          in
          `Senders (List.sort_uniq String.compare (busy @ served)) ) }
