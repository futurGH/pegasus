type t = string

let charset = "234567abcdefghijklmnopqrstuvwxyz"

let tid_regexp =
  Re.Pcre.regexp "[234567abcdefghij][234567abcdefghijklmnopqrstuvwxyz]{12}"

let is_valid (s : string) : bool =
  match String.length s with
  | 13 when Re.execp tid_regexp s ->
      true
  | _ ->
      false

let ensure_valid (tid : t) : unit =
  if String.length tid <> 13 then
    raise
      (Invalid_argument
         (Format.sprintf "invalid tid length %d: %s" (String.length tid) tid) )
  else if not (Re.execp tid_regexp tid) then
    raise (Invalid_argument (Format.sprintf "invalid tid format: %s" tid))

let s32_encode (n : int64) : t =
  let rec s32_encode ~tid n =
    match n with
    | 0L ->
        tid
    | n ->
        s32_encode
          ~tid:(String.make 1 charset.[Int64.to_int (Int64.rem n 32L)] ^ tid)
          (Int64.unsigned_div n 32L)
  in
  s32_encode ~tid:"" n

let s32_decode (s : t) : int64 =
  let rec s32_decode ~(n : int64) (s : string) =
    match s with
    | s when String.length s > 0 ->
        let c = s.[0] in
        let cs = String.sub s 1 (String.length s - 1) in
        s32_decode
          ~n:
            (Int64.add (Int64.mul n 32L)
               (Int64.of_int (String.index charset c)) )
          cs
    | _ ->
        n
  in
  s32_decode ~n:0L s

let of_timestamp_us ?(clockid = Random.int_in_range ~min:0 ~max:1023)
    (timestamp : int64) : t =
  if timestamp < 0L || timestamp >= Int64.shift_left 1L 53 then
    raise (Invalid_argument "timestamp must be within range [0, 2^53)") ;
  if clockid < 0 || clockid > 1023 then
    raise (Invalid_argument "clockid must be within range [0, 1023]") ;
  let rec pad str len =
    if String.length str >= len then str else pad ("2" ^ str) len
  in
  pad (s32_encode timestamp) 11 ^ pad (s32_encode @@ Int64.of_int clockid) 2

let of_timestamp_ms ?(clockid = Random.int_in_range ~min:0 ~max:1023)
    (timestamp : int64) : t =
  of_timestamp_us
    (Int64.add (Int64.mul timestamp 1000L) (Random.int64 1000L))
    ~clockid

let to_timestamp_us (tid : t) : int64 * int =
  ensure_valid tid ;
  let timestamp = s32_decode (String.sub tid 0 11) in
  let clockid = Int64.to_int @@ s32_decode (String.sub tid 11 2) in
  (timestamp, clockid)

let to_timestamp_ms (tid : t) : int64 * int =
  ensure_valid tid ;
  let timestamp = s32_decode (String.sub tid 0 11) in
  let clockid = Int64.to_int @@ s32_decode (String.sub tid 11 2) in
  (Int64.div timestamp 1000L, clockid)

(* where [now] gets the time from, in seconds. tests replace it *)
let clock = ref Unix.gettimeofday

(* how far ahead of the clock [now] can be, in microseconds. relays refuse commits
   that are more than 5 minutes ahead *)
let max_ahead = 60_000_000

(* the timestamp of the last tid that [now] made *)
let last_timestamp = Atomic.make 0

(* the current time. always later than the last one, even if several are made in the
   same microsecond or the clock was set back a bit. if the clock was set back further
   than [max_ahead], it was wrong before, so this goes back with it *)
let rec now () : t =
  let time = Float.to_int (!clock () *. 1_000_000.) in
  let last = Atomic.get last_timestamp in
  let timestamp =
    if last - time > max_ahead then time else Int.max time (last + 1)
  in
  if Atomic.compare_and_set last_timestamp last timestamp then
    of_timestamp_us (Int64.of_int timestamp)
  else now ()

(* the current time, unless that isn't after [previous] *)
let next (previous : t option) : t =
  let now = now () in
  match previous with
  | Some previous when previous >= now ->
      let timestamp, clockid = to_timestamp_us previous in
      of_timestamp_us ~clockid (Int64.succ timestamp)
  | _ ->
      now

let of_string (s : string) : t = ensure_valid s ; s

let to_string (s : t) : string = s

let of_yojson = function
  | `String s ->
      Ok (of_string s)
  | _ ->
      Error "expected string tid"

let to_yojson s = `String (to_string s)

let compare = String.compare

let hash = Hashtbl.hash

let equal = ( = )

let pp fmt t = Format.fprintf fmt "%s" t
