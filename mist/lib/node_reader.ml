(* reads a stored mst node one entry after the other, without decoding all of it. a node
   can have any number of entries, up to all records of a repo. decoding a large one takes a
   while, and several times its size in memory *)

module Cbor = Dag_cbor.Decoder

(* where an entry starts, in bytes *)
type offset = int

type entry =
  { (* the first [p] characters of its key are the ones of the entry before it *)
    p: int
  ; (* the rest of its key *)
    k: bytes
  ; v: Cid.t
  ; (* the subtree that comes after it *)
    t: Cid.t option
  ; (* none if it's the last one *)
    next: offset option }

let invalid reason = invalid_arg ("invalid mst node: " ^ reason)

(* the major type of a value, and its length or number. leaves the position after them *)
let read_start (cbor : Cbor.t) : int * int =
  let first = Cbor.read_uint_8 cbor in
  let major_type = first lsr 5 and info = first land 0x1f in
  let argument =
    (* the decoder takes the byte after it for any tag *)
    if major_type = 6 then Cbor.read_uint_8 cbor
    else if info < 24 then info
    else Int64.to_int (Cbor.read_argument cbor (Int64.of_int info))
  in
  (major_type, argument)

let peek (cbor : Cbor.t) : int option =
  if cbor.pos < Bytes.length cbor.buf then
    Some (Bytes.get_uint8 cbor.buf cbor.pos)
  else None

let is_next cbor major_type =
  match peek cbor with Some first -> first lsr 5 = major_type | None -> false

let is_map cbor = is_next cbor 5

let skip_bytes (cbor : Cbor.t) length =
  if length > Bytes.length cbor.buf - cbor.pos then invalid "it's cut off" ;
  cbor.pos <- cbor.pos + length

let rec skip_value ?(depth = 0) (cbor : Cbor.t) : unit =
  if depth > Json_input.max_existing_depth then invalid "it's nested too deep" ;
  let skip_values count =
    for _ = 1 to count do
      skip_value cbor ~depth:(depth + 1)
    done
  in
  match peek cbor with
  (* false, true, null, and a float *)
  | Some (0xf4 | 0xf5 | 0xf6) ->
      skip_bytes cbor 1
  | Some 0xfb ->
      skip_bytes cbor 9
  | _ -> (
    match read_start cbor with
    | (0 | 1), _ ->
        ()
    | (2 | 3), length ->
        skip_bytes cbor length
    | 4, count ->
        skip_values count
    | 5, count ->
        skip_values (2 * count)
    (* the tag of a link *)
    | 6, 42 ->
        skip_values 1
    | _ ->
        invalid "it has an unknown value" )

(* what's not a link is null *)
let read_link (cbor : Cbor.t) : Cid.t option =
  if is_next cbor 6 then (
    if snd (read_start cbor) <> 42 then invalid "it has an unknown value" ;
    match read_start cbor with
    | 2, length ->
        Result.fold (Cbor.read_cid cbor length) ~ok:Option.some ~error:invalid
    | _ ->
        invalid "it has an invalid link" )
  else (skip_value cbor ; None)

(* calls [f] with the names of a map's properties. it has to go past their values *)
let read_map cbor (f : string -> unit) : unit =
  match read_start cbor with
  | 5, count ->
      for _ = 1 to count do
        f (Cbor.decode_string_key cbor)
      done
  | _ ->
      invalid "it's not a map"

(* the subtree that comes before all entries, and the first of them *)
let read_left (node : bytes) : Cid.t option * offset option =
  let cbor : Cbor.t = {buf= node; pos= 0} in
  let left = ref None and first = ref None in
  read_map cbor (function
    | "l" when Option.is_none !left ->
        left := Some (read_link cbor)
    | "e" when Option.is_none !first && is_next cbor 4 ->
        let _, count = read_start cbor in
        first := Some (if count > 0 then Some cbor.pos else None) ;
        for _ = 1 to count do
          if not (is_map cbor) then invalid "an entry isn't a map" ;
          skip_value cbor
        done
    | "e" when Option.is_none !first ->
        first := Some None ;
        skip_value cbor
    | _ ->
        skip_value cbor ) ;
  if cbor.pos <> Bytes.length node then invalid "something follows it" ;
  match !first with
  | Some first ->
      (Option.join !left, first)
  | None ->
      invalid "it has no entries"

let read_entry (node : bytes) (offset : offset) : entry =
  let cbor : Cbor.t = {buf= node; pos= offset} in
  let p = ref None and k = ref None and v = ref None and t = ref None in
  read_map cbor (function
    | "p" when Option.is_none !p -> (
      match read_start cbor with
      | 0, length ->
          p := Some length
      | _ ->
          invalid "an entry has an invalid 'p'" )
    | "k" when Option.is_none !k -> (
      match read_start cbor with
      | 2, length ->
          k := Some (Cbor.read_bytes cbor length)
      | _ ->
          invalid "an entry has an invalid 'k'" )
    | "v" when Option.is_none !v ->
        v := Some (read_link cbor)
    | "t" when Option.is_none !t ->
        t := Some (read_link cbor)
    | _ ->
        skip_value cbor ) ;
  (* after the last one, there's only the name of a property, or nothing at all *)
  let next = if is_map cbor then Some cbor.pos else None in
  match (!p, !k, !v) with
  | Some p, Some k, Some (Some v) ->
      {p; k; v; t= Option.join !t; next}
  | _ ->
      invalid "an entry is incomplete"
