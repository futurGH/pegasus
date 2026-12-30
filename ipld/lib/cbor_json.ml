(* writes data that's encoded as cbor as json, a piece at a time and without decoding it
   first, because the decoded values need more memory than the data.

   the json is the same as from [Dag_cbor.decode_to_yojson], except that properties stay
   in the order that they're encoded in, and that one that's there twice is written twice.
   data that can't be decoded fails here too, but only once that part of it is reached *)

module Decoder = Dag_cbor.Decoder

(* what's left to write. the first one is next *)
type task =
  | Value
  | Name  (** of a property, along with its value *)
  | Text of {stop: int; after: string}
      (** what's left of a string, up to [stop] *)
  | Base64 of {stop: int}
  | Items of {left: int; is_first: bool}
  | Properties of {left: int; is_first: bool}

type t =
  {decoder: Decoder.t; length: int; mutable tasks: task list; mutable depth: int}

let create data =
  { decoder= {buf= data; pos= 0}
  ; length= Bytes.length data
  ; tasks= [Value]
  ; depth= 0 }

let is_done t = List.is_empty t.tasks

(* lets go of the data. it has to be given back with [resume] before there's more to
   write *)
let pause t = t.decoder.buf <- Bytes.empty

let is_paused t = Bytes.length t.decoder.buf <> t.length

let resume t data =
  if Bytes.length data <> t.length then invalid_arg "it isn't the same data" ;
  t.decoder.buf <- data

(* how much of a string is written at once *)
let max_text = 8 * 1024

(* a multiple of 3, so that the base64 of each part can be put together *)
let max_bytes = 6 * 1024

let read_length (decoder : Decoder.t) info =
  let length = Int64.to_int (Decoder.read_argument decoder info) in
  if length > Bytes.length decoder.buf - decoder.pos then
    invalid_arg "not enough bytes in buffer" ;
  length

(* the same characters are escaped as in [Yojson] *)
let write_text out (data : bytes) ~start ~stop =
  let rec go start i =
    let add_until i = Buffer.add_subbytes out data start (i - start) in
    if i >= stop then add_until stop
    else
      let escape s =
        add_until i ;
        Buffer.add_string out s ;
        go (i + 1) (i + 1)
      in
      match Bytes.unsafe_get data i with
      | '"' ->
          escape "\\\""
      | '\\' ->
          escape "\\\\"
      | '\b' ->
          escape "\\b"
      | '\012' ->
          escape "\\f"
      | '\n' ->
          escape "\\n"
      | '\r' ->
          escape "\\r"
      | '\t' ->
          escape "\\t"
      | ('\x00' .. '\x1f' | '\x7f') as char ->
          escape (Printf.sprintf "\\u%04x" (Char.code char))
      | _ ->
          go start (i + 1)
  in
  go start start

let write_link (decoder : Decoder.t) out =
  let tag = Decoder.read_uint_8 decoder in
  if tag <> 42 then invalid_arg ("unsupported tag " ^ string_of_int tag) ;
  let prelude = Decoder.read_uint_8 decoder in
  if prelude lsr 5 <> 2 then invalid_arg "expected bytes for a cid" ;
  let length = read_length decoder (Int64.of_int (prelude land 0x1f)) in
  match Decoder.read_cid decoder length with
  | Ok cid ->
      Buffer.add_string out {|{"$link":"|} ;
      Buffer.add_string out (Cid.to_string cid) ;
      Buffer.add_string out {|"}|}
  | Error e ->
      invalid_arg ("invalid cid: " ^ e)

let write_simple decoder out = function
  | 20L ->
      Buffer.add_string out "false"
  | 21L ->
      Buffer.add_string out "true"
  | 22L ->
      Buffer.add_string out "null"
  | 27L ->
      let f = Decoder.read_float_64 decoder in
      (* json doesn't have the others *)
      if Float.is_finite f then Yojson.Safe.write_float out f
      else Buffer.add_string out "null"
  | info ->
      invalid_arg ("unsupported simple value " ^ Int64.to_string info)

(* writes a value, or its start. returns what's left of it *)
let write_value t out : task list =
  let decoder = t.decoder in
  if t.depth > Json_input.max_existing_depth then
    invalid_arg
      (Printf.sprintf "nested more than %d levels deep"
         Json_input.max_existing_depth ) ;
  let prelude = Decoder.read_uint_8 decoder in
  let info = Int64.of_int (prelude land 0x1f) in
  match prelude lsr 5 with
  | 0 ->
      Buffer.add_string out
        (Int64.to_string (Decoder.read_argument decoder info)) ;
      []
  | 1 ->
      Buffer.add_string out
        (Int64.to_string (Int64.lognot (Decoder.read_argument decoder info))) ;
      []
  | 2 ->
      let length = read_length decoder info in
      Buffer.add_string out {|{"$bytes":"|} ;
      [Base64 {stop= decoder.pos + length}]
  | 3 ->
      let length = read_length decoder info in
      Buffer.add_char out '"' ;
      [Text {stop= decoder.pos + length; after= "\""}]
  | 4 ->
      let left = read_length decoder info in
      Buffer.add_char out '[' ;
      t.depth <- t.depth + 1 ;
      [Items {left; is_first= true}]
  | 5 ->
      let left = read_length decoder info in
      Buffer.add_char out '{' ;
      t.depth <- t.depth + 1 ;
      [Properties {left; is_first= true}]
  | 6 ->
      write_link decoder out ; []
  | _ ->
      write_simple decoder out info ;
      []

let write_name (decoder : Decoder.t) out : task list =
  let prelude = Decoder.read_uint_8 decoder in
  if prelude lsr 5 <> 3 then invalid_arg "the name of a property isn't a string" ;
  let length = read_length decoder (Int64.of_int (prelude land 0x1f)) in
  Buffer.add_char out '"' ;
  [Text {stop= decoder.pos + length; after= "\":"}; Value]

let write_task t out task : task list =
  let decoder = t.decoder in
  let close bracket =
    Buffer.add_char out bracket ;
    t.depth <- t.depth - 1 ;
    []
  in
  let separate ~is_first = if not is_first then Buffer.add_char out ',' in
  match task with
  | Value ->
      write_value t out
  | Name ->
      write_name decoder out
  | Text {stop; after} ->
      let next = min stop (decoder.pos + max_text) in
      write_text out decoder.buf ~start:decoder.pos ~stop:next ;
      decoder.pos <- next ;
      if next < stop then [task]
      else (
        Buffer.add_string out after ;
        [] )
  | Base64 {stop} ->
      let length = min (stop - decoder.pos) max_bytes in
      Bytes.sub_string decoder.buf decoder.pos length
      |> Base64.encode_exn ~pad:false
      |> Buffer.add_string out ;
      decoder.pos <- decoder.pos + length ;
      if decoder.pos < stop then [task]
      else (
        Buffer.add_string out {|"}|} ;
        [] )
  | Items {left= 0; _} ->
      close ']'
  | Properties {left= 0; _} ->
      close '}'
  | Items {left; is_first} ->
      separate ~is_first ;
      [Value; Items {left= left - 1; is_first= false}]
  | Properties {left; is_first} ->
      separate ~is_first ;
      [Name; Properties {left= left - 1; is_first= false}]

(* adds more of the json to [out], until it's done or [out] has [max_length] bytes, or a
   few more. raises an exception if the data can't be decoded *)
let rec write t out ~max_length =
  match t.tasks with
  | [] ->
      ()
  | task :: rest when Buffer.length out < max_length ->
      if is_paused t then invalid_arg "it's paused" ;
      t.tasks <- write_task t out task @ rest ;
      if is_done t && t.decoder.pos < t.length then
        invalid_arg "extra bytes after valid CBOR data" ;
      write t out ~max_length
  | _ ->
      ()

(* all of it at once, for data that's known to be small *)
let to_string data =
  let t = create data and out = Buffer.create (2 * Bytes.length data) in
  write t out ~max_length:max_int ;
  Buffer.contents out
