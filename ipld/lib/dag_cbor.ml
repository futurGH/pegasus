module String_map = Map.Make (String)

(* sort map keys by length first, then lexicographically *)
let dag_cbor_key_compare a b =
  let la = String.length a in
  let lb = String.length b in
  if la = lb then String.compare a b else compare la lb

let ordered_map_keys (m : 'a String_map.t) : string list =
  let keys = String_map.bindings m |> List.map fst in
  List.sort dag_cbor_key_compare keys

(* returns bindings sorted in dag-cbor canonical order *)
let ordered_map_bindings (m : 'a String_map.t) : (string * 'a) list =
  String_map.bindings m
  |> List.sort (fun (a, _) (b, _) -> dag_cbor_key_compare a b)

let type_info_length len =
  if len < 24 then 1
  else if len < 0x100 then 2
  else if len < 0x10000 then 3
  else if len < 0x100000000 then 5
  else 9

type value =
  [ `Null
  | `Boolean of bool
  | `Integer of int64
  | `Float of float
  | `Bytes of bytes
  | `String of string
  | `Array of value Array.t
  | `Map of value String_map.t
  | `Link of Cid.t ]

(* decodes the base64 inside of {"$bytes": ...}. padding is optional, and one "=" is
   enough where there should be two, like in the reference implementation. Base64
   itself would drop a character that's left over *)
let decode_base64 s : (bytes, string) result =
  let padding =
    if String.ends_with ~suffix:"==" s then 2
    else if String.ends_with ~suffix:"=" s then 1
    else 0
  in
  let unpadded = String.sub s 0 (String.length s - padding) in
  match (String.length unpadded mod 4, padding) with
  | (0 | 2 | 3), 0 | (2 | 3), 1 | 2, 2 -> (
    match Base64.decode ~pad:false unpadded with
    | Ok decoded when not (String.contains unpadded '=') ->
        Ok (Bytes.of_string decoded)
    | _ ->
        Error "invalid base64" )
  | _ ->
      Error "invalid base64"

let max_integer = 9007199254740991L

let max_float = Int64.to_float max_integer

(* raises invalid_arg if a value can't be represented *)
let rec of_yojson (json : Yojson.Safe.t) : value =
  let integer i =
    if Int64.abs i > max_integer || i = Int64.min_int then
      invalid_arg "integer out of range"
    else `Integer i
  in
  match json with
  | `Assoc [("$bytes", `String s)] -> (
    match decode_base64 s with
    | Ok bytes ->
        `Bytes bytes
    | Error e ->
        invalid_arg (e ^ " in $bytes") )
  | `Assoc [("$link", `String s)] -> (
    match Cid.of_string s with
    | Ok cid ->
        `Link cid
    | Error _ ->
        invalid_arg "invalid cid in $link" )
  | `Assoc assoc_list ->
      `Map
        (String_map.of_list
           (List.map (fun (k, v) -> (k, of_yojson v)) assoc_list) )
  | `List lst ->
      `Array (Array.of_list (List.map of_yojson lst))
  | `Bool b ->
      `Boolean b
  | `Int i ->
      integer (Int64.of_int i)
  | `Intlit s -> (
    match Int64.of_string_opt s with
    | Some i ->
        integer i
    | None ->
        invalid_arg "integer out of range" )
  | `Float f when Float.is_integer f && Float.abs f <= max_float ->
      (* json only has one kind of number, 1.0 is an integer *)
      `Integer (Int64.of_float f)
  | `Float f when Float.is_finite f ->
      `Float f
  | `Float _ ->
      (* yojson reads NaN and Infinity, and 1e400 becomes the latter *)
      invalid_arg "number out of range"
  | `String s ->
      `String s
  | `Null ->
      `Null

let rec to_yojson (value : value) : Yojson.Safe.t =
  match value with
  | `Map map ->
      `Assoc
        (String_map.to_list map |> List.map (fun (k, v) -> (k, to_yojson v)))
  | `Array arr ->
      `List (Array.to_list arr |> List.map to_yojson)
  | `Bytes bytes ->
      `Assoc
        [ ( "$bytes"
          , `String (Base64.encode_exn ~pad:false (Bytes.to_string bytes)) ) ]
  | `Link cid ->
      `Assoc [("$link", `String (Cid.to_string cid))]
  | `Boolean b ->
      `Bool b
  | `Integer i ->
      `Int (Int64.to_int i)
  | `Float f when not (Float.is_finite f) ->
      (* cbor can have these, but json can't, so they couldn't be printed *)
      `Null
  | `Float f ->
      `Float f
  | `String s ->
      `String s
  | `Null ->
      `Null

module Encoder = struct
  type t = {mutable buf: Buffer.t; mutable pos: int}

  let create () = {buf= Buffer.create 1024; pos= 0}

  let write_float_64 t f =
    let i64 = Int64.bits_of_float f in
    let bytes = Bytes.create 8 in
    Bytes.set_int64_be bytes 0 i64 ;
    Buffer.add_bytes t.buf bytes ;
    t.pos <- t.pos + 8

  let write_uint_8 t i =
    if i < 0 || i > 255 then
      invalid_arg "write_uint_8: value out of range ([0, 255])" ;
    Buffer.add_uint8 t.buf i ;
    t.pos <- t.pos + 1

  let write_uint_16 t i =
    if i < 0 || i > 65535 then
      invalid_arg "write_uint_16: value out of range ([0, 65535])" ;
    Buffer.add_uint16_be t.buf i ;
    t.pos <- t.pos + 2

  let write_uint_32 t (i : int32) =
    Buffer.add_int32_be t.buf i ;
    t.pos <- t.pos + 4

  let write_uint_53 t (i : int64) =
    if i < 0L || i > 9007199254740991L then
      invalid_arg "write_uint_53: value out of range ([0, 9007199254740991])" ;
    Buffer.add_int64_be t.buf i ;
    t.pos <- t.pos + 8

  let write_type_and_argument t major (arg : int64) =
    let type_code =
      match major with
      | 0 ->
          0x00 (* unsigned integer *)
      | 1 ->
          0x20 (* negative integer *)
      | 2 ->
          0x40 (* byte string *)
      | 3 ->
          0x60 (* text string *)
      | 4 ->
          0x80 (* array *)
      | 5 ->
          0xa0 (* map *)
      | 6 ->
          0xc0 (* tag *)
      | _ ->
          invalid_arg "write_type_and_argument: invalid major type"
    in
    if arg < 24L then write_uint_8 t (type_code lor Int64.to_int arg)
    else if arg < 0x100L then (
      write_uint_8 t (type_code lor 24) ;
      write_uint_8 t (Int64.to_int arg) )
    else if arg < 0x10000L then (
      write_uint_8 t (type_code lor 25) ;
      write_uint_16 t (Int64.to_int arg) )
    else if arg < 0x100000000L then (
      write_uint_8 t (type_code lor 26) ;
      write_uint_32 t (Int64.to_int32 arg) )
    else (
      write_uint_8 t (type_code lor 27) ;
      write_uint_53 t arg )

  let write_integer t (i : int64) =
    if i < -9007199254740991L || i > 9007199254740991L then
      invalid_arg
        "write_integer: value out of range ([-9007199254740991, \
         9007199254740991])"
    else if i >= 0L then write_type_and_argument t 0 i
    else write_type_and_argument t 1 (Int64.sub (Int64.neg i) 1L)

  let write_float t (f : float) = write_uint_8 t 0xfb ; write_float_64 t f

  let write_string t (s : string) =
    let len = String.length s in
    write_type_and_argument t 3 (Int64.of_int len) ;
    Buffer.add_string t.buf s ;
    t.pos <- t.pos + len

  let write_bytes t (b : bytes) =
    let len = Bytes.length b in
    write_type_and_argument t 2 (Int64.of_int len) ;
    Buffer.add_bytes t.buf b ;
    t.pos <- t.pos + len

  let write_cid t (cid : Cid.t) =
    let cid_bytes = Cid.to_bytes cid in
    let bytes_len = Bytes.length cid_bytes in
    write_type_and_argument t 6 42L ;
    write_type_and_argument t 2 (Int64.of_int bytes_len) ;
    Buffer.add_bytes t.buf cid_bytes ;
    t.pos <- t.pos + bytes_len

  let rec write_value t (v : value) =
    match v with
    | `Null ->
        write_uint_8 t 0xf6 (* null *)
    | `Boolean b ->
        write_uint_8 t (if b then 0xf5 else 0xf4) (* true/false *)
    | `Integer i ->
        write_integer t i
    | `Float f ->
        write_float t f
    | `Bytes b ->
        write_bytes t b
    | `String s ->
        write_string t s
    | `Array lst ->
        let len = Array.length lst in
        write_type_and_argument t 4 (Int64.of_int len) ;
        Array.iter (write_value t) lst
    | `Map m ->
        let len = String_map.cardinal m in
        write_type_and_argument t 5 (Int64.of_int len) ;
        ordered_map_bindings m
        |> List.iter (fun (k, v) -> write_string t k ; write_value t v)
    | `Link cid ->
        write_cid t cid

  let encode (v : value) : bytes =
    let encoder = create () in
    write_value encoder v ;
    if encoder.pos < Buffer.length encoder.buf then
      Buffer.truncate encoder.buf encoder.pos ;
    Buffer.to_bytes encoder.buf

  let encode_yojson (v : Yojson.Safe.t) : bytes = of_yojson v |> encode
end

module Decoder = struct
  type t = {mutable buf: bytes; mutable pos: int}

  let read_float_64 t =
    if t.pos + 8 > Bytes.length t.buf then
      invalid_arg "read_float_64: not enough bytes in buffer" ;
    let bytes = Bytes.sub t.buf t.pos 8 in
    let f = Int64.float_of_bits (Bytes.get_int64_be bytes 0) in
    t.pos <- t.pos + 8 ;
    f

  let read_uint_8 t =
    if t.pos + 1 > Bytes.length t.buf then
      invalid_arg "read_uint_8: not enough bytes in buffer" ;
    let i = Bytes.get_uint8 t.buf t.pos in
    t.pos <- t.pos + 1 ;
    i

  let read_uint_16 t =
    if t.pos + 2 > Bytes.length t.buf then
      invalid_arg "read_uint_16: not enough bytes in buffer" ;
    let i = Bytes.get_uint16_be t.buf t.pos in
    t.pos <- t.pos + 2 ;
    i

  let read_uint_32 t =
    if t.pos + 4 > Bytes.length t.buf then
      invalid_arg "read_uint_32: not enough bytes in buffer" ;
    let i = Bytes.get_int32_be t.buf t.pos in
    t.pos <- t.pos + 4 ;
    (* Bytes.get_int32_be returns a signed value, but CBOR additional
       information 26 is an unsigned 32-bit integer
       so we mask the sign-extension so that values in [2^31, 2^32 - 1]
       aren't decoded as negative *)
    Int64.logand (Int64.of_int32 i) 0xffff_ffffL

  let read_uint_53 t =
    if t.pos + 8 > Bytes.length t.buf then
      invalid_arg "read_uint_53: not enough bytes in buffer" ;
    let i = Bytes.get_int64_be t.buf t.pos in
    t.pos <- t.pos + 8 ;
    if i < 0L || i > 9007199254740991L then
      invalid_arg "read_uint_53: value out of range (0-9007199254740991)" ;
    i

  let read_argument t info =
    if info < 24L then info
    else
      let len : int64 =
        match info with
        | 24L ->
            Int64.of_int (read_uint_8 t)
        | 25L ->
            Int64.of_int (read_uint_16 t)
        | 26L ->
            read_uint_32 t
        | 27L ->
            read_uint_53 t
        | _ ->
            invalid_arg "read_argument: invalid info value"
      in
      if len < 0L then invalid_arg "read_argument: negative length" ;
      len

  let read_string t len =
    if t.pos + len > Bytes.length t.buf then
      invalid_arg "read_string: not enough bytes in buffer" ;
    let str = Bytes.sub_string t.buf t.pos len in
    t.pos <- t.pos + len ;
    str

  let read_bytes t len =
    if t.pos + len > Bytes.length t.buf then
      invalid_arg "read_bytes: not enough bytes in buffer" ;
    let bytes = Bytes.sub t.buf t.pos len in
    t.pos <- t.pos + len ;
    bytes

  let read_cid t len =
    if t.pos + len > Bytes.length t.buf then
      invalid_arg "read_cid: not enough bytes in buffer" ;
    let cid_bytes = Bytes.sub t.buf t.pos len in
    t.pos <- t.pos + len ;
    Cid.of_bytes cid_bytes

  let decode_string_key t =
    let prelude = read_uint_8 t in
    let type_code = prelude lsr 5 in
    if type_code <> 3 then
      invalid_arg
        ( "decode_string_key: expected text string type; got "
        ^ string_of_int type_code ) ;
    let info = Int64.of_int (prelude land 0x1f) in
    let len = read_argument t info in
    if len < 0L then invalid_arg "decode_string_key: negative length" ;
    read_string t (Int64.to_int len)

  (* what comes after the first byte of a tag. only cids have one *)
  let decode_link t : Cid.t =
    let tag = read_uint_8 t in
    if tag = 42 then (
      let prelude = read_uint_8 t in
      let type_code = prelude lsr 5 in
      if type_code <> 2 then
        invalid_arg
          ( "decode_first: expected type 2 for CID; got "
          ^ string_of_int type_code ) ;
      let info = Int64.of_int (prelude land 0x1f) in
      let len = read_argument t info in
      if len < 0L then invalid_arg "decode_first: negative CID length" ;
      match read_cid t (Int64.to_int len) with
      | Ok cid ->
          cid
      | Error msg ->
          invalid_arg ("decode_first: CID decode error: " ^ msg) )
    else invalid_arg ("decode_first: unsupported tag " ^ string_of_int tag)

  let decode_simple t info : [`Boolean of bool | `Null | `Float of float] =
    match info with
    | 20L | 21L ->
        `Boolean (info = 21L) (* true/false *)
    | 22L ->
        `Null
    | 27L ->
        `Float (read_float_64 t)
    | _ ->
        invalid_arg
          ( "decode_first: unsupported info value for major type 7: "
          ^ Int64.to_string info )

  let decode_first buf =
    let t = {buf; pos= 0} in
    let rec decode_first' depth =
      if depth > Json_input.max_existing_depth then
        invalid_arg
          (Printf.sprintf "nested more than %d levels deep"
             Json_input.max_existing_depth ) ;
      if t.pos >= Bytes.length t.buf then
        invalid_arg "decode_first: no more bytes to decode" ;
      let prelude = read_uint_8 t in
      let major_type = prelude lsr 5 in
      let info = Int64.of_int (prelude land 0x1f) in
      match major_type with
      | 0 ->
          (* unsigned integer *)
          let value = read_argument t info in
          if value < 0L then
            invalid_arg "decode_first: negative unsigned integer" ;
          `Integer value
      | 1 ->
          (* negative integer *)
          let value = read_argument t info in
          if value < 0L then
            invalid_arg "decode_first: negative negative integer" ;
          `Integer (Int64.neg (Int64.add value 1L))
      | 2 ->
          (* byte string *)
          let len = read_argument t info in
          if len < 0L then
            invalid_arg "decode_first: negative byte string length" ;
          `Bytes (read_bytes t (Int64.to_int len))
      | 3 ->
          (* text string *)
          let len = read_argument t info in
          if len < 0L then
            invalid_arg "decode_first: negative text string length" ;
          `String (read_string t (Int64.to_int len))
      | 4 ->
          (* array *)
          let len = read_argument t info in
          if len < 0L then invalid_arg "decode_first: negative array length" ;
          let rec decode_array acc n =
            if n <= 0 then Array.of_list (List.rev acc)
            else
              let item = decode_first' (depth + 1) in
              decode_array (item :: acc) (n - 1)
          in
          `Array (decode_array [] (Int64.to_int len))
      | 5 ->
          (* map *)
          let len = read_argument t info in
          if len < 0L then invalid_arg "decode_first: negative map length" ;
          let rec decode_map acc n =
            if n <= 0 then String_map.of_seq (List.to_seq acc)
            else
              let key = decode_string_key t in
              let value = decode_first' (depth + 1) in
              decode_map ((key, value) :: acc) (n - 1)
          in
          `Map (decode_map [] (Int64.to_int len))
      | 6 ->
          `Link (decode_link t)
      | 7 ->
          (decode_simple t info :> value)
      | _ ->
          invalid_arg
            ("decode_first: unsupported major type " ^ string_of_int major_type)
    in
    let result : value = decode_first' 0 in
    let remainder = Bytes.sub t.buf t.pos (Bytes.length t.buf - t.pos) in
    (result, remainder)

  let decode buf =
    let value, remainder = decode_first buf in
    if Bytes.length remainder > 0 then
      invalid_arg
        (Printf.sprintf "decode: extra bytes after valid CBOR data (%d)"
           (Bytes.length remainder) ) ;
    value

  let decode_to_yojson buf =
    let value = decode buf in
    to_yojson value

  (* what [skim] says about a value *)
  type skimmed = Text of string | Link of Cid.t | Integer | Map | Other

  (* fails for the same data as [decode], but doesn't build the value. that can take up
     a hundred times as much memory as the data, if there are many small items in it.
     [on_map] gets the properties of every map, once it has gone through what's in
     them. only the ones in [names] have to be kept, the number of others is counted. if
     a name is there more than once, the first one counts, like in [decode] *)
  let skim ~names
      ~(on_map :
         depth:int -> properties:(string * skimmed) list -> others:int -> unit
         ) buf : skimmed =
    let t = {buf; pos= 0} in
    let rec skim_value depth =
      if depth > Json_input.max_existing_depth then
        invalid_arg
          (Printf.sprintf "nested more than %d levels deep"
             Json_input.max_existing_depth ) ;
      if t.pos >= Bytes.length t.buf then
        invalid_arg "decode_first: no more bytes to decode" ;
      let prelude = read_uint_8 t in
      let info = Int64.of_int (prelude land 0x1f) in
      let read_length () = Int64.to_int (read_argument t info) in
      match prelude lsr 5 with
      | 0 | 1 ->
          ignore (read_length ()) ;
          Integer
      | 2 ->
          ignore (read_bytes t (read_length ())) ;
          Other
      | 3 ->
          Text (read_string t (read_length ()))
      | 4 ->
          for _ = 1 to read_length () do
            ignore (skim_value (depth + 1))
          done ;
          Other
      | 5 ->
          let properties = ref [] and others = ref 0 in
          for _ = 1 to read_length () do
            let name = decode_string_key t in
            let value = skim_value (depth + 1) in
            if not (List.mem name names) then incr others
            else if not (List.mem_assoc name !properties) then
              properties := (name, value) :: !properties
          done ;
          on_map ~depth ~properties:!properties ~others:!others ;
          Map
      | 6 ->
          Link (decode_link t)
      | _ ->
          ignore (decode_simple t info) ;
          Other
    in
    let value = skim_value 0 in
    let left = Bytes.length t.buf - t.pos in
    if left > 0 then
      invalid_arg
        (Printf.sprintf "decode: extra bytes after valid CBOR data (%d)" left) ;
    value
end

let encode = Encoder.encode

let decode = Decoder.decode

let encode_yojson = Encoder.encode_yojson

let decode_to_yojson = Decoder.decode_to_yojson

type skimmed = Decoder.skimmed =
  | Text of string
  | Link of Cid.t
  | Integer
  | Map
  | Other

let skim = Decoder.skim

(* whether atproto's data can have this. it has no floats, and text is always valid *)
let rec is_in_data_model : value -> bool = function
  | `Float _ ->
      false
  | `String s ->
      String.is_valid_utf_8 s
  | `Array items ->
      Array.for_all is_in_data_model items
  | `Map map ->
      String_map.for_all
        (fun key value -> String.is_valid_utf_8 key && is_in_data_model value)
        map
  | `Null | `Boolean _ | `Integer _ | `Bytes _ | `Link _ ->
      true

(* [decode] accepts some data that nothing in atproto should've encoded, such as maps
   whose keys aren't sorted. it would change if it was encoded again, and so would its
   cid. raises invalid_arg for that, too *)
let decode_canonical buf : value =
  let value = decode buf in
  if not (is_in_data_model value) then
    invalid_arg "it contains a value that isn't allowed" ;
  if not (Bytes.equal (encode value) buf) then invalid_arg "it isn't canonical" ;
  value
