(* STAR archives: https://dasl.ing/star.html

   a metadata header, then key/value pairs each preceded by a 0x01 byte, then a
   0x00 byte to end the archive

   [ magic | len | meta ] [ 1 | len | key | len | value ]... [ 0 ]

   what the keys and values mean is up to the profile named by the metadata's
   $type, as is the order of the keys *)

exception Parse_error of string

type meta = Dag_cbor.value Dag_cbor.String_map.t

type pair = {key: string; value: bytes}

type stream = bytes Lwt_seq.t

let magic = Bytes.of_string "\x2a\x6c\x01\x00"

(* STAR has no limits of its own; these are the ones for atproto's profiles *)
let max_meta_length = 65_536

let max_key_length = 4_096

let max_value_length = 1_048_576

let max_varint_length = 9

let fail fmt = Printf.ksprintf (fun msg -> raise (Parse_error msg)) fmt

let frame bytes = [Car.Varint.encode (Bytes.length bytes); bytes]

let write (meta : meta) (pairs : pair Lwt_seq.t) : stream =
  let header = Lwt_seq.of_list (magic :: frame (Dag_cbor.encode (`Map meta))) in
  let body =
    Lwt_seq.flat_map
      (fun {key; value} ->
        Lwt_seq.of_list
          ((Bytes.of_string "\x01" :: frame (Bytes.of_string key)) @ frame value) )
      pairs
  in
  Lwt_seq.append header
    (Lwt_seq.append body (Lwt_seq.return (Bytes.of_string "\x00")))

let read_byte reader =
  match%lwt Byte_reader.read_byte reader with
  | Some b ->
      Lwt.return b
  | None ->
      fail "unexpected end of archive"

let read_exact reader n =
  match%lwt Byte_reader.read_exact reader n with
  | Some bytes ->
      Lwt.return bytes
  | None ->
      fail "unexpected end of archive"

(* 7 bits per byte, least significant first, in the shortest possible form *)
let read_varint reader =
  let rec aux value i =
    if i >= max_varint_length then fail "varint too long" ;
    let%lwt byte = read_byte reader in
    let payload = byte land 0x7f in
    let shift = 7 * i in
    if payload > max_int lsr shift then fail "varint too large" ;
    let value = value lor (payload lsl shift) in
    if byte land 0x80 <> 0 then aux value (i + 1)
    else if byte = 0 && i > 0 then fail "non-canonical varint"
    else Lwt.return value
  in
  aux 0 0

(* the length is checked before anything is allocated for it *)
let read_frame reader max_length =
  let%lwt length = read_varint reader in
  if length > max_length then
    fail "length %d exceeds limit of %d" length max_length ;
  read_exact reader length

let rec is_valid_meta_value : Dag_cbor.value -> bool = function
  | `Float _ ->
      false
  | `String s ->
      String.is_valid_utf_8 s
  | `Array items ->
      Array.for_all is_valid_meta_value items
  | `Map map ->
      Dag_cbor.String_map.for_all
        (fun k v -> String.is_valid_utf_8 k && is_valid_meta_value v)
        map
  | `Null | `Boolean _ | `Integer _ | `Bytes _ | `Link _ ->
      true

let parse_meta bytes : meta =
  match Dag_cbor.decode bytes with
  | exception _ ->
      fail "invalid metadata"
  | `Map meta when is_valid_meta_value (`Map meta) -> (
      ( match Dag_cbor.String_map.find_opt "$type" meta with
      | Some (`String _) ->
          ()
      | _ ->
          fail "metadata must be a map with a $type" ) ;
      (* the decoder accepts some non-canonical forms, such as unsorted map keys,
         so check that the metadata encodes back to the same bytes *)
      match Dag_cbor.encode (`Map meta) with
      | encoded when Bytes.equal encoded bytes ->
          meta
      | _ | (exception Invalid_argument _) ->
          fail "metadata is not canonical" )
  | `Map _ ->
      fail "metadata contains a value that isn't allowed"
  | _ ->
      fail "metadata must be a map with a $type"

let read_pair ~max_key_length ~max_value_length reader =
  match%lwt read_byte reader with
  | 0x01 ->
      let%lwt key = read_frame reader max_key_length in
      let%lwt value = read_frame reader max_value_length in
      Lwt.return_some {key= Bytes.to_string key; value}
  | 0x00 -> (
    match%lwt Byte_reader.read_byte reader with
    | None ->
        Lwt.return_none
    | Some _ ->
        fail "unexpected bytes after end of archive" )
  | control ->
      fail "invalid control byte: %d" control

(* the metadata is read right away and the pairs as they're consumed, which can
   only be done once. raises Parse_error, both here and while reading the pairs,
   so nothing in an archive can be trusted until its pairs have run out *)
let read ?(max_meta_length = max_meta_length) ?(max_key_length = max_key_length)
    ?(max_value_length = max_value_length) (stream : stream) :
    (meta * pair Lwt_seq.t) Lwt.t =
  let reader = Byte_reader.of_stream stream in
  let%lwt found = read_exact reader (Bytes.length magic) in
  if not (Bytes.equal found magic) then fail "invalid magic bytes" ;
  let%lwt meta_bytes = read_frame reader max_meta_length in
  let meta = parse_meta meta_bytes in
  let pairs =
    Lwt_seq.unfold_lwt
      (fun () ->
        let%lwt pair = read_pair ~max_key_length ~max_value_length reader in
        Lwt.return (Option.map (fun pair -> (pair, ())) pair) )
      ()
  in
  Lwt.return (meta, pairs)
