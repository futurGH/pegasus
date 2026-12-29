(* checks for the records that clients write to spaces. these have to be readable for
   every app that syncs a space, since one that isn't would hold up the whole repo,
   so everything that the data model doesn't allow is refused *)

module Lex = Mist.Lex
module String_map = Dag_cbor.String_map

(* https://atproto.com/guides/data-validation#recommended-data-limits *)

(* the record itself is at level 0 *)
let max_depth = 256

let max_container_length = 131072

let max_key_length = 8192

exception Invalid of string

let fail fmt = Printf.ksprintf (fun msg -> raise (Invalid msg)) fmt

let check_string s =
  if not (String.is_valid_utf_8 s) then fail "text has to be valid utf-8"

let check_container ~depth length =
  if depth > max_depth then
    fail "records can't have more than %d levels" max_depth ;
  if length > max_container_length then
    fail "arrays and objects can't have more than %d items" max_container_length

let check_cid (cid : Cid.t) =
  if Bytes.length cid.digest.contents <> 32 then fail "invalid cid in $link"

let check_blob ({original; ref; mime_type; size} : Mist.Blob_ref.t) =
  ( match original with
  | Untyped _ ->
      fail "blobs have to be in the current format, with a $type"
  | Typed _ ->
      () ) ;
  check_cid ref ;
  check_string mime_type ;
  if not (String.contains mime_type '/') then fail "invalid mimeType in blob" ;
  if size < 0L then fail "invalid size in blob"

(* the value of a [$bytes] or [$link] that's valid isn't a map anymore *)
let rec check_map ~depth map =
  check_container ~depth (String_map.cardinal map) ;
  List.iter
    (fun name ->
      if String_map.mem name map then
        fail
          "an object with %s can't have anything else, or another kind of value"
          name )
    ["$bytes"; "$link"] ;
  ( match String_map.find_opt "$type" map with
  | None ->
      ()
  | Some (`String name) when name <> "" ->
      ()
  | Some _ ->
      fail "$type has to be a string that isn't empty" ) ;
  String_map.iter
    (fun key value ->
      check_string key ;
      if String.length key > max_key_length then
        fail "keys can't be longer than %d bytes" max_key_length ;
      (* can't be a key in javascript, where some apps refuse the whole record *)
      if key = "__proto__" then fail "__proto__ can't be a key" ;
      check_value ~depth value )
    map

and check_value ~depth (value : Lex.value) =
  match value with
  | `Null | `Boolean _ | `Integer _ | `Bytes _ ->
      ()
  | `Float _ ->
      fail "numbers have to be integers"
  | `String s ->
      check_string s
  | `Link cid ->
      check_cid cid
  | `BlobRef blob ->
      check_blob blob
  | `LexMap map ->
      check_map ~depth:(depth + 1) map
  | `LexArray items ->
      let depth = depth + 1 in
      check_container ~depth (Array.length items) ;
      Array.iter (check_value ~depth) items
  | `Map _ | `Array _ ->
      (* these only come from decoding, which turns them into the ones above *)
      fail "invalid value"

(* the record to store in [collection] *)
let parse ~collection (json : Yojson.Safe.t) : (Lex.repo_record, string) result
    =
  match Lex.repo_record_of_yojson json with
  | Error e ->
      Error e
  | Ok record -> (
    match
      check_map ~depth:0 record ;
      String_map.find_opt "$type" record
    with
    | None ->
        Ok (String_map.add "$type" (`String collection) record)
    | Some (`String name) when name = collection ->
        Ok record
    | Some _ ->
        Error ("its $type isn't " ^ collection)
    | exception Invalid msg ->
        Error msg )
