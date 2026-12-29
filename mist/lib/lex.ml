module String_map = Dag_cbor.String_map

type value =
  [ Dag_cbor.value
  | `BlobRef of Blob_ref.t
  | `LexArray of value Array.t
  | `LexMap of value String_map.t ]

let rec to_ipld (v : value) : Dag_cbor.value =
  match v with
  | `BlobRef r -> (
    match r.original with
    | Typed {ref; mime_type; size; _} ->
        `Map
          (String_map.of_list
             [ ("$type", `String "blob")
             ; ("ref", `Link ref)
             ; ("mimeType", `String mime_type)
             ; ("size", `Integer size) ] )
    | Untyped {cid; mime_type} ->
        `Map
          (String_map.of_list
             [("cid", `String cid); ("mimeType", `String mime_type)] ) )
  | `LexArray a ->
      `Array (Array.map to_ipld a)
  | `LexMap m ->
      `Map (String_map.map to_ipld m)
  | `Boolean b ->
      `Boolean b
  | `Integer i ->
      `Integer i
  | `Float f ->
      `Float f
  | `Bytes b ->
      `Bytes b
  | `String s ->
      `String s
  | `Array a ->
      `Array a
  | `Map m ->
      `Map m
  | `Link l ->
      `Link l
  | `Null ->
      `Null

let rec of_ipld (v : Dag_cbor.value) : value =
  match v with
  | `Map m -> (
    match Blob_ref.of_ipld v with
    | blob ->
        `BlobRef blob
    | exception Invalid_argument _ ->
        `LexMap (String_map.map of_ipld m) )
  | `Array a ->
      `LexArray (Array.map of_ipld a)
  | `Boolean b ->
      `Boolean b
  | `Integer i ->
      `Integer i
  | `Float f ->
      `Float f
  | `Bytes b ->
      `Bytes b
  | `String s ->
      `String s
  | `Link l ->
      `Link l
  | `Null ->
      `Null

let to_cbor_block obj =
  let ipld = to_ipld obj in
  let encoded = Dag_cbor.encode ipld in
  let cid = Cid.create Dcbor encoded in
  (cid, encoded)

(* raises invalid_arg if something claims to be a blob but isn't. of_ipld doesn't
   mind, so that records which already have one can be read *)
let rec check_blobs (v : value) =
  match v with
  | `LexMap m ->
      ( match String_map.find_opt "$type" m with
      | Some (`String "blob") ->
          invalid_arg "invalid blob"
      | _ ->
          () ) ;
      String_map.iter (fun _ v -> check_blobs v) m
  | `LexArray a ->
      Array.iter check_blobs a
  | _ ->
      ()

let of_yojson (v : Yojson.Safe.t) : value =
  let value = of_ipld (Dag_cbor.of_yojson v) in
  check_blobs value ; value

let to_yojson (v : value) : Yojson.Safe.t = Dag_cbor.to_yojson (to_ipld v)

type repo_record =
  (value String_map.t
  [@of_yojson
    fun v ->
      try
        match Dag_cbor.of_yojson v with
        | `Map m ->
            (* a record can't be a blob itself, even if it looks like one *)
            let record = String_map.map of_ipld m in
            check_blobs (`LexMap record) ;
            Ok record
        | _ ->
            Error "decoded non-map value"
      with Invalid_argument msg -> Error msg]
  [@to_yojson fun v -> to_yojson (`LexMap v)] )
[@@deriving yojson]

let repo_record_to_string (record : repo_record) =
  record |> repo_record_to_yojson |> Yojson.Safe.to_string

let repo_record_to_cbor_block (record : repo_record) =
  to_cbor_block (`LexMap record)

let of_cbor encoded : repo_record =
  let decoded = Dag_cbor.decode encoded in
  match decoded with
  | `Map m ->
      String_map.map of_ipld m
  | _ ->
      raise (Failure "Decoded non-record value")

(* the blobs that a record uses, without decoding it. that can take a hundred times as
   much memory as the record. [of_cbor] fails for the same records.

   like in [of_ipld], something is a blob if it has exactly the properties of one. others
   that say they're a blob, and link to one, count as well *)
let blob_cids_of_cbor encoded : Cid.t list =
  let cids = ref [] in
  let add cid = cids := cid :: !cids in
  let on_map ~depth ~(properties : (string * Dag_cbor.skimmed) list) ~others =
    let get name = List.assoc_opt name properties in
    (* a record can't be a blob itself *)
    if depth > 0 then
      match (get "$type", get "ref", get "cid", get "mimeType") with
      | Some (Text "blob"), Some (Link cid), _, _ ->
          add cid
      | _, _, Some (Text cid), Some (Text mime_type)
        when others = 0 && List.length properties = 2 && mime_type <> "" ->
          Result.iter add (Cid.of_string cid)
      | _ ->
          ()
  in
  match
    Dag_cbor.skim encoded ~on_map ~names:["$type"; "ref"; "cid"; "mimeType"]
  with
  | Map ->
      List.sort_uniq
        (fun (a : Cid.t) (b : Cid.t) -> Bytes.compare a.bytes b.bytes)
        !cids
  | _ ->
      raise (Failure "Decoded non-record value")
