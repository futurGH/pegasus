open Alcotest
open Pegasus

let blob_ref cid =
  Mist.Blob_ref.of_json_ref
    (Mist.Blob_ref.Typed
       {type'= "blob"; ref= cid; mime_type= "image/png"; size= 3L} )

let test_nested_blob_refs_are_unique () =
  let first = Cid.create Raw (Bytes.of_string "one") in
  let second = Cid.create Raw (Bytes.of_string "two") in
  let first_ref = blob_ref first in
  let second_ref = blob_ref second in
  let nested =
    `LexArray
      [| `BlobRef first_ref
       ; `LexMap
           (Mist.Lex.String_map.of_list
              [("same", `BlobRef first_ref); ("other", `BlobRef second_ref)] )
      |]
  in
  let record =
    Mist.Lex.String_map.of_list
      [("direct", `BlobRef second_ref); ("nested", nested)]
  in
  let refs = Util.find_blob_refs record in
  check int "unique CIDs" 2 (List.length refs) ;
  check bool "first present" true
    (List.exists (fun (ref : Mist.Blob_ref.t) -> Cid.equal ref.ref first) refs) ;
  check bool "second present" true
    (List.exists (fun (ref : Mist.Blob_ref.t) -> Cid.equal ref.ref second) refs)

(* other servers may have accepted these, and a blob without a ref isn't copied *)
let test_malformed_blob_refs () =
  let map fields : Dag_cbor.value = `Map (Dag_cbor.String_map.of_list fields) in
  let refs file =
    Dag_cbor.encode (map [("files", `Array [|map [("file", file)]|])])
    |> Mist.Lex.of_cbor |> Util.find_blob_refs
    |> List.map (fun (blob : Mist.Blob_ref.t) -> Cid.to_string blob.ref)
  in
  let cid = Cid.create Raw (Bytes.of_string "blob") in
  let blob ?(ref = `Link cid) fields =
    map ([("$type", `String "blob"); ("ref", ref)] @ fields)
  in
  let mime_type = ("mimeType", `String "image/png") in
  let finds name expected file =
    check (list string) name (List.map Cid.to_string expected) (refs file)
  in
  finds "well formed" [cid] (blob [mime_type; ("size", `Integer 1L)]) ;
  finds "another property" [cid]
    (blob [mime_type; ("size", `Integer 1L); ("alt", `String "")]) ;
  finds "size is a float" [cid] (blob [mime_type; ("size", `Float 1.)]) ;
  finds "size is null" [cid] (blob [mime_type; ("size", `Null)]) ;
  finds "no size" [cid] (blob [mime_type]) ;
  finds "no type" [cid] (blob [("size", `Integer 1L)]) ;
  finds "type is null" [cid] (blob [("mimeType", `Null); ("size", `Integer 1L)]) ;
  let inner = Cid.create Raw (Bytes.of_string "inner") in
  finds "a blob inside a malformed one"
    (List.sort Cid.compare [cid; inner])
    (blob
       [ mime_type
       ; ( "thumb"
         , map
             [ ("$type", `String "blob")
             ; ("ref", `Link inner)
             ; mime_type
             ; ("size", `Integer 1L) ] ) ] ) ;
  (* these don't say which blob they mean, or don't mean one *)
  finds "no link" [] (blob ~ref:`Null [mime_type; ("size", `Integer 1L)]) ;
  finds "another type" []
    (map [("$type", `String "com.example.file"); ("ref", `Link cid); mime_type])

let test_repository_commit_signature () =
  let private_key, public_key_bytes = Kleidos.K256.generate_keypair () in
  let public_key : Kleidos.key =
    (public_key_bytes, (module Kleidos.K256 : Kleidos.CURVE))
  in
  let unsigned : User_store.Types.commit =
    { did= "did:plc:migrationtest"
    ; version= 3
    ; data= Cid.create Dcbor (Bytes.of_string "mst")
    ; rev= Mist.Tid.now ()
    ; prev= None }
  in
  let signature =
    User_store.Types.commit_to_yojson unsigned
    |> Dag_cbor.encode_yojson
    |> fun message -> Kleidos.K256.sign ~privkey:private_key ~msg:message
  in
  let signed : User_store.Types.signed_commit =
    { did= unsigned.did
    ; version= unsigned.version
    ; data= unsigned.data
    ; rev= unsigned.rev
    ; prev= unsigned.prev
    ; signature }
  in
  check bool "valid signature" true
    (Repository.verify_commit_signature ~public_key signed) ;
  let forged = {signed with did= "did:plc:attacker"} in
  check bool "tampered commit" false
    (Repository.verify_commit_signature ~public_key forged)

let test_private_source_addresses () =
  let is_private = Api.Account_.Migrate.is_private_source_address in
  check bool "loopback" true (is_private "127.0.0.1") ;
  check bool "rfc1918" true (is_private "192.168.1.2") ;
  check bool "ipv6 loopback" true (is_private "::1") ;
  check bool "mapped loopback" true (is_private "::ffff:127.0.0.1") ;
  check bool "public" false (is_private "1.1.1.1")

(* imports find them without decoding the records *)
let test_blobs_without_decoding () =
  let random = Random.State.make [|20261229|] in
  let one_of values =
    List.nth values (Random.State.int random (List.length values))
  in
  let cid codec = Cid.create codec (Bytes.of_string (one_of ["1"; "2"; "3"])) in
  let text = Cid.to_string (cid Raw) in
  let rec value depth : Dag_cbor.value =
    if depth = 0 then
      one_of
        [ `Null
        ; `String (one_of ["blob"; ""; "image/png"; text; "bafkrei"; "other"])
        ; `Link (cid (one_of [Cid.Raw; Cid.Dcbor]))
        ; `Integer 5L
        ; `Float 5.5 ]
    else
      one_of
        [ `Array (Array.init 3 (fun _ -> value (depth - 1)))
        ; map depth []
        ; map depth [("$type", `String "blob")]
        ; map depth
            [ ("$type", `String "blob")
            ; ("ref", `Link (cid Raw))
            ; ("mimeType", `String "image/png")
            ; ("size", `Integer 5L) ]
        ; map depth [("cid", `String text); ("mimeType", `String "image/png")]
        ]
  and map depth properties : Dag_cbor.value =
    let set map _ =
      let name =
        one_of ["$type"; "ref"; "mimeType"; "size"; "cid"; "$link"; "other"]
      in
      if Random.State.bool random then Dag_cbor.String_map.remove name map
      else Dag_cbor.String_map.add name (value (depth - 1)) map
    in
    `Map
      (List.fold_left set
         (Dag_cbor.String_map.of_list properties)
         (List.init (Random.State.int random 3) Fun.id) )
  in
  let sorted cids = List.map Cid.to_string cids |> List.sort String.compare in
  let blobs = ref 0 and none = ref 0 in
  for _ = 1 to 20_000 do
    let data = Dag_cbor.encode (value (1 + Random.State.int random 3)) in
    match Mist.Lex.of_cbor data with
    | record ->
        let expected =
          Util.find_blob_refs record
          |> List.map (fun (blob : Mist.Blob_ref.t) -> blob.ref)
          |> sorted
        in
        if List.is_empty expected then incr none else incr blobs ;
        if sorted (Mist.Lex.blob_cids_of_cbor data) <> expected then
          failf "%s: %s instead of %s"
            (Yojson.Safe.to_string (Dag_cbor.decode_to_yojson data))
            (String.concat ", " (sorted (Mist.Lex.blob_cids_of_cbor data)))
            (String.concat ", " expected)
    | exception Failure reason -> (
      match Mist.Lex.blob_cids_of_cbor data with
      | exception Failure other when other = reason ->
          ()
      | _ ->
          fail "found blobs in something that isn't a record" )
  done ;
  if !blobs < 1000 || !none < 1000 then
    failf "%d with blobs and %d without" !blobs !none

let () =
  run "migration_util"
    [ ( "blob references"
      , [ ("nested and duplicate", `Quick, test_nested_blob_refs_are_unique)
        ; ("malformed", `Quick, test_malformed_blob_refs)
        ; ("without decoding", `Quick, test_blobs_without_decoding) ] )
    ; ( "repository security"
      , [("signed commit", `Quick, test_repository_commit_signature)] )
    ; ( "source security"
      , [("private addresses", `Quick, test_private_source_addresses)] ) ]
