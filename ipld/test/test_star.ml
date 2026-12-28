open Lwt.Syntax

let run f = Lwt_main.run (f ())

let of_hex s =
  Bytes.init
    (String.length s / 2)
    (fun i -> Char.chr (int_of_string ("0x" ^ String.sub s (i * 2) 2)))

let bytes = Bytes.of_string

let chunked size data =
  let length = Bytes.length data in
  Lwt_seq.unfold
    (fun pos ->
      if pos >= length then None
      else
        let size = min size (length - pos) in
        Some (Bytes.sub data pos size, pos + size) )
    0

let read_all ?max_meta_length ?max_key_length ?max_value_length stream =
  run
  @@ fun () ->
  let* meta, pairs =
    Star.read ?max_meta_length ?max_key_length ?max_value_length stream
  in
  let* pairs = Lwt_seq.to_list pairs in
  Lwt.return (meta, pairs)

let write meta pairs =
  run (fun () -> Car.collect_stream (Star.write meta (Lwt_seq.of_list pairs)))

let meta_of_list = Dag_cbor.String_map.of_list

let test_meta = meta_of_list [("$type", `String "test")]

let check_error name expected data =
  Alcotest.check_raises name (Star.Parse_error expected) (fun () ->
      ignore (read_all (Lwt_seq.return data)) )

(* an archive with the given bytes as metadata, and whatever follows it *)
let with_meta_bytes ?(rest = "\x00") meta =
  Bytes.concat Bytes.empty
    [Star.magic; Car.Varint.encode (Bytes.length meta); meta; bytes rest]

let with_rest rest = with_meta_bytes ~rest (Dag_cbor.encode (`Map test_meta))

(* written by the reference implementation, @atproto/star *)
let reference =
  of_hex
    ( "2a6c0100ae01a6637265766d336d77636a33623675616b3266637665720164646174615820"
    ^ "e5a00aa9991ac8a5ee3109844d84a55583bd20572ad3ffcd42792f3c36b183ad647265706f"
    ^ "716469643a6578616d706c653a616c69636565247479706572617470726f746f2d73706163"
    ^ "652d7265706f657370616365783761743a73706163652f6469643a6578616d706c653a666f"
    ^ "72756d2f636f6d2e61746d6f626f617264732e666f72756d2f67656e6572616c"
    ^ "0107612e622e632f3101a0" ^ "0100c801"
    ^ String.concat "" (List.init 200 (fun _ -> "07"))
    ^ "00" )

let reference_meta =
  meta_of_list
    [ ("$type", `String "atproto-space-repo")
    ; ("ver", `Integer 1L)
    ; ("repo", `String "did:example:alice")
    ; ( "space"
      , `String "at:space/did:example:forum/com.atmoboards.forum/general" )
    ; ("rev", `String "3mwcj3b6uak2f")
    ; ("data", `Bytes (Lthash.digest (Lthash.create ()))) ]

let reference_pairs =
  [ {Star.key= "a.b.c/1"; value= bytes "\xa0"}
  ; {Star.key= ""; value= Bytes.make 200 '\007'} ]

let test_reference () =
  Alcotest.(check bytes)
    "writes the same bytes" reference
    (write reference_meta reference_pairs) ;
  List.iter
    (fun size ->
      let meta, pairs = read_all (chunked size reference) in
      Alcotest.(check bool)
        (Printf.sprintf "reads it in chunks of %d" size)
        true
        ( Dag_cbor.String_map.equal ( = ) meta reference_meta
        && pairs = reference_pairs ) )
    [1; 2; 7; 64; 1000]

let test_empty () =
  let meta, pairs = read_all (Lwt_seq.return (write test_meta [])) in
  Alcotest.(check bool)
    "meta" true
    (Dag_cbor.String_map.equal ( = ) meta test_meta) ;
  Alcotest.(check int) "no pairs" 0 (List.length pairs)

let test_truncated () =
  for length = 0 to Bytes.length reference - 1 do
    match read_all (Lwt_seq.return (Bytes.sub reference 0 length)) with
    | _ ->
        Alcotest.failf "accepted an archive cut to %d bytes" length
    | exception Star.Parse_error _ ->
        ()
  done

let test_corrupted () =
  (* flipping any byte must either be caught or still give a clean result, but
     never fail in some other way *)
  Bytes.iteri
    (fun i _ ->
      List.iter
        (fun mask ->
          let data = Bytes.copy reference in
          Bytes.set_uint8 data i (Bytes.get_uint8 data i lxor mask) ;
          match read_all (Lwt_seq.return data) with
          | _ ->
              ()
          | exception Star.Parse_error _ ->
              () )
        [0x01; 0x80; 0xff] )
    reference

let test_framing () =
  check_error "magic" "invalid magic bytes" (bytes "\x2a\x6c\x02\x00\x00") ;
  check_error "control byte" "invalid control byte: 2" (with_rest "\x02") ;
  check_error "trailing bytes" "unexpected bytes after end of archive"
    (with_rest "\x00\x00") ;
  check_error "missing end" "unexpected end of archive" (with_rest "")

let test_varints () =
  check_error "padded" "non-canonical varint" (with_rest "\x01\x80\x00") ;
  check_error "padded one" "non-canonical varint" (with_rest "\x01\x81\x00") ;
  check_error "too long" "varint too long"
    (with_rest ("\x01" ^ String.make 9 '\x81' ^ "\x01")) ;
  check_error "larger than an int" "varint too large"
    (with_rest ("\x01" ^ String.make 8 '\xff' ^ "\x7f")) ;
  check_error "largest int"
    (Printf.sprintf "length %d exceeds limit of 4096" max_int)
    (with_rest ("\x01" ^ String.make 8 '\xff' ^ "\x3f"))

let test_limits () =
  let pair = {Star.key= "ab"; value= bytes "cde"} in
  let data = write test_meta [pair] in
  let meta_length = Bytes.length (Dag_cbor.encode (`Map test_meta)) in
  let read ?(meta = meta_length) ?(key = 2) ?(value = 3) () =
    read_all ~max_meta_length:meta ~max_key_length:key ~max_value_length:value
      (Lwt_seq.return data)
  in
  Alcotest.(check bool) "at the limits" true (snd (read ()) = [pair]) ;
  let exceeds name length f =
    Alcotest.check_raises name
      (Star.Parse_error
         (Printf.sprintf "length %d exceeds limit of %d" length (length - 1)) )
      (fun () -> ignore (f ()))
  in
  exceeds "meta" meta_length (read ~meta:(meta_length - 1)) ;
  exceeds "key" 2 (read ~key:1) ;
  exceeds "value" 3 (read ~value:2) ;
  (* the defaults, with a full-size value arriving a byte at a time *)
  let largest =
    {Star.key= String.make 4_096 'k'; value= Bytes.make 1_048_576 'v'}
  in
  let _, pairs = read_all (chunked 1 (write test_meta [largest])) in
  Alcotest.(check bool) "largest pair" true (pairs = [largest]) ;
  check_error "default key limit" "length 4097 exceeds limit of 4096"
    (write test_meta [{largest with key= String.make 4_097 'k'}]) ;
  check_error "default value limit" "length 1048577 exceeds limit of 1048576"
    (write test_meta [{largest with value= Bytes.make 1_048_577 'v'}])

let test_metadata () =
  let invalid name expected hex =
    check_error name expected (with_meta_bytes (of_hex hex))
  in
  let not_typed = "metadata must be a map with a $type" in
  let not_canonical = "metadata is not canonical" in
  let not_allowed = "metadata contains a value that isn't allowed" in
  invalid "empty" "invalid metadata" "" ;
  invalid "not a map" not_typed "80" ;
  invalid "no $type" not_typed "a0" ;
  invalid "$type isn't a string" not_typed "a165247479706501" ;
  invalid "trailing bytes" "invalid metadata" "a16524747970656174ff" ;
  invalid "long form length" not_canonical "a1652474797065780174" ;
  invalid "unsorted keys" not_canonical "a26524747970656174616101" ;
  invalid "duplicate keys" not_canonical "a36161016161026524747970656174" ;
  invalid "long form integer" not_canonical "a2616118016524747970656174" ;
  invalid "integer out of range" not_canonical
    "a261613b001fffffffffffff6524747970656174" ;
  invalid "float" not_allowed "a26161fb3ff80000000000006524747970656174" ;
  invalid "not a number" not_allowed "a26161fb7ff80000000000006524747970656174" ;
  invalid "bad utf-8" not_allowed "a2616161ff6524747970656174" ;
  invalid "bad utf-8 in a key" not_allowed "a261ff016524747970656174" ;
  invalid "indefinite length" "invalid metadata" "bf6524747970656174ff" ;
  invalid "bad cid" "invalid metadata" "a26161d82a41006524747970656174" ;
  (* as deep as the size limit lets it go *)
  check_error "deeply nested" "invalid metadata"
    (with_meta_bytes (Bytes.make 65_536 '\x81')) ;
  check_error "huge length" "invalid metadata"
    (with_meta_bytes (of_hex "9b001fffffffffffff"))

let fixtures file =
  let open Yojson.Safe.Util in
  Yojson.Safe.from_file ("star-interop/" ^ file)
  |> to_list
  |> List.map (fun fixture ->
      ( fixture |> member "comment" |> to_string
      , fixture |> member "star_hex" |> to_string |> of_hex
      , fixture |> member "decoded" ) )

let test_interop_valid () =
  let fixtures = fixtures "valid-star-fixtures.json" in
  Alcotest.(check int) "count" 19 (List.length fixtures) ;
  List.iter
    (fun (comment, data, decoded) ->
      let open Yojson.Safe.Util in
      let hex key pair = pair |> member key |> to_string |> of_hex in
      let meta =
        match Dag_cbor.of_yojson (member "meta" decoded) with
        | `Map meta ->
            meta
        | _ ->
            Alcotest.fail "metadata isn't a map"
      in
      let pairs =
        member "pairs" decoded |> to_list
        |> List.map (fun pair ->
            { Star.key= Bytes.to_string (hex "key_hex" pair)
            ; value= hex "value_hex" pair } )
      in
      List.iter
        (fun size ->
          let read_meta, read_pairs = read_all (chunked size data) in
          Alcotest.(check bool)
            (comment ^ ": metadata") true
            (Dag_cbor.String_map.equal ( = ) read_meta meta) ;
          Alcotest.(check bool) (comment ^ ": pairs") true (read_pairs = pairs) )
        [1; 7; Bytes.length data] ;
      Alcotest.(check bytes) (comment ^ ": writes") data (write meta pairs) )
    fixtures

let test_interop_invalid () =
  let fixtures = fixtures "invalid-star-fixtures.json" in
  Alcotest.(check int) "count" 37 (List.length fixtures) ;
  List.iter
    (fun (comment, data, _) ->
      List.iter
        (fun size ->
          Alcotest.(check bool)
            comment true
            ( match read_all (chunked size data) with
            | _ ->
                false
            | exception Star.Parse_error _ ->
                true ) )
        [1; 7; max 1 (Bytes.length data)] )
    fixtures

let () =
  Alcotest.run "star"
    [ ( "star"
      , [ ("reference archive", `Quick, test_reference)
        ; ("empty archive", `Quick, test_empty)
        ; ("truncated", `Quick, test_truncated)
        ; ("corrupted", `Quick, test_corrupted)
        ; ("framing", `Quick, test_framing)
        ; ("varints", `Quick, test_varints)
        ; ("limits", `Quick, test_limits)
        ; ("metadata", `Quick, test_metadata)
        ; ("valid interop fixtures", `Quick, test_interop_valid)
        ; ("invalid interop fixtures", `Quick, test_interop_invalid) ] ) ]
