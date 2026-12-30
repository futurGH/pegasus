module Encoder = Dag_cbor.Encoder

(* in the order that they're encoded in, whether it's the right one or not *)
type value =
  | Plain of Dag_cbor.value
  | Items of value list
  | Properties of (string * value) list

let encode value =
  let t = Encoder.create () in
  let rec write = function
    | Plain value ->
        Encoder.write_value t value
    | Items items ->
        Encoder.write_type_and_argument t 4 (Int64.of_int (List.length items)) ;
        List.iter write items
    | Properties properties ->
        Encoder.write_type_and_argument t 5
          (Int64.of_int (List.length properties)) ;
        List.iter
          (fun (name, value) ->
            Encoder.write_string t name ;
            write value )
          properties
  in
  write value ; Buffer.to_bytes t.buf

let some_cid = Cid.create Raw (Bytes.of_string "something")

let random_string ?(max_length = 12) random =
  String.init (Random.State.int random max_length) (fun _ ->
      Char.chr (Random.State.int random 256) )

let random_integer random =
  let bits = Random.State.int random 54 in
  let n = Random.State.int64 random (Int64.shift_left 1L bits) in
  if Random.State.bool random then n else Int64.neg n

let rec random_value ?(depth = 0) random =
  let count () = Random.State.int random (max 1 (6 - depth)) in
  let next _ = random_value ~depth:(depth + 1) random in
  match Random.State.int random (if depth > 5 then 9 else 12) with
  | 0 ->
      Plain `Null
  | 1 ->
      Plain (`Boolean (Random.State.bool random))
  | 2 | 3 ->
      Plain (`Integer (random_integer random))
  | 4 ->
      Plain (`Float (Int64.float_of_bits (Random.State.bits64 random)))
  | 5 ->
      Plain (`Float (float_of_int (Random.State.int random 100) /. 4.))
  | 6 ->
      Plain (`Bytes (Bytes.of_string (random_string random)))
  | 7 ->
      Plain (`Link some_cid)
  | 8 ->
      Plain (`String (random_string random))
  | 9 ->
      Items (List.init (count ()) next)
  | _ ->
      Properties
        (List.init (count ()) (fun i ->
             (random_string random ^ string_of_int i, next i) ) )

(* writes at most a few bytes at once, and lets go of the data in between *)
let write_in_pieces ~max_length data =
  let t = Cbor_json.create data and all = Buffer.create 100 in
  let rec go () =
    if not (Cbor_json.is_done t) then (
      let out = Buffer.create 100 in
      Cbor_json.resume t data ;
      Cbor_json.write t out ~max_length ;
      Cbor_json.pause t ;
      Buffer.add_buffer all out ;
      go () )
  in
  go () ; Buffer.contents all

let same_json name data =
  let expected = Dag_cbor.decode_to_yojson data in
  let json = Cbor_json.to_string data in
  Alcotest.(check string)
    name
    (Yojson.Safe.to_string (Yojson.Safe.sort expected))
    (Yojson.Safe.to_string (Yojson.Safe.sort (Yojson.Safe.from_string json))) ;
  Alcotest.(check string)
    (name ^ ", in pieces") json
    (write_in_pieces ~max_length:7 data)

let result f data = match f data with _ -> Ok () | exception _ -> Error ()

let test_random () =
  let random = Random.State.make [|1|] in
  for i = 1 to 20_000 do
    same_json (string_of_int i) (encode (random_value random))
  done

(* everything but the order of properties is the same text *)
let test_text () =
  let same value =
    let data = encode value in
    Alcotest.(check string)
      "same text"
      (Yojson.Safe.to_string (Dag_cbor.decode_to_yojson data))
      (Cbor_json.to_string data)
  in
  let all_bytes = String.init 256 Char.chr in
  List.iter
    (fun value -> same (Plain value))
    [ `Null
    ; `Boolean true
    ; `Boolean false
    ; `Integer 0L
    ; `Integer (-1L)
    ; `Integer 9007199254740991L
    ; `Integer (-9007199254740991L)
    ; `Float 0.
    ; `Float (-0.)
    ; `Float 1.
    ; `Float 0.1
    ; `Float 1e300
    ; `Float Float.min_float
    ; `Float Float.nan
    ; `Float Float.infinity
    ; `Float Float.neg_infinity
    ; `String ""
    ; `String all_bytes
    ; `String "aä€😀"
    ; `Bytes Bytes.empty
    ; `Bytes (Bytes.of_string all_bytes)
    ; `Link some_cid ] ;
  List.iter same
    [ Items []
    ; Properties []
    ; Items [Items []; Properties []; Plain `Null]
    ; Properties [("", Items []); (all_bytes, Plain `Null)]
    ; Properties [("a", Properties [("a", Plain `Null)]); ("b", Plain `Null)] ]

let test_order () =
  let check name expected properties =
    Alcotest.(check string)
      name expected
      (Cbor_json.to_string
         (encode
            (Properties
               (List.map
                  (fun (name, n) -> (name, Plain (`Integer (Int64.of_int n))))
                  properties ) ) ) )
  in
  check "as it's encoded" {|{"b":1,"aa":2}|} [("b", 1); ("aa", 2)] ;
  check "not sorted" {|{"aa":2,"b":1}|} [("aa", 2); ("b", 1)] ;
  check "twice" {|{"a":1,"a":2}|} [("a", 1); ("a", 2)]

(* around the lengths that are written at once *)
let test_long_strings () =
  let random = Random.State.make [|2|] in
  List.iter
    (fun length ->
      let s =
        String.init length (fun _ -> Char.chr (Random.State.int random 256))
      in
      List.iter
        (fun value ->
          same_json (string_of_int length) (encode value) ;
          let data = encode value in
          Alcotest.(check string)
            "larger pieces" (Cbor_json.to_string data)
            (write_in_pieces ~max_length:10_000 data) )
        [ Plain (`String s)
        ; Plain (`Bytes (Bytes.of_string s))
        ; Items [Plain (`Bytes (Bytes.of_string s)); Plain (`String s)]
        ; Properties [(s, Plain (`String s))] ] )
    [6143; 6144; 6145; 6146; 8191; 8192; 8193; 12288; 16384; 50_000]

(* it fails for the same data as [decode], also in the middle of something *)
let test_invalid () =
  let random = Random.State.make [|3|] in
  let same data =
    Alcotest.(check (result unit unit))
      (Cid.to_string (Cid.create Raw data))
      (result Dag_cbor.decode data)
      (result Cbor_json.to_string data)
  in
  for _ = 1 to 20_000 do
    let data = encode (random_value random) in
    let length = Bytes.length data in
    same (Bytes.sub data 0 (Random.State.int random length)) ;
    same (Bytes.cat data (Bytes.of_string "\x00")) ;
    let changed = Bytes.copy data in
    Bytes.set changed
      (Random.State.int random length)
      (Char.chr (Random.State.int random 256)) ;
    same changed ;
    same (Bytes.of_string (random_string random))
  done ;
  List.iter
    (fun data -> same (Bytes.of_string data))
    [ ""
    ; "\x9b\x00\x1f\xff\xff\xff\xff\xff\xff" (* an array with 2^53 - 1 items *)
    ; "\xbb\x00\x1f\xff\xff\xff\xff\xff\xff"
    ; "\x7b\x00\x1f\xff\xff\xff\xff\xff\xff"
    ; "\x9b\xff\xff\xff\xff\xff\xff\xff\xff"
    ; "\xa1\x00\x00" (* a name that isn't a string *)
    ; "\xd8\x2a\x60" (* a link that isn't bytes *)
    ; "\xd8\x2b\x40"
    ; "\xf7"
    ; "\xf9\x00\x00"
    ; "\xff" ]

let test_depth () =
  let nested depth =
    Bytes.cat (Bytes.make depth '\x81') (Bytes.make 1 '\x00')
  in
  let max = Json_input.max_existing_depth in
  same_json "as deep as possible" (nested max) ;
  Alcotest.(check (result unit unit))
    "too deep" (Error ())
    (result Cbor_json.to_string (nested (max + 1))) ;
  Alcotest.(check (result unit unit))
    "too deep to decode" (Error ())
    (result Dag_cbor.decode (nested (max + 1))) ;
  (* that's how deep it is, not how much is there *)
  same_json "side by side"
    (encode
       (Items (List.init 10_000 (fun _ -> Items [Items []; Properties []]))) )

let test_pieces () =
  let data = encode (Items (List.init 100_000 (fun _ -> Plain `Null))) in
  let t = Cbor_json.create data in
  let rec go longest =
    if Cbor_json.is_done t then longest
    else
      let out = Buffer.create 1000 in
      Cbor_json.write t out ~max_length:1000 ;
      go (max longest (Buffer.length out))
  in
  let longest = go 0 in
  Alcotest.(check bool)
    (Printf.sprintf "pieces are short (%d)" longest)
    true
    (longest >= 1000 && longest < 1010) ;
  let t = Cbor_json.create data in
  Cbor_json.write t (Buffer.create 10) ~max_length:10 ;
  Cbor_json.pause t ;
  Alcotest.check_raises "needs its data" (Invalid_argument "it's paused")
    (fun () -> Cbor_json.write t (Buffer.create 10) ~max_length:10 ) ;
  Alcotest.check_raises "and not something else"
    (Invalid_argument "it isn't the same data") (fun () ->
      Cbor_json.resume t (Bytes.of_string "\x00") )

let () =
  Alcotest.run "cbor_json"
    [ ( "json"
      , [ ("same text as before", `Quick, test_text)
        ; ("order of properties", `Quick, test_order)
        ; ("random values", `Quick, test_random)
        ; ("long strings", `Quick, test_long_strings)
        ; ("invalid data", `Quick, test_invalid)
        ; ("depth", `Quick, test_depth)
        ; ("pieces", `Quick, test_pieces) ] ) ]
