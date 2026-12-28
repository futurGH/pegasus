let cid =
  Cid.as_cid "bafyreidfayvfuwqa7qlnopdjiqrxzs6blmoeu4rujcjtnci5beludirz2a"

let hex b =
  Bytes.to_seq b
  |> Seq.map (fun c -> Printf.sprintf "%02x" (Char.code c))
  |> List.of_seq |> String.concat ""

let of_elements elements =
  let t = Lthash.create () in
  List.iter (Lthash.add t) elements ;
  t

let check_digest name expected t =
  Alcotest.(check string) name expected (hex (Lthash.digest t))

let check_state name a b =
  Alcotest.(check string)
    name
    (hex (Lthash.to_state a))
    (hex (Lthash.to_state b))

(* all digests here come from the reference implementation, @atproto/space *)
let test_reference_digests () =
  check_digest "empty"
    "e5a00aa9991ac8a5ee3109844d84a55583bd20572ad3ffcd42792f3c36b183ad"
    (Lthash.create ()) ;
  check_digest "two elements"
    "ae05cb6d224379d9710c290c8529945c5b0e0fde9ead30b9699057ce701c63e7"
    (of_elements ["one"; "two"]) ;
  check_digest "element longer than a BLAKE3 chunk"
    "f07066bddbf2638e507f79198cda19242823260c6127e6df235c5c0fce4e1f7a"
    (of_elements [String.make 5000 'x']) ;
  Alcotest.(check string)
    "expanded empty string" "af1349b9f5f9a1a6"
    (hex (Bytes.sub (Lthash.to_state (of_elements [""])) 0 8))

let test_records () =
  let element collection rkey = Lthash.record_element ~collection ~rkey cid in
  Alcotest.(check string)
    "element"
    "app.bsky.feed.post/3jui7kd54zh2y/bafyreidfayvfuwqa7qlnopdjiqrxzs6blmoeu4rujcjtnci5beludirz2a"
    (element "app.bsky.feed.post" "3jui7kd54zh2y") ;
  let t = of_elements [element "app.bsky.feed.post" "3jui7kd54zh2y"] in
  check_digest "one record"
    "57b88df64cb9868224aef5d6bde38184acf8d4c6e8723099d9e897ff2f343217" t ;
  let like i = element "app.bsky.feed.like" ("k" ^ string_of_int i) in
  for i = 0 to 49 do
    Lthash.add t (like i)
  done ;
  for i = 0 to 24 do
    Lthash.remove t (like i)
  done ;
  check_digest "after a batch"
    "62532a466e95c4bef52a4d53aad135e8e607e9ccdd7a8186950ea7c7893d2254" t

let test_set_properties () =
  check_state "order doesn't matter"
    (of_elements ["a"; "b"; "c"])
    (of_elements ["c"; "a"; "b"]) ;
  let t = of_elements ["a"; "a"] in
  Lthash.remove t "a" ;
  check_state "counts repeated elements" (of_elements ["a"]) t ;
  Lthash.remove t "a" ;
  Alcotest.(check bool)
    "empty after removing everything" true (Lthash.is_empty t) ;
  (* going below zero wraps around and back *)
  Lthash.remove t "b" ;
  Alcotest.(check bool) "not empty below zero" false (Lthash.is_empty t) ;
  Lthash.add t "b" ;
  Alcotest.(check bool) "wraps back to empty" true (Lthash.is_empty t)

let test_random_batches () =
  let random = Random.State.make [|42|] in
  let present = Hashtbl.create 64 in
  let t = Lthash.create () in
  for _ = 1 to 2000 do
    let element = string_of_int (Random.State.int random 100) in
    if Hashtbl.mem present element then (
      Hashtbl.remove present element ;
      Lthash.remove t element )
    else (
      Hashtbl.add present element () ;
      Lthash.add t element )
  done ;
  check_state "matches a recount from scratch"
    (of_elements (Hashtbl.to_seq_keys present |> List.of_seq))
    t

let test_state () =
  let t = of_elements ["a"; "b"] in
  let state = Lthash.to_state t in
  let resumed = Result.get_ok (Lthash.of_state state) in
  check_state "resumes" t resumed ;
  Bytes.set state 0 '\255' ;
  Bytes.set state 1 '\255' ;
  Lthash.add resumed "c" ;
  check_state "states aren't shared" (of_elements ["a"; "b"]) t ;
  check_state "states aren't shared after resuming"
    (of_elements ["a"; "b"; "c"])
    resumed ;
  List.iter
    (fun length ->
      Alcotest.(check bool)
        (Printf.sprintf "rejects a state of %d bytes" length)
        true
        (Result.is_error (Lthash.of_state (Bytes.create length))) )
    [0; 32; 2047; 2049]

let () =
  Alcotest.run "lthash"
    [ ( "lthash"
      , [ ("reference digests", `Quick, test_reference_digests)
        ; ("records", `Quick, test_records)
        ; ("set properties", `Quick, test_set_properties)
        ; ("random batches", `Quick, test_random_batches)
        ; ("state", `Quick, test_state) ] ) ]
