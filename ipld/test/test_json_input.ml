open Alcotest

let levels n = String.make n '[' ^ String.make n ']'

let too_deep ?max_depth s =
  match Json_input.of_string ?max_depth s with
  | _ ->
      false
  | exception Json_input.Too_deep _ ->
      true

let rec depth : Yojson.Safe.t -> int = function
  | `Assoc fields ->
      1 + List.fold_left (fun max (_, v) -> Int.max max (depth v)) 0 fields
  | `List items ->
      1 + List.fold_left (fun max v -> Int.max max (depth v)) 0 items
  | _ ->
      0

let test_limits () =
  check bool "as many as a record can have" false (too_deep (levels 259)) ;
  check bool "one more" true (too_deep (levels 260)) ;
  check bool "objects" true
    (too_deep
       ( String.concat "" (List.init 260 (fun _ -> {|{"a":|}))
       ^ "1" ^ String.make 260 '}' ) ) ;
  check bool "side by side" false
    (too_deep
       ("[" ^ String.concat "," (List.init 10_000 (fun _ -> "[{}]")) ^ "]") ) ;
  check bool "nothing" false (too_deep ~max_depth:0 "1") ;
  check int "existing data" 5000
    (depth (Json_input.of_existing_string (levels 5000)))

let test_text () =
  let is_accepted name s = check bool name false (too_deep ~max_depth:1 s)
  and is_refused name s = check bool name true (too_deep ~max_depth:1 s) in
  is_accepted "brackets in a string" {|["[[[{{{"]|} ;
  is_accepted "after an escaped quote" {|["\"[[["]|} ;
  is_refused "after an escaped backslash" {|["\\",[[1]]]|} ;
  is_refused "after an escape" {|["\u0022",[[1]]]|} ;
  is_accepted "in a comment" "[/* [[[ */1]" ;
  is_accepted "in the rest of a line" "[// [[[\n1]" ;
  is_refused "after a quote in a comment" {|[/* " */[[1]]]|} ;
  is_refused "after a quote in the rest of a line" "[// \"\n[[1]]]" ;
  is_refused "after a short comment" {|[/**/[[1]]]|} ;
  is_accepted "a comment that isn't over yet" {|[/*/ [[[ */1]|} ;
  is_refused "in a field" {|{"a":[1]}|} ;
  is_refused "after an unquoted name" {|{a:[1]}|}

(* what isn't json is still reported as that *)
let test_invalid () =
  List.iter
    (fun s ->
      match Json_input.of_string s with
      | _ ->
          failf "accepted %S" s
      | exception Yojson.Json_error _ ->
          () )
    ["["; "]"; "\""; "\"\\"; "/"; "[/"; "/*"; "[/*"; "//"; ""; "[}"; "{]"]

(* the depth that's found has to be the one that the parser gets to *)
let test_random () =
  let tokens =
    [| "["
     ; "["
     ; "{"
     ; "]"
     ; "]"
     ; "}"
     ; "\""
     ; "\\"
     ; "/"
     ; "*"
     ; "/*"
     ; "*/"
     ; "//"
     ; "\n"
     ; ","
     ; ":"
     ; "\"a\":"
     ; "a:"
     ; "1"
     ; " "
     ; "\"[\""
     ; "\"\\\"\""
     ; "u0022" |]
  in
  let random = Random.State.make [|7|] in
  let valid = ref 0 in
  let check_depth s =
    match Yojson.Safe.from_string s with
    | exception _ ->
        ()
    | json ->
        incr valid ;
        let depth = depth json in
        if Json_input.is_deeper_than depth s then failf "too deep: %S" s ;
        if depth > 0 && not (Json_input.is_deeper_than (depth - 1) s) then
          failf "not deep enough: %S" s
  in
  for _ = 1 to 300_000 do
    List.init
      (1 + Random.State.int random 8)
      (fun _ -> tokens.(Random.State.int random (Array.length tokens)))
    |> String.concat "" |> check_depth
  done ;
  (* valid ones with things that don't count in between *)
  let pick l = List.nth l (Random.State.int random (List.length l)) in
  let space () =
    pick [""; ""; " "; "/*[*/"; "/*\"*/"; "//{\"\n"; "/***/"; "/*/ [ */"]
  in
  let rec value n =
    let inner =
      match if n = 0 then 0 else Random.State.int random 3 with
      | 0 ->
          pick ["1"; "null"; {|"["|}; {|"\""|}; {|"\\"|}; {|"}{//"|}; {|"/*"|}]
      | 1 ->
          "[" ^ items n value ^ "]"
      | _ ->
          "{"
          ^ items n (fun n ->
              space () ^ pick [{|"a"|}; {|"["|}; "b"] ^ space () ^ ":" ^ value n )
          ^ "}"
    in
    space () ^ inner ^ space ()
  and items n f =
    List.init (Random.State.int random 3) (fun _ -> f (n - 1))
    |> function [] -> space () | items -> String.concat "," items
  in
  for _ = 1 to 50_000 do
    check_depth (value 5)
  done ;
  check bool "enough of them were valid" true (!valid > 50_000)

let cbor_levels n = Bytes.of_string (String.make n '\x81' ^ "\x01")

let test_cbor () =
  let decodes n =
    match Dag_cbor.decode (cbor_levels n) with
    | _ ->
        true
    | exception Invalid_argument _ ->
        false
  in
  check bool "existing data" true (decodes 5000) ;
  check bool "deeper" false (decodes 5001) ;
  check bool "far deeper" false (decodes 1_000_000) ;
  let maps n =
    Bytes.of_string
      (String.concat "" (List.init n (fun _ -> "\xa1\x61a")) ^ "\x01")
  in
  check bool "maps" false
    ( match Dag_cbor.decode (maps 5001) with
    | _ ->
        true
    | exception Invalid_argument _ ->
        false )

let () =
  run "json input"
    [ ( "depth"
      , [ ("limits", `Quick, test_limits)
        ; ("only what counts", `Quick, test_text)
        ; ("invalid json", `Quick, test_invalid)
        ; ("random json", `Quick, test_random)
        ; ("cbor", `Quick, test_cbor) ] ) ]
