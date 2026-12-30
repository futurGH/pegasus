(* json that's only checked, and not parsed *)

open Alcotest
module Json = Yojson.Safe

let properties : Json_scanner.property list =
  [ {name= "uri"; is_required= true; starts_with= "\""}
  ; {name= "cid"; is_required= false; starts_with= "\"n"}
  ; {name= "value"; is_required= true; starts_with= ""} ]

(* [split] says how long the next part is *)
let is_valid ?max_depth ?(properties = []) ?(split = fun left -> left) text =
  let scanner = Json_scanner.create ?max_depth properties in
  let rec scan from =
    let left = String.length text - from in
    if left > 0 then (
      let length = split left in
      Json_scanner.scan scanner (String.sub text from length) ;
      scan (from + length) )
  in
  try
    scan 0 ;
    Json_scanner.finish scanner ;
    true
  with Json_scanner.Invalid _ -> false

let check_all expected ?max_depth ?properties texts =
  List.iter
    (fun text ->
      let name = if String.length text > 80 then "a long one" else text in
      check bool name expected (is_valid ?max_depth ?properties text) ;
      check bool (name ^ ", byte for byte") expected
        (is_valid ?max_depth ?properties text ~split:(fun _ -> 1)) )
    texts

(* as the only property of an object *)
let property value = Printf.sprintf {|{"a":%s}|} value

let test_values () =
  check_all true
    ( [ "{}"
      ; " \t\r\n{ \n} \t\r\n"
      ; {|{"a":1,"b":2}|}
      ; {| { "a" : [ 1 , 2 ] , "" : { } } |}
      ; {|{"a":1,"a":2}|} ]
    @ List.map property
        [ "0"
        ; "-0"
        ; "10"
        ; "-120"
        ; "0.5"
        ; "1.05"
        ; "0e1"
        ; "1E+20"
        ; "1.0e-3"
        ; "12345678901234567890123"
        ; "true"
        ; "false"
        ; "null"
        ; "[]"
        ; "[ ]"
        ; "[[],{},[[]]]"
        ; "[1,true,null,\"\"]"
        ; {|""|}
        ; {|"\"\\\/\b\f\n\r\t"|}
        ; {|"\u00e9\uD83D\uDE00\u0000"|}
        ; "\"\u{e9}\u{1f600}\x7f\""
        ; {|"[{"|}
        ; {|{"b":{"c":"d"}}|} ] ) ;
  check_all false
    ( [ ""
      ; " "
      ; "1"
      ; "[]"
      ; "null"
      ; {|"a"|}
      ; "{"
      ; "}"
      ; "{]"
      ; "{,}"
      ; "{1:2}"
      ; "{a:1}"
      ; "{'a':1}"
      ; {|{"a"}|}
      ; {|{"a":}|}
      ; {|{"a" 1}|}
      ; {|{"a"::1}|}
      ; {|{"a":1,}|}
      ; {|{"a":1 "b":2}|}
      ; {|{"a":1,,"b":2}|}
      ; {|{"a":1]|}
      ; {|{"a":1}}|}
      ; {|{"a":1}{}|}
      ; {|{"a":1},|}
      ; {|{"a":1}x|}
      ; "{\"a\":1}\000"
      ; "\xef\xbb\xbf{}"
      ; "<p>"
      ; "{<p>"
      ; "{\"a\n\":1}"
      ; {|{"a\":1}|}
      ; "{/* */}"
      ; "{} // end" ]
    @ List.map property
        [ "01"
        ; "-"
        ; "-a"
        ; "+1"
        ; ".5"
        ; "1."
        ; "1.e2"
        ; "1e"
        ; "1e+"
        ; "1e5.5"
        ; "1.2.3"
        ; "1-2"
        ; "0x10"
        ; "1 2"
        ; "NaN"
        ; "Infinity"
        ; "-Infinity"
        ; "tru"
        ; "truee"
        ; "True"
        ; "nul"
        ; "fals"
        ; "[1,]"
        ; "[,1]"
        ; "[1 2]"
        ; "[1}"
        ; "[1:2]"
        ; "["
        ; {|"|}
        ; {|"\"|}
        ; {|"\x"|}
        ; {|"\u12"|}
        ; {|"\u123g"|}
        ; {|"\U0041"|}
        ; "\"a\nb\""
        ; "\"\000\""
        ; "<!-- -->"
        ; {|{"b"}|} ] ) ;
  (* everything that ends too early *)
  let whole = {|{"a":[1.5e3,true,"\u00e9"],"b":{}}|} in
  for length = 0 to String.length whole - 1 do
    check_all false [String.sub whole 0 length]
  done

let test_depth () =
  let nested levels =
    property (String.make levels '[' ^ String.make levels ']')
  in
  let objects levels =
    String.concat "" (List.init levels (fun _ -> {|{"a":|}))
    ^ "1" ^ String.make levels '}'
  in
  check_all true ~max_depth:10 [nested 9; objects 10] ;
  check_all false ~max_depth:10 [nested 10; objects 11] ;
  check_all true [nested 4999; objects 5000] ;
  check_all false [nested 5000; objects 5001; nested 1_000_000] ;
  (* many next to each other aren't deeper *)
  check_all true ~max_depth:3
    [property ("[" ^ String.concat "," (List.init 100 (fun _ -> "[]")) ^ "]")]

let test_properties () =
  check_all true ~properties
    [ {|{"uri":"at://a","value":{}}|}
    ; {|{"value":null,"x":1,"cid":"b","uri":""}|}
    ; {|{ "cid" : null , "uri" : "a" , "value" : 1 }|}
    ; {|{"uri":"a","value":{"uri":1,"cid":2}}|} ] ;
  check_all false ~properties
    [ "{}"
    ; {|{"uri":"a"}|}
    ; {|{"value":{}}|}
    ; {|{"value":{"uri":"a"}}|}
    ; {|{"value":["uri",{"uri":"a","value":1}]}|}
    ; {|{"uri":1,"value":{}}|}
    ; {|{"uri":null,"value":{}}|}
    ; {|{"uri":["a"],"value":{}}|}
    ; {|{"uri":"a","value":{},"uri":1}|}
    ; {|{"uri":"a","value":{},"cid":1}|}
    ; {|{"Uri":"a","value":{}}|}
    ; {|{"uri ":"a","value":{}}|}
    ; {|{"\uri":"a","value":{}}|}
    ; Printf.sprintf {|{"%suri":"a","value":{}}|} (String.make 100 ' ') ]

(* the same answer as from the parser, for damaged json too, however it's split *)
let test_random () =
  let random = Random.State.make [|37|] in
  let int = Random.State.int random in
  let rec value depth : Json.t =
    match int (if depth > 4 then 6 else 8) with
    | 0 ->
        `Null
    | 1 ->
        `Bool (int 2 = 0)
    | 2 ->
        `Int (int 2000 - 1000)
    | 3 ->
        `Float (Float.of_int (int 1000) /. 8. *. (10. ** Float.of_int (int 30)))
    | 4 | 5 ->
        `String (String.init (int 12) (fun _ -> Char.chr (int 127)))
    | 6 ->
        `List (List.init (int 5) (fun _ -> value (depth + 1)))
    | _ ->
        `Assoc (properties depth)
  and properties depth =
    List.init (int 5) (fun i ->
        (Printf.sprintf "%c%d" (Char.chr (int 127)) i, value (depth + 1)) )
  in
  let damage text =
    let i = int (String.length text) in
    let before = String.sub text 0 i in
    let after = String.sub text i (String.length text - i) in
    let some =
      [|"\""; "{"; "}"; "["; "]"; ","; ":"; "1"; "-"; "\\"; " "; "e"|]
    in
    match int 3 with
    | 0 ->
        before ^ some.(int (Array.length some)) ^ after
    | 1 ->
        before ^ String.sub after 1 (String.length after - 1)
    | _ ->
        before
  in
  let refused = ref 0 in
  for _ = 1 to 20_000 do
    let text = Json.to_string (`Assoc (properties 0)) in
    let split left = 1 + int left in
    if not (is_valid text ~split) then failf "refused %s" text ;
    let damaged = damage text in
    let is_object =
      match Json.from_string damaged with
      | `Assoc _ ->
          true
      | _ ->
          false
      | exception _ ->
          false
    in
    match is_valid damaged ~split with
    | true ->
        if not is_object then failf "accepted %s" damaged
    | false ->
        incr refused
  done ;
  check bool "enough of them" true (!refused > 5000)

let () =
  run "json scanner"
    [ ( "scanner"
      , [ test_case "values" `Quick test_values
        ; test_case "depth" `Quick test_depth
        ; test_case "properties" `Quick test_properties
        ; test_case "random" `Quick test_random ] ) ]
