open Alcotest
module Sf = Pegasus.Structured_field

let normalize input =
  Result.map Sf.serialize_dictionary (Sf.parse_dictionary input)

let test_round_trip () =
  List.iter
    (fun (input, expected) ->
      check (result string string) input (Ok expected) (normalize input) )
    [ ("", "")
    ; ("   ", "")
    ; ("a=1", "a=1")
    ; ("  a=1  ", "a=1")
    ; ("a=1 ,\t b=2", "a=1, b=2")
    ; ("a, b;x, c=?1", "a, b;x, c")
    ; ("a=?0", "a=?0")
    ; ("a=1,b=2,a=3", "a=3, b=2")
    ; ("a;x=1;y=2;x=3", "a;x=3;y=2")
    ; ("a=1;  x=2", "a=1;x=2")
    ; ("a=-0", "a=0")
    ; ("a=007", "a=7")
    ; ("a=999999999999999", "a=999999999999999")
    ; ("a=-999999999999999", "a=-999999999999999")
    ; ("a=1.50", "a=1.5")
    ; ("a=2.0", "a=2.0")
    ; ("a=-0.125", "a=-0.125")
    ; ("a=0.05", "a=0.05")
    ; ("a=123456789012.123", "a=123456789012.123")
    ; ({|a="b \"c\" \\"|}, {|a="b \"c\" \\"|})
    ; ("a=tok/en:*", "a=tok/en:*")
    ; ("a=:YWJj:", "a=:YWJj:")
    ; ("a=:YQ:", "a=:YQ==:")
    ; ("a=::", "a=::")
    ; ("a=@-5", "a=@-5")
    ; ({|a=%"caf%c3%a9 %25"|}, {|a=%"caf%c3%a9 %25"|})
    ; ("a=()", "a=()")
    ; ({|a=(  "x";sf   b  );tag="t"|}, {|a=("x";sf b);tag="t"|})
    ; ("*a-b_c.d*=1", "*a-b_c.d*=1") ]

let test_invalid () =
  List.iter
    (fun input ->
      check bool
        (Printf.sprintf "rejects %S" input)
        true
        (Result.is_error (Sf.parse_dictionary input)) )
    [ ","
    ; "a=1,"
    ; "a=1, "
    ; "a=1,,b=2"
    ; "a=1 b=2"
    ; "a="
    ; "A=1"
    ; "1=a"
    ; "a =1"
    ; "a= 1"
    ; "\ta=1"
    ; "a=1000000000000000"
    ; "a=1234567890123.1"
    ; "a=1."
    ; "a=1.2345"
    ; "a=.5"
    ; "a=-"
    ; "a=--1"
    ; "a=1.1.1"
    ; {|a="|}
    ; {|a="b|}
    ; {|a="\|}
    ; {|a="\n"|}
    ; "a=\"b\nc\""
    ; "a=\"b\000\""
    ; "a=\"\xc3\xa9\""
    ; "a=:YWJj"
    ; "a=:Y:"
    ; "a=:YQ=:"
    ; "a=:YQ==YQ==:"
    ; "a=:-_:"
    ; "a=: YQ==:"
    ; "a=?2"
    ; "a=?"
    ; "a=@1.5"
    ; "a=@"
    ; {|a=%"%C3%A9"|}
    ; {|a=%"%ff"|}
    ; {|a=%"%c"|}
    ; "a=("
    ; "a=(1"
    ; "a=(1,2)"
    ; {|a=("x""y")|}
    ; "a=((1))"
    ; "a=(1\t2)"
    ; "a;"
    ; "a;X"
    ; "a=1;x="
    ; "a=1\r\nb: 2"
    ; String.make 10_000 '(' ]

let test_limits () =
  (* this much can be sent before anyone has been authenticated *)
  let longest = "a=\"" ^ String.make (Sf.max_length - 4) 'b' ^ "\"" in
  check bool "the longest" true (Result.is_ok (Sf.parse_dictionary longest)) ;
  check bool "one more" true
    (Result.is_error (Sf.parse_dictionary (longest ^ " "))) ;
  (* longer than the limit, so that anything that isn't linear takes minutes *)
  let count = 50_000 in
  let keys separator =
    String.concat separator (List.init count (Printf.sprintf "k%d"))
  in
  let parse input = Sf.Parser.dictionary {input; pos= 0} in
  let timed name f =
    let start = Sys.time () in
    check int name count (f ()) ;
    check bool (name ^ " quickly") true (Sys.time () -. start < 5.)
  in
  timed "members" (fun () -> List.length (parse (keys ","))) ;
  timed "parameters" (fun () ->
      match parse ("a;" ^ keys ";") with
      | [(_, Item (_, params))] ->
          List.length params
      | _ ->
          fail "expected one member" ) ;
  timed "items" (fun () ->
      match
        parse ("a=(" ^ String.concat " " (List.init count string_of_int) ^ ")")
      with
      | [(_, Inner_list (items, _))] ->
          List.length items
      | _ ->
          fail "expected one list" )

let test_serialize () =
  let invalid name f =
    match f () with
    | exception Invalid_argument _ ->
        ()
    | s ->
        failf "%s was serialized as %S" name s
  in
  let item = Sf.serialize_bare_item in
  invalid "non-ascii string" (fun () -> item (String "é")) ;
  invalid "newline" (fun () -> item (String "a\r\nb")) ;
  invalid "large integer" (fun () -> item (Integer 1_000_000_000_000_000)) ;
  invalid "large date" (fun () -> item (Date (-1_000_000_000_000_000)))

let () =
  run "structured_field"
    [ ( "dictionary"
      , [ ("round trip", `Quick, test_round_trip)
        ; ("invalid", `Quick, test_invalid)
        ; ("limits", `Quick, test_limits)
        ; ("serialize", `Quick, test_serialize) ] ) ]
