open Alcotest
open Pegasus
module Space_uri = Util.Space_uri

let space = "at:space/did:plc:asdf123/com.example.forum/general"

let record = space ^ "/did:web:bob.example/app.bsky.feed.post/3jui7kd54zh2y"

let test_parse () =
  ( match Space_uri.parse space with
  | Some (Space {authority; space_type; skey}) ->
      check (list string) "space parts"
        ["did:plc:asdf123"; "com.example.forum"; "general"]
        [authority; space_type; skey]
  | _ ->
      fail "didn't parse a space" ) ;
  ( match Space_uri.parse record with
  | Some
      (Record {space= {authority; space_type; skey}; author; collection; rkey})
    ->
      check (list string) "record parts"
        [ "did:plc:asdf123"
        ; "com.example.forum"
        ; "general"
        ; "did:web:bob.example"
        ; "app.bsky.feed.post"
        ; "3jui7kd54zh2y" ]
        [authority; space_type; skey; author; collection; rkey]
  | _ ->
      fail "didn't parse a record" ) ;
  List.iter
    (fun uri ->
      check (option string) "writes the same address" (Some uri)
        (Option.map Space_uri.to_string (Space_uri.parse uri)) )
    [space; record; "at:space/did:web:a%3A80/a.b.c/~._:-"] ;
  check bool "a space is a space" true
    (Option.is_some (Space_uri.parse_space space)) ;
  check bool "a space isn't a record" false
    (Option.is_some (Space_uri.parse_record space)) ;
  check bool "a record is a record" true
    (Option.is_some (Space_uri.parse_record record)) ;
  check bool "a record isn't a space" false
    (Option.is_some (Space_uri.parse_space record))

let long_did length = "did:plc:" ^ String.make (length - 8) 'a'

let test_invalid () =
  List.iter
    (fun uri ->
      check bool
        (Printf.sprintf "rejects %S" uri)
        false
        (Option.is_some (Space_uri.parse uri)) ;
      check bool
        (Printf.sprintf "%S isn't valid" uri)
        false (Space_uri.is_valid uri) )
    [ ""
    ; "at:space/"
    ; "at:space"
    ; "at://did:plc:asdf123/com.example.forum/general"
    ; "AT:space/did:plc:asdf123/com.example.forum/general"
    ; "at:spaces/did:plc:asdf123/com.example.forum/general"
    ; " " ^ space
    ; space ^ " "
    ; space ^ "\n"
    ; space ^ "\000"
    ; space ^ "/"
    ; record ^ "/"
    ; record ^ "\n"
    ; space ^ "?a=b"
    ; space ^ "/did:web:bob.example"
    ; space ^ "/did:web:bob.example/app.bsky.feed.post"
    ; record ^ "/extra"
    ; "at:space//com.example.forum/general"
    ; "at:space/did:plc:asdf123//general"
    ; "at:space/did:plc:asdf123/com.example.forum/"
    ; space ^ "/bob.example/app.bsky.feed.post/3jui7kd54zh2y"
    ; space ^ "//app.bsky.feed.post/3jui7kd54zh2y" ] ;
  let rejects name uri =
    check bool ("rejects " ^ name) false (Space_uri.is_valid uri)
  in
  let accepts name uri =
    check bool ("accepts " ^ name) true (Space_uri.is_valid uri)
  in
  let of_parts ?(authority = "did:plc:asdf123")
      ?(space_type = "com.example.forum") ?(skey = "general") () =
    String.concat "/" ["at:space"; authority; space_type; skey]
  in
  rejects "a handle" (of_parts ~authority:"alice.example" ()) ;
  rejects "a did ending in a colon" (of_parts ~authority:"did:plc:" ()) ;
  rejects "a did ending in a percent sign" (of_parts ~authority:"did:web:a%" ()) ;
  rejects "an uppercase did method" (of_parts ~authority:"did:PLC:asdf123" ()) ;
  accepts "a long did" (of_parts ~authority:(long_did 2048) ()) ;
  rejects "a did that's too long" (of_parts ~authority:(long_did 2049) ()) ;
  rejects "a type with two parts" (of_parts ~space_type:"com.example" ()) ;
  rejects "a type with a wildcard" (of_parts ~space_type:"com.example.*" ()) ;
  accepts "a one-letter key" (of_parts ~skey:"a" ()) ;
  accepts "a key of dots" (of_parts ~skey:"..." ()) ;
  accepts "a long key" (of_parts ~skey:(String.make 512 'a') ()) ;
  rejects "a key that's too long" (of_parts ~skey:(String.make 513 'a') ()) ;
  List.iter
    (fun skey -> rejects (Printf.sprintf "key %S" skey) (of_parts ~skey ()))
    ["."; ".."; "a b"; "a%20b"; "a@b"; "é"; "a\\b"; "a\"b"; "a\rb"]

let test_fragments () =
  let valid expected fragment =
    let uri = record ^ "#" ^ fragment in
    check bool uri expected (Space_uri.is_valid uri) ;
    check bool "never parses" false (Option.is_some (Space_uri.parse uri))
  in
  List.iter (valid true) ["/"; "/a"; "/a/0/b"; "/caf%C3%A9"; "/a[0]"; "/a-b"] ;
  List.iter (valid false)
    [""; "a"; "/a#b"; "/a b"; "/%"; "/%4"; "/%zz"; "/%FF"; "/é"; "/a\n"] ;
  check bool "at the longest" true
    (Space_uri.is_valid
       (space ^ "#/" ^ String.make (8192 - String.length space - 2) 'a') ) ;
  check bool "too long" false
    (Space_uri.is_valid
       (space ^ "#/" ^ String.make (8193 - String.length space - 2) 'a') )

let test_record_formats () =
  let is_valid format uri =
    match Record_validator.validate_string_format format uri with
    | () ->
        true
    | exception Record_validator.Validation_error _ ->
        false
  in
  List.iter
    (fun (uri, at_uri, space_ref) ->
      check bool ("at-uri " ^ uri) at_uri (is_valid "at-uri" uri) ;
      check bool ("space-ref " ^ uri) space_ref (is_valid "space-ref" uri) )
    [ (space, true, true)
    ; (space ^ "#/a", true, true)
    ; (space ^ "#a", false, false)
    ; (space ^ "#/a#/b", false, false)
    ; (space ^ "/", false, false)
    ; (space ^ "/bob.example", false, false)
    ; (record, true, false)
    ; (record ^ "#/a", true, false)
    ; ("at://did:plc:asdf123/app.bsky.feed.post/3jui7kd54zh2y", true, false)
    ; ("at:space/alice.example/com.example.forum/general", false, false)
    ; ("", false, false) ]

let () =
  run "space_uri"
    [ ( "space_uri"
      , [ ("parse", `Quick, test_parse)
        ; ("invalid", `Quick, test_invalid)
        ; ("fragments", `Quick, test_fragments)
        ; ("record formats", `Quick, test_record_formats) ] ) ]
