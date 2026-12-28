open Alcotest
open Pegasus.Oauth.Scopes

let test_string = testable Fmt.string String.equal

let test_nsid_authority () =
  check test_string "three segments" "com.example"
    (Pegasus.Util.Syntax.nsid_authority "com.example.foo") ;
  check test_string "four segments" "com.example.app"
    (Pegasus.Util.Syntax.nsid_authority "com.example.app.auth") ;
  check test_string "two segments" "com"
    (Pegasus.Util.Syntax.nsid_authority "com.example")

let test_is_parent_authority () =
  check bool "same authority" true
    (is_parent_authority_of ~include_nsid:"com.example.app.auth"
       ~permission_nsid:"com.example.app.calendar" ) ;
  check bool "child authority" true
    (is_parent_authority_of ~include_nsid:"com.example.app.auth"
       ~permission_nsid:"com.example.app.sub.thing" ) ;
  check bool "different authority" false
    (is_parent_authority_of ~include_nsid:"com.example.app.auth"
       ~permission_nsid:"org.other.thing" ) ;
  check bool "partial match not ok" false
    (is_parent_authority_of ~include_nsid:"com.example.app.auth"
       ~permission_nsid:"com.example.different" )

(* test parse_scope for include scopes *)
let test_parse_include_scope () =
  (* valid include scope with aud *)
  ( match
      parse_scope "include:com.example.app.auth?aud=did:web:api.example.com"
    with
  | Some (Include {nsid; aud}) ->
      check test_string "nsid" "com.example.app.auth" nsid ;
      check (option test_string) "aud" (Some "did:web:api.example.com") aud
  | _ ->
      fail "expected Include scope" ) ;
  (* valid include scope without aud *)
  ( match parse_scope "include:com.example.app.perms" with
  | Some (Include {nsid; aud}) ->
      check test_string "nsid" "com.example.app.perms" nsid ;
      check (option test_string) "aud" None aud
  | _ ->
      fail "expected Include scope" ) ;
  (* bad nsid *)
  ( match parse_scope "include:invalid" with
  | None ->
      ()
  | Some _ ->
      fail "expected None for invalid nsid" ) ;
  (* bad aud *)
  match parse_scope "include:com.example.foo?aud=notadid" with
  | None ->
      ()
  | Some _ ->
      fail "expected None for invalid aud"

let test_permission_to_scope () =
  let open Pegasus.Lexicon_resolver in
  (* rpc permission with explicit aud *)
  let rpc_perm =
    { resource= "rpc"
    ; lxm= Some ["com.example.foo"; "com.example.bar"]
    ; aud= Some "did:web:api.example.com"
    ; inherit_aud= None
    ; collection= None
    ; action= None
    ; accept= None
    ; space_type= None
    ; authority= None
    ; skey= None
    ; manage= None }
  in
  ( match permission_to_scope ~include_aud:None rpc_perm with
  | Some scopes ->
      check int "two rpc scopes" 2 (List.length scopes) ;
      (* check that first scope starts with expected pattern *)
      check bool "first scope valid" true
        (String.starts_with ~prefix:"rpc:com.example.foo?aud="
           (List.nth scopes 0) )
  | None ->
      fail "expected Some scopes" ) ;
  (* rpc permission with inheritAud *)
  let rpc_inherit =
    { resource= "rpc"
    ; lxm= Some ["com.example.baz"]
    ; aud= None
    ; inherit_aud= Some true
    ; collection= None
    ; action= None
    ; accept= None
    ; space_type= None
    ; authority= None
    ; skey= None
    ; manage= None }
  in
  ( match
      permission_to_scope ~include_aud:(Some "did:plc:inherited") rpc_inherit
    with
  | Some scopes ->
      check int "inherited aud single scope" 1 (List.length scopes) ;
      check bool "inherited aud scope valid" true
        (String.starts_with ~prefix:"rpc:com.example.baz?aud="
           (List.nth scopes 0) )
  | None ->
      fail "expected scopes with inherited aud" ) ;
  (* repo permission included *)
  let repo_perm =
    { resource= "repo"
    ; lxm= None
    ; aud= None
    ; inherit_aud= None
    ; collection= Some ["com.example.data"]
    ; action= Some ["create"; "update"]
    ; accept= None
    ; space_type= None
    ; authority= None
    ; skey= None
    ; manage= None }
  in
  ( match permission_to_scope ~include_aud:None repo_perm with
  | Some [scope] ->
      check bool "repo scope" true
        (String.starts_with ~prefix:"repo:com.example.data" scope)
  | _ ->
      fail "expected single repo scope" ) ;
  (* account permission filtered out *)
  let account_perm =
    { resource= "account"
    ; lxm= None
    ; aud= None
    ; inherit_aud= None
    ; collection= None
    ; action= None
    ; accept= None
    ; space_type= None
    ; authority= None
    ; skey= None
    ; manage= None }
  in
  match permission_to_scope ~include_aud:None account_perm with
  | None ->
      ()
  | Some _ ->
      fail "account should be filtered"

let test_expand_include_scope_authority () =
  let open Pegasus.Lexicon_resolver in
  let inc : include_scope =
    {nsid= "com.example.app.auth"; aud= Some "did:web:api.example.com"}
  in
  let ps =
    { title= Some "Test"
    ; title_lang= None
    ; detail= None
    ; detail_lang= None
    ; permissions=
        [ (* valid under com.example.app authority *)
          { resource= "rpc"
          ; lxm= Some ["com.example.app.login"]
          ; aud= None
          ; inherit_aud= Some true
          ; collection= None
          ; action= None
          ; accept= None
          ; space_type= None
          ; authority= None
          ; skey= None
          ; manage= None }
        ; (* invalid, different authority *)
          { resource= "rpc"
          ; lxm= Some ["org.other.thing"]
          ; aud= None
          ; inherit_aud= Some true
          ; collection= None
          ; action= None
          ; accept= None
          ; space_type= None
          ; authority= None
          ; skey= None
          ; manage= None } ] }
  in
  let expanded = expand_include_scope inc ps in
  check int "only valid permission expanded" 1 (List.length expanded) ;
  (* check that we have at least one scope starting with rpc: *)
  check bool "has rpc scope" true
    ( List.length expanded > 0
    && String.starts_with ~prefix:"rpc:" (List.hd expanded) )

let parse_space s =
  match parse_scope s with Some (Space perm) -> Some perm | _ -> None

let space s =
  match parse_space s with
  | Some perm ->
      perm
  | None ->
      fail ("expected a space scope: " ^ s)

let test_parse_space_scope () =
  (* (input, canonical form), cases from the reference implementation *)
  List.iter
    (fun (input, expected) ->
      check (option test_string) input (Some expected)
        (Option.map space_permission_to_string (parse_space input)) ;
      check bool (input ^ " round trips") true
        (parse_space input = parse_space expected) )
    [ ("space:com.atmoboards.forum", "space:com.atmoboards.forum")
    ; ("space?spaceType=com.atmoboards.forum", "space:com.atmoboards.forum")
    ; ( "space:com.atmoboards.forum?authority=self&skey=*"
      , "space:com.atmoboards.forum" )
    ; ( "space:com.atmoboards.forum?action=delete&action=update&action=create&action=read"
      , "space:com.atmoboards.forum" )
    ; ( "space:com.atmoboards.forum?action=delete&action=read_self"
      , "space:com.atmoboards.forum?action=read_self&action=delete" )
    ; ( "space:com.atmoboards.forum?manage=delete&manage=update"
      , "space:com.atmoboards.forum?manage=update&manage=delete" )
    ; ( "space:com.atmoboards.forum?collection=com.atmoboards.thread&collection=com.atmoboards.reply&collection=com.atmoboards.thread"
      , "space:com.atmoboards.forum?collection=com.atmoboards.reply&collection=com.atmoboards.thread"
      )
    ; ( "space:com.atmoboards.forum?collection=com.atmoboards.thread&collection=*"
      , "space:com.atmoboards.forum?collection=*" )
    ; ("space:*?authority=*", "space:*?authority=*")
    ; ( "space?action=create&collection=com.atmoboards.thread&skey=default&authority=did:plc:abc&spaceType=com.atmoboards.forum"
      , "space:com.atmoboards.forum?authority=did:plc:abc&skey=default&collection=com.atmoboards.thread&action=create"
      )
    ; ( "space:com.atmoboards.forum?authority=did:web:localhost%253A3000"
      , "space:com.atmoboards.forum?authority=did:web:localhost%253A3000" ) ] ;
  List.iter
    (fun input ->
      check bool ("rejects " ^ input) true (parse_scope input = None) )
    [ "space"
    ; "space:"
    ; "space:invalid"
    ; "space?type=com.atmoboards.forum"
    ; "space:com.atmoboards.forum?spaceType=com.atmoboards.forum"
    ; "space:*?authority=not-a-did"
    ; "space:*?authority=did:plc:abc&authority=*"
    ; "space:com.atmoboards.forum?unknown=1"
    ; "space:com.atmoboards.forum?action=bogus"
    ; "space:com.atmoboards.forum?action=read&action=bogus"
    ; "space:com.atmoboards.forum?action=read=x"
    ; "space:com.atmoboards.forum?action="
    ; "space:com.atmoboards.forum?manage=read"
    ; "space:com.atmoboards.forum?collection=not_an_nsid"
    ; "space:com.atmoboards.forum?skey="
    ; "space:com.atmoboards.forum?skey=.."
    ; "space:com.atmoboards.forum?skey=a%2Fb" ]

let test_match_space_scope () =
  let thread = "com.atmoboards.thread" in
  let allows ?(declared = []) ?(space_type = "com.atmoboards.forum")
      ?(authority = "did:plc:abc") ?(skey = "default") scope op =
    allows_space (of_string scope) ~declared {space_type; authority; skey; op}
  in
  let yes name = check bool name true and no name = check bool name false in
  let forum = "space:com.atmoboards.forum?authority=*" in
  yes "read" (allows forum ReadSpace) ;
  yes "read implies read_self" (allows (forum ^ "&action=read") ReadOwnRepo) ;
  yes "read_self" (allows (forum ^ "&action=read_self") ReadOwnRepo) ;
  no "read_self isn't read" (allows (forum ^ "&action=read_self") ReadSpace) ;
  no "create isn't read" (allows (forum ^ "&action=create") ReadSpace) ;
  no "other type" (allows forum ReadSpace ~space_type:"com.example.group") ;
  yes "any type" (allows "space:*?authority=*" ReadSpace) ;
  let one = "space:com.atmoboards.forum?authority=did:plc:abc&skey=default" in
  yes "named space" (allows one ReadSpace) ;
  no "other authority" (allows one ReadSpace ~authority:"did:plc:other") ;
  no "other key" (allows one ReadSpace ~skey:"other") ;
  no "unresolved self" (allows "space:com.atmoboards.forum" ReadSpace) ;
  (* writes *)
  let create = WriteRecord (Create, thread) in
  yes "declared collection" (allows forum create ~declared:[thread]) ;
  no "undeclared collection" (allows forum create ~declared:["com.example.x"]) ;
  no "any type declares nothing"
    (allows "space:*?authority=*" create ~declared:[thread]) ;
  yes "any collection" (allows (forum ^ "&collection=*") create) ;
  yes "named collection" (allows (forum ^ "&collection=" ^ thread) create) ;
  no "named collections replace declared ones"
    (allows (forum ^ "&collection=com.example.x") create ~declared:[thread]) ;
  no "read-only grant" (allows (forum ^ "&action=read&collection=*") create) ;
  (* management *)
  no "no management by default" (allows forum (ManageSpace Update)) ;
  yes "granted management"
    (allows (forum ^ "&manage=update") (ManageSpace Update)) ;
  no "other management" (allows (forum ^ "&manage=update") (ManageSpace Delete)) ;
  no "transition:generic grants nothing"
    (allows "atproto transition:generic" ReadOwnRepo)

let test_expand_space_scope () =
  let expand s =
    Lwt_main.run (expand_scopes ~did:"did:plc:abc" (of_string s))
  in
  check (list test_string) "resolves self, keeps the rest"
    [ "atproto"
    ; "space:com.atmoboards.forum?authority=*&action=read"
    ; "space:com.example.bookmarks?authority=did:plc:abc" ]
    (expand
       "atproto space:com.example.bookmarks \
        space:com.atmoboards.forum?authority=*&action=read" )

let test_space_permission_set () =
  let expand permission =
    let json =
      Printf.sprintf
        {|{"defs": {"main": {"type": "permission-set", "permissions": [
            {"type": "permission", "resource": "space", %s}]}}}|}
        permission
    in
    match
      Pegasus.Lexicon_resolver.parse_permission_set
        (Yojson.Safe.from_string json)
    with
    | Ok ps ->
        expand_include_scope {nsid= "com.example.calendar.auth"; aud= None} ps
    | Error e ->
        fail e
  in
  let expands name expected permission =
    check (list test_string) name expected (expand permission)
  in
  expands "type only"
    ["space:com.example.calendar.group"]
    {|"spaceType": "com.example.calendar.group"|} ;
  expands "all fields, collection under another authority"
    [ "space:com.example.calendar.group?authority=*&skey=main&collection=app.bsky.feed.post&action=create&action=update&manage=delete"
    ]
    {|"spaceType": "com.example.calendar.group", "authority": "*",
      "skey": "main", "collection": ["app.bsky.feed.post"],
      "action": ["create", "update"], "manage": ["delete"]|} ;
  expands "type under another authority" [] {|"spaceType": "app.bsky.group"|} ;
  expands "any type" [] {|"spaceType": "*"|} ;
  expands "no type" [] {|"action": ["read"]|} ;
  expands "empty action list" []
    {|"spaceType": "com.example.calendar.group", "action": []|}

let test_describe_space () =
  let describe ?authority_name s =
    describe_space_permission ?authority_name (space s)
  in
  check (list test_string) "defaults"
    [ "Read everything in your own spaces"
    ; "Create, update, delete the records this kind of space uses in your own \
       spaces" ]
    (describe "space:com.example.bookmarks") ;
  check (list test_string) "narrow grant"
    [ "Read only your own records in spaces hosted by @a.test (only \"main\")"
    ; "Update, delete the spaces themselves" ]
    (describe ~authority_name:"@a.test"
       "space:com.example.x?authority=did:plc:abc&skey=main&action=read_self&manage=update&manage=delete" ) ;
  check (list test_string) "any type grants no writes by default"
    ["Read everything in any of your spaces, including ones hosted by others"]
    (describe "space:*?authority=*")

let () =
  run "scopes"
    [ ( "authority"
      , [ ("nsid_authority", `Quick, test_nsid_authority)
        ; ("is_parent_authority_of", `Quick, test_is_parent_authority) ] )
    ; ("include", [("parse_include_scope", `Quick, test_parse_include_scope)])
    ; ( "expansion"
      , [ ("permission_to_scope", `Quick, test_permission_to_scope)
        ; ( "expand_include_scope_authority"
          , `Quick
          , test_expand_include_scope_authority ) ] )
    ; ( "space"
      , [ ("parse", `Quick, test_parse_space_scope)
        ; ("match", `Quick, test_match_space_scope)
        ; ("expand", `Quick, test_expand_space_scope)
        ; ("permission set", `Quick, test_space_permission_set)
        ; ("describe", `Quick, test_describe_space) ] ) ]
