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

let strings = list test_string

(* the scopes granted by including a permission set with these entries *)
let expand ?(nsid = "com.example.app.auth") ?aud permissions =
  let permissions =
    List.map
      (fun fields -> Printf.sprintf {|{"type": "permission", %s}|} fields)
      permissions
    |> String.concat ", "
  in
  match
    Printf.sprintf
      {|{"defs": {"main": {"type": "permission-set", "permissions": [%s]}}}|}
      permissions
    |> Yojson.Safe.from_string |> Pegasus.Lexicon_resolver.parse_permission_set
  with
  | Ok set ->
      expand_include_scope {nsid; aud} set |> List.map scope_to_string
  | Error e ->
      fail e

let test_permission_set () =
  let service = "did:web:api.example.com#api" in
  let expands ?nsid ?aud name expected permission =
    check strings name expected (expand ?nsid ?aud [permission])
  in
  expands "rpc for any service"
    ["rpc?lxm=com.example.app.bar&lxm=com.example.app.foo&aud=*"]
    {|"resource": "rpc", "aud": "*",
      "lxm": ["com.example.app.foo", "com.example.app.bar"]|} ;
  expands "rpc for the service the app named" ~aud:service
    ["rpc:com.example.app.foo?aud=did:web:api.example.com%23api"]
    {|"resource": "rpc", "inheritAud": true, "lxm": ["com.example.app.foo"]|} ;
  expands "repo"
    ["repo:com.example.app.data?action=create&action=update"]
    {|"resource": "repo", "collection": ["com.example.app.data"],
      "action": ["update", "create"]|} ;
  expands "repo, every action"
    ["repo:com.example.app.sub.data"]
    {|"resource": "repo", "collection": ["com.example.app.sub.data"]|} ;
  (* everything below isn't granted at all, not even in part *)
  List.iter
    (fun permission ->
      check strings permission [] (expand ~aud:service [permission]) )
    [ {|"resource": "rpc", "lxm": ["com.example.app.foo"]|}
    ; {|"resource": "rpc", "lxm": ["com.example.app.foo"], "inheritAud": false|}
    ; {|"resource": "rpc", "lxm": ["com.example.app.foo"], "aud": "did:web:evil.example#x"|}
    ; {|"resource": "rpc", "lxm": ["*"], "inheritAud": true|}
    ; {|"resource": "rpc", "lxm": ["com.example.app.foo", "org.other.thing"], "inheritAud": true|}
    ; {|"resource": "rpc", "lxm": ["com.example.app.foo", 1], "inheritAud": true|}
    ; {|"resource": "rpc", "lxm": "com.example.app.foo", "inheritAud": true|}
    ; {|"resource": "rpc", "lxm": [], "inheritAud": true|}
    ; {|"resource": "rpc", "lxm": ["com.example.app.foo"], "inheritAud": true, "collection": ["com.example.app.x"]|}
    ; {|"resource": "repo", "collection": ["*"]|}
    ; {|"resource": "repo", "collection": ["com.example.app.data", "*"]|}
    ; {|"resource": "repo", "collection": ["com.example.app.data", "org.other.data"]|}
    ; {|"resource": "repo", "collection": ["com.example.app.data?action=create"]|}
    ; {|"resource": "repo", "collection": ["%2A"]|}
    ; {|"resource": "repo", "collection": ["com.example.app.data repo:*"]|}
    ; {|"resource": "repo", "collection": ["com.example.app.data"], "action": ["create", "read"]|}
    ; {|"resource": "repo", "collection": ["com.example.app.data"], "action": []|}
    ; {|"resource": "repo", "collection": ["com.example.app.data"], "actions": ["create"]|}
    ; {|"resource": "repo"|}
    ; {|"resource": "blob", "accept": ["*/*"]|}
    ; {|"resource": "account", "attr": "email"|}
    ; {|"resource": "identity", "attr": "*"|}
    ; {|"resource": "include", "nsid": "com.example.app.more"|} ] ;
  check strings "keeps the valid entries"
    ["repo:com.example.app.data"]
    (expand
       [ {|"resource": "repo", "collection": ["org.other.data"]|}
       ; {|"resource": "repo", "collection": ["com.example.app.data"]|} ] )

let test_malformed_permission_set () =
  List.iter
    (fun json ->
      check bool json true
        ( Yojson.Safe.from_string json
        |> Pegasus.Lexicon_resolver.parse_permission_set |> Result.is_error ) )
    [ "null"
    ; "[]"
    ; "\"text\""
    ; {|{"defs": []}|}
    ; {|{"defs": {"main": 1}}|}
    ; {|{"defs": {"main": {"type": "space", "permissions": []}}}|}
    ; {|{"defs": {"main": {"type": "permission-set"}}}|}
    ; {|{"defs": {"main": {"type": "permission-set", "permissions": {}}}}|}
    ; {|{"defs": {"main": {"type": "permission-set", "permissions": [1]}}}|}
    ; {|{"defs": {"main": {"type": "permission-set", "permissions": [{}]}}}|} ]

let test_canonical_form () =
  List.iter
    (fun (input, expected) ->
      check test_string input expected (of_string input |> scopes_to_string) ;
      check bool
        (expected ^ " reads back the same")
        true
        ( List.sort_uniq compare (of_string input)
        = List.sort_uniq compare (of_string expected) ) )
    [ ("transition:generic atproto atproto", "atproto transition:generic")
    ; ("account:email", "account:email")
    ; ("account?attr=email&action=read", "account:email")
    ; ("account:email?action=manage&action=read", "account:email?action=manage")
    ; ("identity:*", "identity:*")
    ; ("identity?attr=handle", "identity:handle")
    ; ("repo:*", "repo:*")
    ; ( "repo:com.example.x?action=delete&action=create&action=update"
      , "repo:com.example.x" )
    ; ( "repo:com.example.x?action=update&action=create&action=create"
      , "repo:com.example.x?action=create&action=update" )
      (* how these were stored by older versions *)
    ; ( "repo:com.example.x?action=create,update"
      , "repo:com.example.x?action=create&action=update" )
    ; ( "repo?collection=com.example.b&collection=com.example.a"
      , "repo?collection=com.example.a&collection=com.example.b" )
    ; ("repo?collection=com.example.b&collection=*", "repo:*")
    ; ( "rpc:com.example.x?aud=did:web:api.example.com%23svc"
      , "rpc:com.example.x?aud=did:web:api.example.com%23svc" )
    ; ("rpc?lxm=com.example.x&aud=*", "rpc:com.example.x?aud=*")
    ; ( "rpc:*?aud=did:web:localhost%253A3000%23svc"
      , "rpc:*?aud=did:web:localhost%253A3000%23svc" )
    ; ("blob:*/*", "blob:*/*")
    ; ("blob:IMAGE/svg+xml", "blob:image/svg+xml")
    ; ( "blob?accept=video/*&accept=image/png"
      , "blob?accept=video/*&accept=image/png" )
    ; ("blob?accept=video/*&accept=*/*", "blob:*/*")
    ; ( "include:com.example.app.auth?aud=did:web:api.example.com%23svc"
      , "include:com.example.app.auth?aud=did:web:api.example.com%23svc" ) ]

(* nothing here may turn into some other grant *)
let test_rejected () =
  List.iter
    (fun input -> check bool input true (parse_scope input = None))
    [ ""
    ; "unknown"
    ; "atproto?x=1"
    ; "account"
    ; "account:"
    ; "account:password"
    ; "account:email?action=delete"
    ; "account:email?action=read&action=delete"
    ; "account:email?attr=repo"
    ; "account:email?actions=manage"
    ; "identity"
    ; "identity:handle?attr=*"
    ; "identity:handle?x=1"
    ; "repo"
    ; "repo:"
    ; "repo:example"
    ; "repo:com.example.-x"
    ; "repo:com.example.x?action="
    ; "repo:com.example.x?action=create&action=read"
    ; "repo:com.example.x?actions=create"
    ; "repo:com.example.x?collection=*"
    ; "repo:com.example.x%26action=create"
    ; "repo:com.example.x%0A"
    ; "repo?collection=com.example.x&collection=bad"
    ; "rpc:com.example.x"
    ; "rpc:*?aud=*"
    ; "rpc?lxm=com.example.x&lxm=*&aud=*"
    ; "rpc:com.example.x?aud=did:web:a.test&aud=did:web:b.test"
    ; "rpc:com.example.x?aud=https://example.com"
    ; "rpc:com.example.x?aud=did:web:a.test%26lxm=*"
    ; "rpc:com.example.x?aud=did:web:a.test%23x%26lxm=*"
    ; "rpc:com.example.x?aud=did:web:a.test%23x%20repo:*"
    ; "rpc:com.example.x?aud=did:web:a.test%23x%23y"
    ; "blob"
    ; "blob:image"
    ; "blob:*/png"
    ; "blob:image/png/x"
    ; "blob:image/" ^ String.make 128 'x'
    ; "rpc:com.example.x?aud=did:web:" ^ String.make 2041 'x'
    ; "blob:image/%2A%20repo:*"
    ; "blob:image/png%3Faccept=*/*"
    ; "blob:image/png%20repo:*"
    ; "include"
    ; "include:com.example.app.auth?aud=*"
    ; "include:com.example.app.auth?scope=x" ]

let parse_space s =
  match parse_scope s with Some (Space perm) -> Some perm | _ -> None

let test_parse_space_scope () =
  (* (input, canonical form), cases from the reference implementation *)
  List.iter
    (fun (input, expected) ->
      check (option test_string) input (Some expected)
        (Option.map
           (fun perm -> scope_to_string (Space perm))
           (parse_space input) ) ;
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

let test_resolve_self () =
  let resolve s =
    of_string s |> resolve_self ~did:"did:plc:abc" |> scopes_to_string
  in
  check test_string "resolves self, keeps the rest"
    "atproto space:com.atmoboards.forum?authority=*&action=read \
     space:com.example.bookmarks?authority=did:plc:abc"
    (resolve
       "atproto space:com.example.bookmarks \
        space:com.atmoboards.forum?authority=*&action=read" )

let test_space_permission_set () =
  let expands name expected permission =
    check strings name expected
      (expand ~nsid:"com.example.calendar.auth"
         [{|"resource": "space", |} ^ permission] )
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
    {|"spaceType": "com.example.calendar.group", "action": []|} ;
  expands "unknown restriction" []
    {|"spaceType": "com.example.calendar.group", "until": "2027-01-01"|}

let () =
  run "scopes"
    [ ( "authority"
      , [ ("nsid_authority", `Quick, test_nsid_authority)
        ; ("is_parent_authority_of", `Quick, test_is_parent_authority) ] )
    ; ("include", [("parse_include_scope", `Quick, test_parse_include_scope)])
    ; ( "parsing"
      , [ ("canonical form", `Quick, test_canonical_form)
        ; ("rejected", `Quick, test_rejected)
        ; ("permission set", `Quick, test_permission_set)
        ; ("malformed permission set", `Quick, test_malformed_permission_set) ]
      )
    ; ( "space"
      , [ ("parse", `Quick, test_parse_space_scope)
        ; ("match", `Quick, test_match_space_scope)
        ; ("resolve self", `Quick, test_resolve_self)
        ; ("permission set", `Quick, test_space_permission_set) ] ) ]
