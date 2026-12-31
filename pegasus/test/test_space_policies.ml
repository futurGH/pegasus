(* who can use a space: its policy, its members, the app that manages it and the apps
   that can read it. unlike in most tests, those apps are on this machine *)

open Alcotest
open Pegasus
open Lwt.Infix
open Space_requests
module Policy = Space.Policy
let entries page =
  Json.Util.(to_list (Json.Util.member "members" page))
  |> List.map (fun entry ->
      Json.Util.
        ( text "did" entry
        , to_bool (member "read" entry)
        , to_bool (member "write" entry) ) )

let member_list = list (triple string bool bool)

let check_members db space expected =
  let%lwt pages =
    all_pages db "listMembers" ~items:"members"
      ~fields:[("space", `String space); ("limit", `Int 1000)]
  in
  check member_list "members"
    (List.sort compare expected)
    (entries (`Assoc [("members", `List (List.concat pages))])) ;
  Lwt.return_unit

let read_store f = User_store.connect did >>= fun store -> Store.read store f

let get_rev space =
  read_store (fun conn -> Store.get_repo conn (parsed space))
  >|= Option.map (fun ({rev; _} : Store.repo) -> rev)

let json =
  testable
    (fun ppf j -> Format.pp_print_string ppf (Json.to_string j))
    Json.equal

(* policies *)

let decision =
  testable
    (fun ppf (d : Policy.decision) ->
      Format.pp_print_string ppf
        ( match d with
        | Allowed ->
            "allowed"
        | Refused ->
            "refused"
        | Ask app ->
            "ask " ^ app ) )
    ( = )

let test_decisions () =
  let space = parsed (uri "own") in
  let members ?(public_read = false) ?(public_write = false) () : Policy.t =
    Members
      { public_read
      ; public_write
      ; allowed_apps= None
      ; publish_policy= false
      ; publish_members= false }
  in
  let managed : Policy.t =
    Managed {managing_app= "app"; publish_policy= false}
  in
  let access read write : Policy.access option = Some {read; write} in
  let someone = Some other_did in
  let yes : Policy.decision = Allowed and no : Policy.decision = Refused in
  let ask : Policy.decision = Ask "app" in
  (* the policy, who, what the list says about them, and if they can read and write *)
  List.iteri
    (fun i (policy, who, member, read, write) ->
      let name what = Printf.sprintf "%d: %s" i what in
      check decision (name "read") read
        (Policy.may_read policy space ~did:who ~member) ;
      Option.iter
        (fun did ->
          check decision (name "write") write
            (Policy.may_write policy space ~did ~member) )
        who )
    ( [ (Policy.Personal, someone, None, no, no)
      ; (* the list doesn't matter for other policies *)
        (Policy.Personal, someone, access true true, no, no)
      ; (Policy.Personal, None, None, no, no)
      ; (managed, someone, None, ask, ask)
      ; (managed, someone, access true true, ask, ask)
      ; (managed, None, None, ask, ask)
      ; (members (), someone, None, no, no)
      ; (members (), None, None, no, no)
      ; (members (), someone, access false false, no, no)
      ; (members (), someone, access true false, yes, no)
      ; (members (), someone, access false true, no, yes)
      ; (members (), someone, access true true, yes, yes)
      ; (members ~public_read:true (), someone, None, yes, no)
      ; (members ~public_read:true (), None, None, yes, no)
      ; (members ~public_read:true (), someone, access false false, yes, no)
      ; (members ~public_read:true (), someone, access false true, yes, yes)
      ; (members ~public_write:true (), someone, None, no, yes)
      ; (members ~public_write:true (), None, None, no, yes)
      ; (members ~public_write:true (), someone, access true false, yes, no)
      ; (members ~public_write:true (), someone, access false true, no, yes)
      ; ( members ~public_read:true ~public_write:true ()
        , someone
        , access false false
        , yes
        , no ) ]
    (* the authority can't lock itself out *)
    @ List.concat_map
        (fun policy ->
          [ (policy, Some did, None, yes, yes)
          ; (policy, Some did, access false false, yes, yes) ] )
        [Policy.Personal; managed; members ()] ) ;
  let restricted apps : Policy.t =
    Members
      { public_read= true
      ; public_write= false
      ; allowed_apps= Some apps
      ; publish_policy= false
      ; publish_members= false }
  in
  List.iter
    (fun (policy, client_id, expected) ->
      check bool "app" expected (Policy.allows_app policy ~client_id) )
    [ (Policy.Personal, None, true)
    ; (Policy.Personal, Some "a:b", true)
    ; (managed, None, true)
    ; (members (), None, true)
    ; (members (), Some "a:b", true)
    ; (restricted [], None, false)
    ; (restricted [], Some "a:b", false)
    ; (restricted ["a:b"; "a:c"], None, false)
    ; (restricted ["a:b"; "a:c"], Some "a:c", true)
    ; (restricted ["a:b"; "a:c"], Some "a:C", false)
    ; (restricted ["a:b"; "a:c"], Some "a:c/", false) ]

let app_id = "https://app.example.com/client-metadata.json"

let test_policies db =
  let get space =
    succeed db "getSpace" [("space", `String space)]
    >|= Json.Util.member "policy"
  in
  let unknown = ("later", `Assoc [("a", `Int 1)]) in
  let accepted =
    [ (members_policy [], full_policy ())
    ; (members_policy [unknown], full_policy ())
    ; ( members_policy
          [ ("publicRead", `Bool true)
          ; ("publicWrite", `Bool true)
          ; ("allowedApps", strings [app_id; "a:b"])
          ; ("publishPolicy", `Bool true)
          ; ("publishMembers", `Bool true) ]
      , full_policy ~public_read:true ~public_write:true
          ~allowed_apps:[app_id; "a:b"] ~publish_policy:true
          ~publish_members:true () )
      (* no app at all isn't the same as all of them *)
    ; ( members_policy [("allowedApps", strings [])]
      , full_policy ~allowed_apps:[] () )
    ; (members_policy [("allowedApps", `Null)], full_policy ())
    ; (managed_policy [], managed_policy [("publishPolicy", `Bool false)])
    ; ( managed_policy
          [("publishPolicy", `Bool true); ("publicRead", `Bool true)]
      , managed_policy [("publishPolicy", `Bool true)] )
    ; (policy "personalspace" [("publicRead", `Bool true)], personal) ]
  in
  let refused =
    List.map
      (fun fields -> members_policy fields)
      [ [("publicRead", `String "true")]
      ; [("publicRead", `Int 1)]
      ; [("publicWrite", `List [])]
      ; [("publishPolicy", `String "")]
      ; [("publishMembers", `Assoc [])]
      ; [("allowedApps", `String app_id)]
      ; [("allowedApps", `List [`Int 1])]
      ; [("allowedApps", `List [`Null])]
      ; [("allowedApps", strings ["app"])]
      ; [("allowedApps", strings [app_id; ""])]
      ; [("allowedApps", strings [app_id ^ "\n"])]
      ; [("allowedApps", `Assoc [])] ]
    @ [policy "managedspace" []]
    @ List.map
        (fun app -> policy "managedspace" [("managingApp", app)])
        [ `Null
        ; `Int 1
        ; `String ""
        ; `String "did:web:example.com"
        ; `String "https://example.com#forum"
        ; `String "did:web:example.com:a#forum" ]
  in
  let%lwt () =
    Lwt_list.iteri_s
      (fun i (policy, expected) ->
        let%lwt space = create_with_policy ~skey:(string_of_int i) db policy in
        let%lwt () = get space >|= check json "created" expected in
        let%lwt () = update db space personal in
        let%lwt () = get space >|= check json "personal" personal in
        let%lwt () = update db space policy in
        let%lwt () = get space >|= check json "updated" expected in
        (* what's stored can be sent back *)
        let%lwt () = update db space expected in
        get space >|= check json "the same" expected )
      accepted
  in
  let%lwt space =
    create_with_policy db (full_policy ~allowed_apps:["a:b"] ())
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun policy ->
        let%lwt () =
          refuse db "createSpace"
            [("spaceType", `String space_type); ("policy", policy)]
            invalid
        in
        refuse db "updateSpace"
          [("space", `String space); ("policy", policy)]
          invalid )
      refused
  in
  get space
  >|= check json "didn't change" (full_policy ~allowed_apps:["a:b"] ())

(* members *)

(* taking something away is free, so it must never give anyone more than before, and
   nobody can do it again and again *)
let test_taking_away () =
  let bools = [false; true] in
  let lists : string list option list =
    [ None
    ; Some []
    ; Some ["a"]
    ; Some ["b"]
    ; Some ["a"; "b"]
    ; Some ["b"; "a"]
    ; Some ["a"; "a"]
    ; Some ["a"; "b"; "c"] ]
  in
  let ( let+ ) list f = List.concat_map f list in
  let policies : Policy.t list =
    Policy.Personal
    :: (let+ managing_app = ["a#a"; "a#b"] in
        let+ publish_policy = bools in
        [Policy.Managed {managing_app; publish_policy}] )
    @
    let+ public_read = bools in
    let+ public_write = bools in
    let+ allowed_apps = lists in
    let+ publish_policy = bools in
    let+ publish_members = bools in
    [ Policy.Members
        { public_read
        ; public_write
        ; allowed_apps
        ; publish_policy
        ; publish_members } ]
  in
  let space = parsed (uri "own") in
  let members : Policy.access option list =
    [None; Some {read= false; write= false}; Some {read= true; write= true}]
  in
  (* everything that a policy allows. an app that manages it could allow anything *)
  let allowed policy =
    List.map
      (fun member ->
        let is_allowed (decision : Policy.decision) = decision <> Refused in
        let who = other_did in
        ( is_allowed (Policy.may_read policy space ~did:(Some who) ~member)
        , is_allowed (Policy.may_write policy space ~did:who ~member) ) )
      members
    |> List.concat_map (fun (read, write) ->
        [ read && Policy.allows_app policy ~client_id:None
        ; read && Policy.allows_app policy ~client_id:(Some "a")
        ; read && Policy.allows_app policy ~client_id:(Some "b")
        ; write ] )
    |> List.append
         [Policy.publishes_policy policy; Policy.publishes_members policy]
  in
  let takes_away before policy = Policy.only_takes_away ~before policy in
  List.iter
    (fun before ->
      let had = allowed before in
      check bool "nothing changes" true (takes_away before before) ;
      check bool "personal" true (takes_away before Personal) ;
      List.iter
        (fun policy ->
          if takes_away before policy then (
            check bool "nothing more than before" true
              (List.for_all2
                 (fun had has -> had || not has)
                 had (allowed policy) ) ;
            if policy <> before then
              check bool "there's no way back" false (takes_away policy before)
            ) )
        policies )
    policies ;
  let access read write : Policy.access = {read; write} in
  List.iter
    (fun (before, after, expected) ->
      check bool "more" expected (Policy.gives_more ~before after) )
    [ (access false false, access false false, false)
    ; (access false false, access true false, true)
    ; (access false false, access false true, true)
    ; (access true false, access false false, false)
    ; (access true false, access true false, false)
    ; (access true false, access false true, true)
    ; (access true false, access true true, true)
    ; (access true true, access true true, false)
    ; (access true true, access false true, false) ]

let alice = "did:plc:" ^ String.make 24 'a'

let bob = "did:plc:" ^ String.make 24 'b'

let carol = "did:web:carol.example.com"

let dev = "did:web:localhost%3A2583"

let mismatch = (400, "PolicyMismatch")

let test_members db =
  let%lwt space = create_with_policy db (members_policy []) in
  let%lwt () = check_members db space [] in
  let%lwt () =
    put_members db space
      [(bob, true, false); (alice, true, true); (dev, false, true)]
  in
  let%lwt () =
    check_members db space
      [(alice, true, true); (bob, true, false); (dev, false, true)]
  in
  (* the last one counts, and the others stay *)
  let%lwt () =
    put_members db space
      [(bob, true, true); (carol, false, false); (bob, false, true)]
  in
  let expected =
    [ (alice, true, true)
    ; (bob, false, true)
    ; (carol, false, false)
    ; (dev, false, true) ]
  in
  let%lwt () = check_members db space expected in
  let%lwt () = put_members db space [] in
  let%lwt () = remove_members db space [] in
  (* whoever isn't a member is ignored *)
  let%lwt () =
    remove_members db space [other_did; "did:web:a:b"; "did:web:a%20b"]
  in
  let%lwt () = check_members db space expected in
  (* spaces have lists of their own *)
  let%lwt other = create_with_policy db (members_policy []) ~skey:"other" in
  let%lwt () = put_members db other [(alice, false, false)] in
  let%lwt () = remove_members db space [carol; alice; carol] in
  let%lwt () =
    check_members db space [(bob, false, true); (dev, false, true)]
  in
  let%lwt () = check_members db other [(alice, false, false)] in
  (* without publishing anything, there's nothing to write *)
  let%lwt () = get_rev space >|= check (option string) "no repo" None in
  (* invalid ones *)
  let%lwt () =
    Lwt_list.iter_s
      (fun fields ->
        refuse db "putMembers" (("space", `String space) :: fields) invalid )
      ( [ []
        ; [("members", `Null)]
        ; [("members", `Assoc [])]
        ; [("members", strings [alice])]
        ; [("members", `List [`Assoc [("did", `String alice)]])]
        ; [ ( "members"
            , `List [`Assoc [("did", `String alice); ("read", `Bool true)]] ) ]
        ; [ ( "members"
            , `List
                [ `Assoc
                    [ ("did", `String alice)
                    ; ("read", `Bool true)
                    ; ("write", `String "true") ] ] ) ]
        ; [ ( "members"
            , `List
                (List.init 101 (fun i ->
                     entry (Printf.sprintf "did:web:%d.com" i, true, true) ) )
            ) ] ]
      @ List.map
          (fun did ->
            [ ( "members"
              , `List [entry (alice, true, true); entry (did, true, true)] ) ] )
          [ ""
          ; "alice.example.com"
          ; "did:web:"
          ; alice ^ "\n"
          ; "did:web:a%20b"
          ; "did:web:example.com:443"
          ; "did:web:" ^ String.make 505 'a' ] )
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun dids ->
        refuse db "removeMembers"
          [("space", `String space); ("dids", dids)]
          invalid )
      [ `Null
      ; `String bob
      ; `List [`Null]
      ; strings [bob; ""]
      ; strings [bob; "bob.example.com"]
      ; strings (List.init 101 (Fun.const bob)) ]
  in
  let%lwt () =
    check_members db space [(bob, false, true); (dev, false, true)]
  in
  (* as many as there can be at once *)
  let many =
    List.init 100 (fun i -> (Printf.sprintf "did:web:%03d.com" i, true, false))
  in
  let%lwt () = put_members db other many in
  let%lwt () = check_members db other ((alice, false, false) :: many) in
  let%lwt () =
    remove_members db other (List.map (fun (did, _, _) -> did) many)
  in
  let%lwt () = check_members db other [(alice, false, false)] in
  (* other policies don't have members *)
  let requests space =
    [ ("putMembers", put_fields space [(alice, true, true)])
    ; ("putMembers", put_fields space [])
    ; ("removeMembers", remove_fields space [bob])
    ; ("listMembers", [("space", `String space)]) ]
  in
  let refuse_all ?auth space expected =
    Lwt_list.iter_s
      (fun (name, fields) -> refuse ?auth db name fields expected)
      (requests space)
  in
  let%lwt mine = create_space db "personal" in
  let%lwt () = refuse_all mine mismatch in
  let%lwt managed = create_with_policy db (managed_policy []) ~skey:"managed" in
  let%lwt () = refuse_all managed mismatch in
  let%lwt () = refuse_all (uri "missing") not_found in
  let%lwt () = refuse_all (space ^ "/") invalid in
  let not_mine = (400, "NotAuthorized") in
  let%lwt () = refuse_all foreign not_mine in
  let%lwt () = refuse_all ~auth:(Session other_did) space not_mine in
  let%lwt () = succeed db "deleteSpace" [("space", `String space)] >|= ignore in
  let%lwt () = refuse_all space not_found in
  (* nobody is still there when it comes back *)
  let%lwt space = create_with_policy db (members_policy []) in
  check_members db space []

let test_scopes db =
  let%lwt space = create_with_policy db (members_policy []) in
  let manage = ["putMembers"; "removeMembers"] and list = ["listMembers"] in
  let scope ?(space_type = space_type) more =
    Printf.sprintf "space:%s?authority=%s%s" space_type did more
  in
  Lwt_list.iter_s
    (fun (scope, allowed) ->
      let auth = App scope in
      Lwt_list.iter_s
        (fun (name, fields) ->
          if List.mem name allowed then succeed ~auth db name fields >|= ignore
          else refuse ~auth ~why:scope db name fields insufficient_scope )
        [ ("putMembers", put_fields space [(alice, true, true)])
        ; ("removeMembers", remove_fields space [alice])
        ; ("listMembers", [("space", `String space)]) ] )
    [ (scope "&manage=update&action=create", manage)
    ; (scope "&manage=update&action=create&skey=own", manage)
      (* reading is what's meant if it doesn't say what *)
    ; (scope "&manage=update", manage @ list)
    ; (scope "&action=read_self", list)
    ; (scope "", list)
    ; (scope "&manage=update&action=read_self", manage @ list)
    ; (scope "&manage=update&skey=other", [])
    ; (scope "&manage=create&manage=delete&action=create", [])
    ; (scope "&action=create&action=update&action=delete&collection=*", [])
    ; (scope ~space_type:"com.example.other" "&manage=update", [])
    ; ("space:com.example.forum?authority=" ^ other_did ^ "&manage=update", [])
    ; ("repo:* rpc:*?aud=* transition:generic", []) ]

(* reading *)

let can_sync db space ?token () =
  let%lwt status, body =
    call ~auth:Anonymous db "authorizeSpaceSync" (authorization ?token space [])
  in
  Lwt.return (status, if status = 200 then "" else Json.to_string body)

(* everyone who can't read a space gets the same answer as if it didn't exist *)
let test_reading db =
  publish_key reader_did (k256 reader_key) ;
  publish_key did Env.jwt_key ;
  let missing = uri "missing" in
  let%lwt not_there = can_sync db missing () in
  check bool "not found" true
    (text "error" (Json.from_string (snd not_there)) = "SpaceNotFound") ;
  let%lwt space = create_with_policy db personal in
  let me = Some did and reader = Some reader_did in
  let check_all what expected =
    Lwt_list.iter_s
      (fun (who, can_read) ->
        let token =
          Option.map
            (fun iss ->
              if iss = did then
                delegation ~iss:did ~signing_key:Env.jwt_key space
              else delegation space )
            who
        in
        let%lwt answer = can_sync db space ?token () in
        check (pair int string)
          (what ^ " for " ^ Option.value who ~default:"nobody")
          (if can_read then (200, "") else not_there)
          answer ;
        Lwt.return_unit )
      expected
  in
  let owner_only = [(me, true); (reader, false); (None, false)] in
  let%lwt () = check_all "personal" owner_only in
  let%lwt () = update db space (full_policy ()) in
  let%lwt () = check_all "no members" owner_only in
  let set read write = put_members db space [(reader_did, read, write)] in
  let%lwt () = set false true in
  let%lwt () = check_all "only writing" owner_only in
  let members = [(me, true); (reader, true); (None, false)] in
  let%lwt () = set true false in
  let%lwt () = check_all "a member" members in
  let%lwt () = put_members db space [(did, false, false)] in
  let%lwt () = check_all "the owner always can" members in
  let everyone = [(me, true); (reader, true); (None, true)] in
  let%lwt () = update db space (full_policy ~public_read:true ()) in
  let%lwt () = check_all "public" everyone in
  let%lwt () = set false false in
  let%lwt () = check_all "still public" everyone in
  let%lwt () = update db space (full_policy ~public_write:true ()) in
  let%lwt () = check_all "writing isn't reading" owner_only in
  let%lwt () = set true true in
  let%lwt () = check_all "member again" members in
  let%lwt () = remove_members db space [reader_did] in
  let%lwt () = check_all "removed" owner_only in
  let%lwt () = set true true in
  let%lwt () = update db space personal in
  let%lwt () = check_all "personal again" owner_only in
  let%lwt () = update db space (full_policy ()) in
  check_all "the list is gone" owner_only

let test name f = test_case name `Quick (with_db f)

let () =
  run "space policies"
    [ ( "rules"
      , [ test_case "decisions" `Quick test_decisions
        ; test_case "taking away" `Quick test_taking_away ] )
    ; ( "settings"
      , [ test "policies" test_policies
        ; test "members" test_members
        ; test "scopes" test_scopes
        ] )
    ; ("reading", [test "who can" test_reading]) ]
