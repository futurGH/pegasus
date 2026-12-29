(* who can use a space: its policy, its members, the app that manages it and the apps
   that can read it. unlike in most tests, those apps are on this machine *)

open Alcotest
open Pegasus
open Lwt.Infix
open Space_requests
module Policy = Space.Policy
module Settings = Space.Settings

let entries page =
  Json.Util.(to_list (Json.Util.member "members" page))
  |> List.map (fun entry ->
      Json.Util.
        ( text "did" entry
        , to_bool (member "read" entry)
        , to_bool (member "write" entry) ) )

let list_members ?(fields = []) db space =
  succeed db "listMembers" (("space", `String space) :: fields) >|= entries

let member_list = list (triple string bool bool)

let check_members db space expected =
  let%lwt found = list_members db space ~fields:[("limit", `Int 1000)] in
  check member_list "members" (List.sort compare expected) found ;
  Lwt.return_unit

let policy_path = "com.atproto.space.policy/self"

let member_path did = "com.atproto.memberspace.member/" ^ did

let read_store f = User_store.connect did >>= fun store -> Store.read store f

(* every record in the owner's repo, which has to match the repo's hash *)
let all_records space =
  read_store (fun conn ->
      let space = parsed space in
      let%lwt records = Store.list_records conn space ~limit:max_int in
      let%lwt repo = Store.get_repo conn space in
      let hash = Lthash.create () in
      List.iter
        (fun ({path; cid; _} : Store.record) ->
          Lthash.add hash (path ^ "/" ^ Cid.to_string cid) )
        records ;
      ( match repo with
      | Some repo ->
          check bool "the repo's hash" true
            (Lthash.digest repo.hash = Lthash.digest hash)
      | None ->
          check int "no repo, no records" 0 (List.length records) ) ;
      Lwt.return
        (List.map
           (fun ({path; data; _} : Store.record) ->
             ( path
             , Mist.Lex.repo_record_to_yojson
                 (Mist.Lex.of_cbor (Option.get data)) ) )
           records ) )

let get_rev space =
  read_store (fun conn -> Store.get_repo conn (parsed space))
  >|= Option.map (fun ({rev; _} : Store.repo) -> rev)

let list_ops ?since space =
  read_store (fun conn ->
      Store.list_ops ?since conn (parsed space) ~limit:max_int )

let json =
  testable
    (fun ppf j -> Format.pp_print_string ppf (Json.to_string j))
    Json.equal

let policy_record policy =
  ( policy_path
  , `Assoc [("$type", `String "com.atproto.space.policy"); ("policy", policy)]
  )

let member_record (did, read, write) =
  ( member_path did
  , `Assoc
      [ ("$type", `String "com.atproto.memberspace.member")
      ; ("read", `Bool read)
      ; ("write", `Bool write) ] )

let sorted records =
  List.sort compare
    (List.map (fun (path, value) -> (path, Json.sort value)) records)

(* what else is in the repo doesn't matter *)
let check_published ?(what = "published") space expected =
  let%lwt records = all_records space in
  let published =
    List.filter
      (fun (path, _) ->
        List.exists
          (fun collection -> String.starts_with ~prefix:(collection ^ "/") path)
          Policy.published_collections )
      records
  in
  check (list (pair string json)) what (sorted expected) (sorted published) ;
  Lwt.return_unit

(* names *)

let test_syntax () =
  let check_all what is_valid cases =
    List.iter
      (fun (value, expected) ->
        check bool
          (what ^ ": " ^ String.escaped value)
          expected (is_valid value) )
      cases
  in
  let plc = "did:plc:" ^ String.make 24 'a' in
  check_all "service"
    (fun s -> Option.is_some (Util.Syntax.parse_service_ref s))
    [ (plc ^ "#forum", true)
    ; ("did:web:example.com#forum", true)
    ; ("did:web:example.com#a/b?c=%20", true)
    ; ("did:web:localhost%3A3000#forum", true)
    ; ("did:web:localhost#forum", true)
    ; ("", false)
    ; ("#forum", false)
    ; (plc, false)
    ; (plc ^ "#", false)
    ; (plc ^ "#a#b", false)
    ; (plc ^ "#a b", false)
    ; (plc ^ "#a\n", false)
    ; (plc ^ "#%2", false)
    ; (plc ^ "#%zz", false)
    ; (plc ^ "#\xc3\xa9", false)
    ; ("did:plc:short#a", false)
    ; ("did:plc:" ^ String.make 24 '1' ^ "#a", false)
    ; ("did:plc:" ^ String.make 25 'a' ^ "#a", false)
    ; ("did:web:example.com:path#a", false)
    ; ("did:web:example.com%3A443#a", false)
    ; ("did:web:localhost%3A#a", false)
    ; ("did:web:localhost%3Aa#a", false)
    ; ("did:web:#a", false)
    ; ("did:key:zDnaExample#a", false)
    ; ("https://example.com#a", false) ] ;
  check
    (option (pair string string))
    "parts"
    (Some ("did:web:example.com", "forum"))
    (Util.Syntax.parse_service_ref "did:web:example.com#forum") ;
  check_all "uri" Util.Syntax.is_uri
    [ ("https://app.example.com/client-metadata.json", true)
    ; ("http://localhost", true)
    ; ("http://localhost?scope=atproto&redirect_uri=a", true)
    ; ("did:web:example.com", true)
    ; ("a:b", true)
    ; ("", false)
    ; ("a", false)
    ; (":b", false)
    ; ("a:", false)
    ; ("https://", false)
    ; ("https:///a", false)
    ; ("1a:b", false)
    ; ("a:b c", false)
    ; ("a:b\n", false)
    ; (" a:b", false)
    ; ("a:b\xc2\xa0", false)
    ; ("a:" ^ String.make 8190 'a', true)
    ; ("a:" ^ String.make 8191 'a', false) ] ;
  (* members' dids and the keys of their records *)
  List.iter
    (fun (did, rkey) ->
      check (option string) did rkey (Settings.rkey_of_did did) ;
      Option.iter
        (fun rkey -> check string "back" did (Settings.did_of_rkey rkey))
        rkey )
    [ (plc, Some plc)
    ; ("did:web:example.com", Some "did:web:example.com")
    ; ("did:web:localhost%3A2583", Some "did:web:localhost:2583")
    ; ("did:web:a:b", Some "did:web:a:b")
      (* these would be the same as another one *)
    ; ("did:web:localhost:2583", None)
    ; ("did:web:a%3Ab", None)
    ; ("did:web:a:b%3A80", None)
    ; ("did:plc:a%3A80", None) (* not possible as a key *)
    ; ("did:web:a%3a80", None)
    ; ("did:web:a%20b", None)
    ; ("did:web:" ^ String.make 504 'a', Some ("did:web:" ^ String.make 504 'a'))
    ; ("did:web:" ^ String.make 505 'a', None) ]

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

let test_member_pages db =
  let%lwt space = create_with_policy db (members_policy []) in
  let names = List.init 250 (Printf.sprintf "did:web:%03d.example.com") in
  let rec put = function
    | [] ->
        Lwt.return_unit
    | names ->
        let%lwt () =
          put_members db space
            (List.map (fun did -> (did, true, false)) (List.take 100 names))
        in
        put (List.drop 100 names)
  in
  let%lwt () = put names in
  let pages limit =
    all_pages db "listMembers" ~items:"members"
      ~fields:[("space", `String space); ("limit", `Int limit)]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (limit, sizes) ->
        let%lwt pages = pages limit in
        check (list int) "sizes" sizes (List.map List.length pages) ;
        check (list string) "all of them" names
          (List.map (text "did") (List.concat pages)) ;
        Lwt.return_unit )
      [(1000, [250]); (250, [250]); (249, [249; 1]); (125, [125; 125])]
  in
  let%lwt found = list_members db space in
  check int "by default" 100 (List.length found) ;
  (* it's a place in the list, so whoever is there can be gone *)
  let%lwt () = remove_members db space [List.nth names 99] in
  let after cursor =
    list_members db space ~fields:[("cursor", `String cursor)]
  in
  let%lwt found = after (List.nth names 99) in
  check bool "after someone who was removed" true
    ((fun (did, _, _) -> did) (List.hd found) = List.nth names 100) ;
  let%lwt found = after "did:web:zzz" in
  check int "after the last" 0 (List.length found) ;
  let refuse_list fields expected =
    refuse db "listMembers" (("space", `String space) :: fields) expected
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun limit -> refuse_list [("limit", limit)] invalid)
      [`Int 0; `Int (-1); `Int 1001; `String "a"; `String ""]
  in
  Lwt_list.iter_s
    (fun cursor ->
      refuse_list [("cursor", `String cursor)] (400, "InvalidCursor") )
    ["a"; space; "did:web:"; alice ^ "\n"]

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

(* publishing *)

let test_publishing db =
  let%lwt space = create_with_policy db (full_policy ()) in
  let members = [(alice, true, true); (bob, true, false); (dev, false, true)] in
  let%lwt () = put_members db space members in
  let%lwt () = check_published space [] in
  (* the policy *)
  let with_policy = full_policy ~publish_policy:true () in
  let%lwt () = update db space with_policy in
  let%lwt () = check_published space [policy_record with_policy] in
  let%lwt () = put_members db space [(carol, true, true)] in
  let%lwt () = remove_members db space [carol] in
  let%lwt () = check_published space [policy_record with_policy] in
  (* and the members, whose dids aren't always possible as keys *)
  let with_both = full_policy ~publish_policy:true ~publish_members:true () in
  let dev_record =
    let _, value = member_record (dev, false, true) in
    (member_path "did:web:localhost:2583", value)
  in
  let records members =
    policy_record with_both :: dev_record :: List.map member_record members
  in
  let members = [(alice, true, true); (bob, true, false)] in
  let%lwt since = get_rev space in
  let%lwt () = update db space with_both in
  let%lwt () = check_published space (records members) in
  let one_commit what ?since count =
    let%lwt rev = get_rev space in
    let%lwt ops = list_ops ?since space in
    check int (what ^ ": operations") count (List.length ops) ;
    check bool
      (what ^ ": all in one commit")
      true
      (List.for_all (fun (op : Store.op) -> Some op.rev = rev) ops) ;
    Lwt.return rev
  in
  let%lwt since = one_commit "published" ?since 4 in
  let%lwt () =
    put_members db space [(bob, false, false); (carol, true, true)]
  in
  let%lwt () =
    check_published space
      (records [(alice, true, true); (bob, false, false); (carol, true, true)])
  in
  let%lwt since = one_commit "changed" ?since 2 in
  let%lwt () = remove_members db space [alice; bob; other_did] in
  let%lwt () = check_published space (records [(carol, true, true)]) in
  let%lwt since = one_commit "removed" ?since 2 in
  (* nothing new, so there's nothing for readers to fetch *)
  let%lwt () = put_members db space [(carol, true, true)] in
  let%lwt () = remove_members db space [alice] in
  let%lwt () = update db space with_both in
  let%lwt rev = get_rev space in
  check (option string) "no commit" since rev ;
  (* the rest of the repo has nothing to do with them *)
  let%lwt () = put db space "com.example.post/a" >|= ignore in
  let%lwt () = succeed db "clearRecords" (in_repo space []) >|= ignore in
  let%lwt () = check_published space (records [(carol, true, true)]) in
  let%lwt () = put db space "com.example.post/a" >|= ignore in
  (* only the server writes them, also elsewhere *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (space, path) ->
        let value = [("record", `Assoc [])] in
        let%lwt () =
          Lwt_list.iter_s
            (fun (name, fields) -> refuse db name (at space path fields) invalid)
            [("createRecord", value); ("putRecord", value); ("deleteRecord", [])]
        in
        Lwt_list.iter_s
          (fun write ->
            refuse db "applyWrites" (in_repo space (apply [write])) invalid )
          [create_ path; update_ path; delete_ path] )
      [ (space, policy_path)
      ; (space, member_path carol)
      ; (space, member_path alice)
      ; (foreign, member_path alice) ]
  in
  let%lwt () = check_published space (records [(carol, true, true)]) in
  (* taking them back doesn't change who's a member *)
  let%lwt () = update db space with_policy in
  let%lwt () = check_published space [policy_record with_policy] in
  let%lwt () =
    check_members db space [(carol, true, true); (dev, false, true)]
  in
  let%lwt () = update db space with_both in
  let%lwt () = check_published space (records [(carol, true, true)]) in
  (* another kind of policy does *)
  let managed = managed_policy [("publishPolicy", `Bool true)] in
  let%lwt () = update db space managed in
  let%lwt () = check_published space [policy_record managed] in
  let%lwt () = update db space with_both in
  let%lwt () = check_published space [policy_record with_both] in
  let%lwt () = check_members db space [] in
  let%lwt () = put_members db space [(alice, true, true)] in
  let%lwt () = update db space personal in
  let%lwt () = check_published space [] in
  let%lwt () = update db space (full_policy ()) in
  let%lwt () = check_members db space [] in
  let%lwt () = check_paths db space ["com.example.post/a"] in
  (* from the start *)
  let%lwt other = create_with_policy db with_both ~skey:"other" in
  let%lwt () = check_published other [policy_record with_both] in
  let%lwt () = put_members db other [(alice, true, true)] in
  let%lwt () = succeed db "deleteSpace" [("space", `String other)] >|= ignore in
  let%lwt () = all_records other >|= List.length >|= check int "deleted" 0 in
  let%lwt other = create_with_policy db with_policy ~skey:"other" in
  check_published other [policy_record with_policy]

(* a reader sees them like all other records *)
let test_reading_published db =
  let published = full_policy ~publish_policy:true ~publish_members:true () in
  let%lwt space = create_with_policy db published in
  let%lwt () = put_members db space [(alice, true, false)] in
  let%lwt () =
    check_paths db space
      [policy_path; member_path alice]
      ~fields:[("reverse", `Bool true)]
  in
  let%lwt found = succeed db "getRecord" (at space (member_path alice) []) in
  check json "record"
    (Json.sort (snd (member_record (alice, true, false))))
    (Json.sort (Json.Util.member "value" found)) ;
  Lwt.return_unit

(* see test_spaces. taking something back is always possible *)
let test_not_ready db =
  let published = full_policy ~publish_members:true () in
  let%lwt space = create_with_policy db published in
  let%lwt () = put_members db space [(alice, true, true); (bob, true, true)] in
  let%lwt () =
    User_store.connect did
    >>= fun {db= user_db; _} ->
    Util.Sqlite.use_pool user_db (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        C.exec
          Caqti_request.Infix.(
            Caqti_type.(unit ->. unit)
              ~oneshot:true
              "DELETE FROM schema_migrations WHERE name = 'backfill_blob_refs'" )
          () )
  in
  let%lwt () =
    refuse db "putMembers"
      (put_fields space [(carol, true, true)])
      (500, "NotReady")
  in
  let%lwt () = remove_members db space [alice] in
  let%lwt () = check_members db space [(bob, true, true)] in
  let%lwt () = check_published space [member_record (bob, true, true)] in
  let%lwt () = update db space (full_policy ()) in
  let%lwt () = check_published space [] in
  put_members db space [(carol, true, true)]

(* any changes, in any order *)
let test_random_changes db =
  Random.init 42 ;
  let everyone =
    [alice; bob; carol; did; other_did; "did:web:a.com"; "did:web:b.com"]
  in
  let some () = List.filter (fun _ -> Random.bool ()) everyone in
  let random_policy () =
    match Random.int 6 with
    | 0 ->
        personal
    | 1 ->
        managed_policy [("publishPolicy", `Bool (Random.bool ()))]
    | _ ->
        full_policy ~public_read:(Random.bool ())
          ~publish_policy:(Random.bool ()) ~publish_members:(Random.bool ()) ()
  in
  let first = random_policy () in
  let%lwt space = create_with_policy db first in
  let has_members policy =
    text "$type" policy = "com.atproto.memberspace.policy"
  in
  let publishes key policy = Json.Util.member key policy = `Bool true in
  let rec go policy members n =
    let%lwt () =
      check_published
        ~what:(Printf.sprintf "%d left" n)
        space
        ( ( if publishes "publishPolicy" policy then [policy_record policy]
            else [] )
        @
        if publishes "publishMembers" policy then List.map member_record members
        else [] )
    in
    let%lwt () =
      if has_members policy then check_members db space members
      else refuse db "listMembers" [("space", `String space)] mismatch
    in
    if n = 0 then Lwt.return_unit
    else
      match Random.int 5 with
      | (0 | 1) when has_members policy ->
          let changed =
            List.map
              (fun did -> (did, Random.bool (), Random.bool ()))
              (some ())
          in
          let%lwt () = put_members db space changed in
          let is_changed (did, _, _) =
            List.exists (fun (d, _, _) -> d = did) changed
          in
          go policy
            (changed @ List.filter (fun m -> not (is_changed m)) members)
            (n - 1)
      | 2 when has_members policy ->
          let removed = some () in
          let%lwt () = remove_members db space removed in
          go policy
            (List.filter
               (fun (did, _, _) -> not (List.mem did removed))
               members )
            (n - 1)
      | 3 ->
          let%lwt () =
            put db space (Printf.sprintf "com.example.post/%d" (Random.int 3))
            >|= ignore
          in
          go policy members (n - 1)
      | _ ->
          let next = random_policy () in
          let%lwt () = update db space next in
          go next
            (if has_members policy && has_members next then members else [])
            (n - 1)
  in
  go first [] 150

let test_concurrent_changes db =
  let both = full_policy ~publish_policy:true ~publish_members:true () in
  let%lwt space = create_with_policy db both in
  let%lwt () =
    Lwt_list.iter_p
      (fun i ->
        match i mod 4 with
        | 0 ->
            update db space (if i mod 8 = 0 then both else full_policy ())
        | 1 ->
            remove_members db space [alice; bob]
        | _ ->
            put_members db space
              [ (alice, true, i mod 3 = 0)
              ; (Printf.sprintf "did:web:%d.com" i, true, true) ] )
      (List.init 60 Fun.id)
  in
  let%lwt members = list_members db space in
  check bool "nobody is missing" true (List.length members >= 30) ;
  let%lwt () = update db space both in
  let%lwt () =
    check_published space (policy_record both :: List.map member_record members)
  in
  update db space (full_policy ()) >>= fun () -> check_published space []

let test_costs db =
  let remaining () =
    List.map
      (fun limiter ->
        match Rate_limiter.consume limiter ~key:did ~points:0 with
        | Ok {remaining_points; _} ->
            remaining_points
        | _ ->
            -1 )
      limiters
  in
  let costs what points f =
    let before = remaining () in
    let%lwt _ = f () in
    check (list int) (what ^ " costs")
      (List.map (fun n -> n - points) before)
      (remaining ()) ;
    Lwt.return_unit
  in
  let%lwt space = create_with_policy db (full_policy ()) in
  let some n =
    List.init n (fun i -> (Printf.sprintf "did:web:%d.com" i, true, true))
  in
  let put n () = put_members db space (some n) in
  let%lwt () = costs "one" 2 (put 1) in
  let%lwt () = costs "none" 1 (put 0) in
  let%lwt () = costs "a hundred" 200 (put 100) in
  let%lwt () =
    costs "removing" 3 (fun () -> remove_members db space [alice; bob; carol])
  in
  let%lwt () = costs "removing none" 1 (fun () -> remove_members db space []) in
  let%lwt () = costs "a list" 0 (fun () -> list_members db space) in
  let%lwt () =
    costs "an update" 2 (fun () -> update db space (full_policy ()))
  in
  (* everything that this publishes has to be written *)
  let publish is_on () =
    update db space (full_policy ~publish_members:is_on ())
  in
  let%lwt () = costs "publishing" (2 + 10) (publish true) in
  let%lwt () = costs "taking back" (2 + 10) (publish false) in
  let%lwt () =
    costs "without the scope" 0 (fun () ->
        call ~auth:(App "atproto") db "putMembers" (put_fields space (some 5)) )
  in
  (* there's nothing left behind if it's too much *)
  let limiter = List.hd limiters in
  ignore
    (Rate_limiter.consume limiter ~key:did ~points:(List.hd (remaining ()) - 5)) ;
  let limited name fields =
    let%lwt status, body = call db name fields in
    check (pair int string) name (429, "RateLimitExceeded")
      (status, text "error" body) ;
    Lwt.return_unit
  in
  let%lwt () =
    limited "updateSpace"
      [ ("space", `String space)
      ; ("policy", full_policy ~publish_members:true ()) ]
  in
  let%lwt () =
    limited "putMembers"
      (put_fields space [(alice, true, true); (bob, true, true)])
  in
  let%lwt () = check_published space [] in
  let%lwt found = succeed db "getSpace" [("space", `String space)] in
  check json "the same policy" (full_policy ())
    (Json.Util.member "policy" found) ;
  let%lwt members = list_members db space in
  check int "the same members" 100 (List.length members) ;
  Lwt.return_unit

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

(* only those who can use a space should see who else can *)
let test_logs db =
  let logged = Buffer.create 1000 in
  let report _src _level ~over k msgf =
    msgf (fun ?header:_ ?tags:_ fmt ->
        Format.kasprintf
          (fun message ->
            Buffer.add_string logged (message ^ "\n") ;
            over () ;
            k () )
          fmt )
  in
  let reporter = Logs.reporter () and level = Logs.level () in
  let count text =
    List.length (Re.all (Re.compile (Re.str text)) (Buffer.contents logged))
  in
  Lwt.finalize
    (fun () ->
      Logs.set_reporter {report} ;
      Logs.set_level ~all:true (Some Debug) ;
      let%lwt space =
        create_with_policy db (full_policy ~publish_members:true ())
      in
      let%lwt () = put_members db space [(alice, true, true)] in
      let%lwt () = remove_members db space [alice] in
      let%lwt () =
        refuse db "putMembers"
          (put_fields (uri "missing") [(alice, true, true)])
          not_found
      in
      check bool "something is logged" true (count "not found" > 0) ;
      check int "but not who's a member" 0 (count alice) ;
      Lwt.return_unit )
    (fun () ->
      Logs.set_reporter reporter ;
      Logs.set_level ~all:true level ;
      Lwt.return_unit )

let test name f = test_case name `Quick (with_db f)

let () =
  run "space policies"
    [ ( "rules"
      , [ test_case "names" `Quick test_syntax
        ; test_case "decisions" `Quick test_decisions ] )
    ; ( "settings"
      , [ test "policies" test_policies
        ; test "members" test_members
        ; test "pages of members" test_member_pages
        ; test "scopes" test_scopes
        ; test "publishing" test_publishing
        ; test "reading what's published" test_reading_published
        ; test "account that isn't ready" test_not_ready
        ; test "random changes" test_random_changes
        ; test "changes at once" test_concurrent_changes
        ; test "costs" test_costs
        ; test "logs" test_logs ] )
    ; ("reading", [test "who can" test_reading]) ]
