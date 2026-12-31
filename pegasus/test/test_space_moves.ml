(* moving accounts with what they have in spaces, from and to other servers *)

open Alcotest
open Pegasus
open Lwt.Infix
open Space_requests
open Archives
module Json = Yojson.Safe
module Store = Space.Store
module Archive = Space.Archive
module Meta_archive = Space.Meta_archive
module Spool = Space.Spool
(* requests *)

let post ?(auth = me) ?(content_type = Archive.content_type) db name archive =
  let%lwt response = request ~auth ~content_type ~body:archive db name in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), body)

let import ?auth db name archive =
  let%lwt status, body = post ?auth db name archive in
  check (pair int string) name (200, "") (status, body) ;
  Lwt.return_unit

(* [hint] is what the message has to say *)
(* what an account has used of how much it can import *)
let used_points () =
  match Rate_limiter.consume (List.hd import_limiters) ~key:did ~points:0 with
  | Ok {consumed_points; _} | Exceeded {consumed_points; _} ->
      consumed_points
  | Skipped ->
      fail "not limited"

let refuse_import ?auth ?(why = "") ?(hint = "") db name archive expected =
  let%lwt status, body = post ?auth db name archive in
  let json = parse body in
  check (pair int string)
    (name ^ ": " ^ why)
    expected
    (status, if json = `Null then "" else text "error" json) ;
  let message = text "message" json in
  check bool
    ("has a message: " ^ message)
    true
    (String.length message > 5 && Util.str_contains ~affix:hint message) ;
  Lwt.return_unit

let export ?(auth = me) ?(name = "getRepo") db fields =
  let%lwt response = request ~auth db name ~query:(query_of fields) in
  let%lwt body = Dream.body response in
  if Dream.status response <> `OK then failf "%s failed: %s" name body ;
  check (option string) "type" (Some Archive.content_type)
    (Dream.header response "Content-Type") ;
  check (option string) "not for caches" (Some "private")
    (Dream.header response "Cache-Control") ;
  Lwt.return body

let export_repo ?auth db space = export ?auth db (in_repo space [])

let export_meta ?auth db space =
  export ?auth ~name:"exportSpaceMeta" db [("space", `String space)]

let records =
  [ ("com.example.like/a", note "one")
  ; ("com.example.post-more.x/a", note "two")
  ; ("com.example.post.more/a", note "three")
  ; ("com.example.post/A", note "four")
  ; ("com.example.post/a", note "one")
  ; ("com.example.post/a.b", encode []) ]

(* reading archives of spaces *)

let own = uri "own"

let read_meta ?chunk_size archive =
  let%lwt space, pairs = Meta_archive.read (of_string ?chunk_size archive) in
  let%lwt policy, entries = Meta_archive.read_contents pairs in
  let%lwt entries = Lwt_seq.to_list entries in
  Lwt.return (Util.Space_uri.space_to_string space, policy, entries)

let refuse_meta why archive =
  match%lwt read_meta archive with
  | _ ->
      fail ("accepted: " ^ why)
  | exception Star.Parse_error reason ->
      check bool (why ^ ": " ^ reason) true (String.length reason > 5) ;
      Lwt.return_unit

let earlier = "3kabcdefgh222"

let later = "3kabcdefgh223"

let some_members =
  [ member_pair ("did:plc:member1", true, false)
  ; member_pair ("did:web:a.example.com", true, true) ]

let some_writers =
  [ writer_pair ("did:plc:member1", later, earlier)
  ; writer_pair ("did:web:localhost%3A8080", earlier, later) ]

let unknown_policy = policy "example" []

let test_read_meta _ =
  let%lwt archive =
    meta_archive own ((policy_pair list_policy :: some_members) @ some_writers)
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun chunk_size ->
        let%lwt space, policy, entries = read_meta ~chunk_size archive in
        check string "space" own space ;
        check bool "policy" true (Space.Policy.of_yojson list_policy = Ok policy) ;
        check bool "entries" true
          ( entries
          = [ Member ("did:plc:member1", {read= true; write= false})
            ; Member ("did:web:a.example.com", {read= true; write= true})
            ; Writer
                { did= "did:plc:member1"
                ; repo_rev= later
                ; data= some_data
                ; space_rev= earlier }
            ; Writer
                { did= "did:web:localhost%3A8080"
                ; repo_rev= earlier
                ; data= some_data
                ; space_rev= later } ] ) ;
        Lwt.return_unit )
      [1; 5; max_int]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun length ->
        refuse_meta
          (Printf.sprintf "the first %d bytes" length)
          (String.sub archive 0 length) )
      (List.init (String.length archive) Fun.id)
  in
  let%lwt () = refuse_meta "more after the end" (archive ^ "\x00") in
  let accept why pairs =
    let%lwt archive = meta_archive own pairs in
    match%lwt read_meta archive with
    | exception Star.Parse_error reason ->
        fail (why ^ ": " ^ reason)
    | _, _, entries ->
        check int why (List.length pairs - 1) (List.length entries) ;
        Lwt.return_unit
  in
  let%lwt () = accept "only a policy" [policy_pair personal] in
  let%lwt () =
    accept "writers of a personal space" (policy_pair personal :: some_writers)
  in
  (* the escaped colon of a port is left out in a record's key *)
  let%lwt archive =
    meta_archive own
      [ policy_pair list_policy
      ; member_pair ("did:web:localhost:8080", true, false) ]
  in
  let%lwt _, _, entries = read_meta archive in
  check bool "a port" true
    (entries = [Member ("did:web:localhost%3A8080", {read= true; write= false})]) ;
  let meta = space_meta own in
  let%lwt () =
    Lwt_list.iter_s
      (fun (why, meta) ->
        let%lwt archive = star meta [policy_pair personal] in
        refuse_meta why archive )
      ( [ ("another type", replace "$type" (`String "atproto-space-repo") meta)
        ; ("a later version", replace "ver" (`Integer 2L) meta)
        ; ("a version that's text", replace "ver" (`String "1") meta)
        ; ("a space with a path", replace "space" (`String (own ^ "/a/b")) meta)
        ; ("no uri", replace "space" (`Integer 1L) meta) ]
      @ List.map
          (fun (name, _) -> ("no " ^ name, List.remove_assoc name meta))
          meta )
  in
  let policy = policy_pair list_policy in
  let member = member_pair ("did:plc:member1", true, false) in
  let writer = writer_pair ("did:plc:member1", later, earlier) in
  let member_with fields = (fst member, encode fields) in
  let writer_with name value =
    ( fst writer
    , encode
        (replace name value
           [ ("repoRev", `String later)
           ; ("data", `Bytes some_data)
           ; ("spaceRev", `String earlier) ] ) )
  in
  (* the same map, but with a longer way to say how many fields it has *)
  let not_canonical (key, value) =
    let head = Bytes.get_uint8 value 0 in
    ( key
    , Bytes.cat
        (Bytes.of_string (Printf.sprintf "\xb8%c" (Char.chr (head - 0xa0))))
        (Bytes.sub value 1 (Bytes.length value - 1)) )
  in
  let member_type = ("$type", `String "com.atproto.memberspace.member") in
  let%lwt () =
    Lwt_list.iter_s
      (fun (why, pairs) ->
        let%lwt archive = meta_archive own pairs in
        refuse_meta why archive )
      [ ("nothing", [])
      ; ("no policy", [member; writer])
      ; ("the policy last", [writer; policy])
      ; ("two policies", [policy; policy])
      ; ("a policy without a type", [("policy", encode [])])
      ; ("a policy that's text", [("policy", Dag_cbor.encode (`String "a"))])
      ; ( "a policy that isn't valid"
        , [ policy_pair
              (members_policy [("allowedApps", `List [`String "not a url"])]) ]
        )
      ; ( "a policy with a field of another type"
        , [policy_pair (members_policy [("publicRead", `String "true")])] )
      ; ( "a managing app that isn't one"
        , [policy_pair (managed_policy ~app:"a" [])] )
      ; ("members after writers", [policy; writer; member])
      ; ( "members in the wrong order"
        , [ policy
          ; member_pair ("did:plc:member2", true, true)
          ; member_pair ("did:plc:member1", true, true) ] )
      ; ("a member twice", [policy; member; member])
      ; ("a writer twice", [policy; writer; writer])
      ; ( "writers in the wrong order"
        , [ policy
          ; writer_pair ("did:plc:b", later, earlier)
          ; writer_pair ("did:plc:a", later, later) ] )
      ; ("members of a personal space", [policy_pair personal; member])
      ; ("members of a managed space", [policy_pair (managed_policy []); member])
      ; ("something else", [policy; ("com.example.other/a", encode [])])
      ; ("something else about a policy", [policy; ("policy/a", encode [])])
      ; ("something else at the end", [policy; ("z", encode [])])
      ; ("no key", [policy; ("", encode [])])
      ; ( "a member without a did"
        , [policy; member_pair ~rkey:"" ("", true, true)] )
      ; ( "a member with a handle"
        , [policy; member_pair ("alice.example.com", true, true)] )
      ; ( "a member with an escaped port"
        , [policy; member_pair ("did:web:localhost%3A80", true, true)] )
      ; ( "a member that's in a collection"
        , [policy; member_pair ("did:plc:a/b", true, true)] )
      ; ( "a member without a type"
        , [ policy
          ; member_with [("read", `Boolean true); ("write", `Boolean true)] ] )
      ; ( "a member with another type"
        , [ policy
          ; member_with
              [ ("$type", `String "com.example.member")
              ; ("read", `Boolean true)
              ; ("write", `Boolean true) ] ] )
      ; ("a member who can't", [policy; member_with [member_type]])
      ; ( "a member without write"
        , [policy; member_with [member_type; ("read", `Boolean true)]] )
      ; ( "a member with a number"
        , [ policy
          ; member_with
              [member_type; ("read", `Boolean true); ("write", `Integer 1L)] ]
        )
      ; ( "a member that's a list"
        , [policy; (fst member, Bytes.of_string "\x80")] )
      ; ("a policy that isn't canonical", [not_canonical policy])
      ; ("a member that isn't canonical", [policy; not_canonical member])
      ; ("a writer that isn't canonical", [policy; not_canonical writer])
      ; ("a writer without a did", [policy; writer_pair ("", later, earlier)])
      ; ( "a writer with a handle"
        , [policy; writer_pair ("alice.example.com", later, earlier)] )
      ; ("a writer without anything", [policy; (fst writer, encode [])])
      ; ("a writer with no rev", [policy; writer_with "repoRev" (`String "")])
      ; ( "a writer with a wrong rev"
        , [policy; writer_with "repoRev" (`Integer 1L)] )
      ; ( "a writer with a wrong spaceRev"
        , [policy; writer_with "spaceRev" (`String "3kabcdefgh221")] )
      ; ( "a writer with the last spaceRev"
        , [policy; writer_with "spaceRev" (`String "jzzzzzzzzzzzz")] )
      ; ( "a writer with text as data"
        , [policy; writer_with "data" (`String (String.make 32 'a'))] ) ]
  in
  let%lwt archive = meta_archive own [policy_pair unknown_policy; writer] in
  match%lwt read_meta archive with
  | exception Errors.InvalidRequestError ("UnsupportedPolicy", _) ->
      Lwt.return_unit
  | _ ->
      fail "accepted a policy that nobody knows"

(* importing a repo *)

let assert_newer what before after =
  check bool (what ^ " is newer") true (before < after)

let test_import_repo db =
  (* someone else's space doesn't have to be known *)
  let%lwt archive = repo_archive records in
  let%lwt () = import db "importRepo" archive in
  let%lwt rev = check_repo lobby ~records in
  assert_newer "the first" some_rev rev ;
  (* it's as if it had always been here *)
  let%lwt () = check_paths db lobby (List.rev_map fst records) in
  let%lwt found = get_text db lobby "com.example.post/A" in
  check string "record" "four" found ;
  let%lwt exported = export_repo db lobby in
  let%lwt expected = repo_archive ~rev records in
  check bool "is the same" true (exported = expected) ;
  (* there's nothing left to say about how it got to this *)
  let check_no_log rev =
    Lwt_list.iter_s
      (fun fields ->
        let%lwt page = succeed db "listRepoOps" (in_repo lobby fields) in
        check int "no log" 0
          (List.length Json.Util.(to_list (member "ops" page))) ;
        check string "rev" rev (text "rev" (member "commit" page)) ;
        Lwt.return_unit )
      [[]; [("since", `String some_rev)]]
  in
  let%lwt () = check_no_log rev in
  (* it can change *)
  let%lwt _ = put db lobby "com.example.post/b" in
  let%lwt state = get_state lobby in
  assert_newer "a change" rev (Option.get (rev_of_state state)) ;
  (* once more, which replaces everything, including what's newer here *)
  let changed =
    [ ("com.example.like/a", note "one")
    ; ("com.example.like/b", note "new")
    ; ("com.example.post/a", note "changed") ]
  in
  let%lwt before =
    read_store (fun conn ->
        Store.list_records conn (parsed lobby) ~with_data:false ~limit:100 )
  in
  let%lwt archive = repo_archive changed in
  let%lwt () = import db "importRepo" archive in
  let%lwt again = check_repo lobby ~records:changed in
  assert_newer "the second" (Option.get (rev_of_state state)) again ;
  let%lwt () = check_no_log again in
  let%lwt after =
    read_store (fun conn ->
        Store.list_records conn (parsed lobby) ~with_data:false ~limit:100 )
  in
  check bool "what hasn't changed" true (List.hd before = List.hd after) ;
  List.iter
    (fun ({path; rev; _} : Store.record) ->
      if path <> "com.example.like/a" then check string path again rev )
    after ;
  (* nothing at all *)
  let%lwt archive = repo_archive [] in
  let%lwt () = import db "importRepo" archive in
  let%lwt rev = check_repo lobby ~records:[] in
  assert_newer "the third" again rev ;
  (* the rev it had is far ahead *)
  let archive_at rev = repo_archive ~rev records in
  let%lwt archive =
    archive_at
      (Mist.Tid.of_timestamp_ms ~clockid:0
         (Int64.of_int (Util.Time.now_ms () + 60_000)) )
  in
  let%lwt () = import db "importRepo" archive in
  let%lwt ahead = check_repo lobby ~records in
  check bool "a clock that's a minute ahead" true
    ( Int64.to_int (fst (Mist.Tid.to_timestamp_ms ahead))
    >= Util.Time.now_ms () + 50_000 ) ;
  let other = uri ~authority:forum "other" in
  let%lwt archive = repo_archive ~space:other ~rev:"bzzzzzzzzzzzz" records in
  let%lwt () = import db "importRepo" archive in
  let%lwt rev = check_repo other ~records in
  check bool "a clock that's years ahead" true
    ( Int64.to_int (fst (Mist.Tid.to_timestamp_ms rev))
    < Util.Time.now_ms () + 1000 ) ;
  Lwt.return_unit

(* importing what the authority knows about its space *)

let get_writers space =
  read_store (fun conn ->
      Store.list_writers conn (parsed space) ~limit:100_000 )

let view_writer ({did; state; space_rev} : Store.writer) =
  Printf.sprintf "%s %s %s" did space_rev
    ( match state with
    | Written {rev; data} ->
        rev ^ " " ^ Digest.to_hex (Digest.bytes data)
    | Removed ->
        "removed" )

let written ?(data = some_data) (did, rev, space_rev) : Store.writer =
  {did; state= Written {rev; data}; space_rev}

let check_writers what space expected =
  let%lwt writers = get_writers space in
  check (list string) what
    (List.map view_writer expected)
    (List.map view_writer writers) ;
  Lwt.return_unit

let get_members ?auth db space =
  let%lwt page =
    succeed ?auth db "listMembers"
      [("space", `String space); ("limit", `Int 1000)]
  in
  Lwt.return
    ( Json.Util.(to_list (member "members" page))
    |> List.map (fun json ->
        Json.Util.
          ( text "did" json
          , to_bool (member "read" json)
          , to_bool (member "write" json) ) ) )

let get_policy db space =
  succeed db "getSpace" [("space", `String space)] >|= member "policy"

let check_json what expected json =
  check string what
    (Json.to_string (Json.sort expected))
    (Json.to_string (Json.sort json))

let import_meta ?auth db ?(space = own) pairs =
  Lwt.bind (meta_archive space pairs) (import ?auth db "importSpaceMeta")

(* a rev that's [minutes] from now *)
let rev_at ?(clockid = 0) minutes =
  Mist.Tid.of_timestamp_ms ~clockid
    (Int64.of_int (Util.Time.now_ms () + (minutes * Util.Time.minute)))

let test_import_meta db =
  let everyone =
    [ ("did:plc:member1", true, false)
    ; ("did:plc:member2", false, false)
    ; ("did:web:localhost:8080", true, true) ]
  in
  let pairs =
    (policy_pair list_policy :: List.map (fun m -> member_pair m) everyone)
    @ some_writers
  in
  let%lwt () = import_meta db pairs in
  let%lwt json = get_policy db own in
  check_json "policy" list_policy json ;
  let%lwt members = get_members db own in
  check bool "members" true
    ( members
    = [ ("did:plc:member1", true, false)
      ; ("did:plc:member2", false, false)
      ; ("did:web:localhost%3A8080", true, true) ] ) ;
  (* they all keep their revs, so that apps can go on from the ones that they have *)
  let%lwt () =
    check_writers "writers" own
      [ written ("did:plc:member1", later, earlier)
      ; written ("did:web:localhost%3A8080", earlier, later) ]
  in
  let%lwt page = succeed db "listSpaces" [] in
  check int "is listed" 1
    (List.length Json.Util.(to_list (member "spaces" page))) ;
  let%lwt () =
    refuse db "getRepo" (in_repo own []) (400, "RepoNotFound") ~why:"no records"
  in
  (* the same again changes nothing *)
  let%lwt before = get_writers own in
  let%lwt () = import_meta db pairs in
  let%lwt () = check_writers "the same" own before in
  (* someone was here before, for example because an earlier try to move wasn't the last
     one. what's newer stays *)
  let recently = rev_at (-2) and other_data = Bytes.make 32 'b' in
  let%lwt () =
    import_meta db
      [ policy_pair public_policy
      ; member_pair ("did:plc:member3", true, true)
      ; writer_pair ("did:plc:member1", earlier, rev_at (-3))
      ; writer_pair ("did:plc:member3", earlier, recently) ~data:other_data
      ; writer_pair ("did:plc:member4", earlier, "3kabcdefgh224") ]
  in
  let%lwt json = get_policy db own in
  check_json "another policy" public_policy json ;
  let%lwt members = get_members db own in
  check bool "other members" true (members = [("did:plc:member3", true, true)]) ;
  let%lwt writers = get_writers own in
  let revs =
    List.map (fun ({space_rev; _} : Store.writer) -> space_rev) writers
  in
  check int "every rev is there once" (List.length writers)
    (List.length (List.sort_uniq compare revs)) ;
  let find did =
    List.find (fun (writer : Store.writer) -> writer.did = did) writers
  in
  (* an app that knows everything the other server had doesn't know about this one *)
  let {state; space_rev; _} : Store.writer = find "did:plc:member1" in
  check bool "a newer one" true
    (state = Written {rev= later; data= some_data} && space_rev > recently) ;
  check string "a new one, with its rev"
    (view_writer
       (written ("did:plc:member3", earlier, recently) ~data:other_data) )
    (view_writer (find "did:plc:member3")) ;
  let {space_rev; _} : Store.writer = find "did:plc:member4" in
  check bool "new to those who know what was here" true (space_rev > later) ;
  let {state; space_rev; _} : Store.writer = find "did:web:localhost%3A8080" in
  check bool "one that's gone" true (state = Removed && space_rev > later) ;
  (* the account's own repo is here, so nobody else can know more about it *)
  let%lwt _ = put db own "com.example.post/a" in
  let%lwt before = get_writers own in
  let%lwt () =
    import_meta db
      ( policy_pair public_policy
        :: List.filter_map
             (fun ({did= writer; state; space_rev} : Store.writer) ->
               match state with
               | Written {rev; data} when writer <> did ->
                   Some (writer_pair (writer, rev, space_rev) ~data)
               | Written _ ->
                   Some (writer_pair (did, rev_at 1, rev_at 1) ~data:other_data)
               | Removed ->
                   None )
             before
      |> List.sort compare )
  in
  let%lwt () = check_writers "its own repo" own before in
  let own_writer () =
    get_writers own
    >|= List.find (fun (writer : Store.writer) -> writer.did = did)
  in
  let%lwt own_before = own_writer () in
  let%lwt _ = succeed db "removeWriter" (in_repo own []) in
  let%lwt () = import_meta db [policy_pair public_policy] in
  let%lwt {state; space_rev; _} = own_writer () in
  check bool "it's part of the space again" true
    (state = own_before.state && space_rev > own_before.space_rev) ;
  let%lwt () = import_meta db [policy_pair public_policy] in
  let%lwt own_after = own_writer () in
  check string "and stays that" space_rev own_after.space_rev ;
  (* many come and go *)
  let many =
    List.init 600 (fun i ->
        ( Printf.sprintf "did:plc:many%03d" i
        , earlier
        , Printf.sprintf "3kabcdefg%c%c%c2"
            (Char.chr (97 + (i / 100)))
            (Char.chr (97 + (i / 10 mod 10)))
            (Char.chr (97 + (i mod 10))) ) )
  in
  let count_many () =
    get_writers own
    >|= List.filter (fun ({did; state; _} : Store.writer) ->
        state <> Removed && String.starts_with ~prefix:"did:plc:many" did )
    >|= List.length
  in
  Lwt_list.iter_s
    (fun (what, writers) ->
      let%lwt () =
        import_meta db
          ( policy_pair public_policy
          :: List.map (fun w -> writer_pair w) writers )
      in
      let%lwt count = count_many () in
      check int what (List.length writers) count ;
      Lwt.return_unit )
    [("many", many); ("none of them", []); ("many again", many)]

let test_refused_meta db =
  let policy = policy_pair list_policy in
  let refuse_meta ?auth ?why ?hint ?(space = own) pairs expected =
    let%lwt archive = meta_archive space pairs in
    refuse_import ?auth ?why ?hint db "importSpaceMeta" archive expected
  in
  let invalid = (400, "InvalidSpaceMeta") in
  let not_there () =
    let%lwt () =
      refuse db "getSpace" [("space", `String own)] (400, "SpaceNotFound")
    in
    let%lwt () =
      refuse db "exportSpaceMeta" [("space", `String own)] (400, "SpaceNotFound")
    in
    check int "no files" 0 (Spool.count did) ;
    let%lwt writers = get_writers own in
    check int "no writers" 0 (List.length writers) ;
    Lwt.return_unit
  in
  let%lwt () = not_there () in
  let%lwt archive = repo_archive ~space:own records in
  let%lwt () =
    refuse_import db "importSpaceMeta" archive invalid ~why:"a repo"
  in
  let%lwt () = refuse_import db "importSpaceMeta" "" invalid in
  let%lwt () =
    refuse_meta [policy_pair unknown_policy] (400, "UnsupportedPolicy")
  in
  let%lwt () = refuse_meta [policy; ("other", encode [])] invalid in
  let%lwt () = refuse_meta ~space:lobby [policy] (400, "NotAuthorized") in
  let%lwt () =
    refuse_meta ~auth:(Session other_did) [policy] (400, "NotAuthorized")
  in
  let%lwt () = refuse_meta ~auth:Anonymous [policy] (401, "InvalidToken") in
  let%lwt () = refuse_meta ~auth:(Website did) [policy] (401, "InvalidToken") in
  let scope ?(authority = did) actions =
    App
      (Printf.sprintf "space:%s?authority=%s&collection=*%s" space_type
         authority
         (String.concat "" (List.map (( ^ ) "&manage=") actions)) )
  in
  let before_apps = used_points () in
  let%lwt () =
    Lwt_list.iter_s
      (fun auth -> refuse_meta ~auth [policy] insufficient_scope)
      [ scope []
      ; scope ["create"]
      ; scope ["update"; "delete"]
      ; scope ~authority:forum ["create"; "update"]
      ; App "transition:generic repo:* space:*?authority=*&collection=*" ]
  in
  check int "nothing is left to import because of them" before_apps
    (used_points ()) ;
  (* nobody could tell which of them is newer *)
  let%lwt () =
    refuse_meta
      [ policy
      ; writer_pair ("did:plc:a", earlier, later)
      ; writer_pair ("did:plc:b", earlier, later) ]
      invalid
  in
  (* too many to publish *)
  let limit = !Space.Settings.max_published_members in
  Space.Settings.max_published_members := 1 ;
  let published = policy_pair (full_policy ~publish_members:true ()) in
  let%lwt () =
    refuse_meta
      (published :: some_members)
      (400, "InvalidRequest") ~hint:"turn off publishMembers"
  in
  let%lwt () = not_there () in
  let%lwt () = import_meta db [published; List.hd some_members] in
  let%lwt () = import_meta db (policy :: some_members) in
  Space.Settings.max_published_members := limit ;
  let%lwt _ = succeed db "deleteSpace" [("space", `String own)] in
  let%lwt () =
    refuse db "exportSpaceMeta" [("space", `String own)] (400, "SpaceNotFound")
  in
  (* one that was deleted here comes back *)
  let%lwt () =
    import_meta db ~auth:(scope ["create"; "update"]) (policy :: some_writers)
  in
  let%lwt json = get_policy db own in
  check_json "policy" list_policy json ;
  let%lwt members = get_members db own in
  check int "no members" 0 (List.length members) ;
  let%lwt writers = get_writers own in
  check int "writers" 2
    (List.length
       (List.filter
          (fun (writer : Store.writer) -> writer.state <> Removed)
          writers ) ) ;
  Lwt.return_unit

(* there and back again *)

(* these sort differently as dids and as the keys of records *)
let tricky_dids =
  [ "did:web:a.com"
  ; "did:web:a.com%3A1"
  ; "did:web:a.com%3A8080"
  ; "did:web:a.com-b.com"
  ; "did:web:a.com.b.com"
  ; "did:web:a.com0.com"
  ; "did:web:a.co"
  ; "did:web:z.com%3A80"
  ; "did:plc:a-b"
  ; "did:plc:a_b"
  ; "did:plc:ab"
  ; "did:plc:a.b"
  ; "did:example:a" ]

let random_dids count =
  tricky_dids
  @ List.init count (fun i ->
      match Random.int 3 with
      | 0 ->
          Printf.sprintf "did:plc:%d" i
      | 1 ->
          Printf.sprintf "did:web:%d.com%%3A%d" i (Random.int 5)
      | _ ->
          Printf.sprintf "did:web:%d.com" i )

let pick items = List.nth items (Random.int (List.length items))

let random_policy () =
  let flag = Random.bool in
  pick
    [ personal
    ; managed_policy [("publishPolicy", `Bool (flag ()))]
    ; full_policy ~public_read:(flag ()) ~public_write:(flag ())
        ~publish_policy:(flag ()) ~publish_members:(flag ()) ()
    ; full_policy ~publish_policy:(flag ()) ~publish_members:true
        ~allowed_apps:["https://app.example.com/client"; "https://b.example/"]
        () ]

let start_over db =
  let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
  create_account db did "space-owner"

let list_records_of ?did space =
  read_store ?did (fun conn ->
      Store.list_records conn (parsed space) ~with_data:true ~limit:100_000 )

let list_members_of space =
  read_store (fun conn ->
      Store.list_members conn (parsed space) ~limit:100_000 )

let check_round_trip db ~count =
  let policy = random_policy () in
  let parsed_policy = Space.Policy.of_yojson policy |> Result.get_ok in
  let%lwt space = create_with_policy db policy in
  let dids = random_dids count in
  let members =
    match parsed_policy with
    | Members _ ->
        List.filter_map
          (fun did ->
            if Random.bool () then
              Some
                ( did
                , ( {read= Random.bool (); write= Random.bool ()}
                    : Space.Policy.access ) )
            else None )
          dids
    | Personal | Managed _ ->
        []
  in
  let%lwt () =
    Space.Changes.transact ~did db (fun tx ->
        let%lwt () =
          if List.is_empty members then Lwt.return_unit
          else
            let%lwt {writes; _} =
              Space.Settings.put_members tx (parsed space) members
            in
            Store.apply_writes tx (parsed space) writes >|= ignore
        in
        Lwt_list.iter_s
          (fun did ->
            let data = Lthash.digest (Lthash.create ()) in
            let%lwt () =
              Store.put_writer tx (parsed space) ~did ~rev:(Mist.Tid.now ())
                ~data
            in
            if Random.int 5 = 0 then Store.remove_writers tx (parsed space) [did]
            else Lwt.return_unit )
          (List.filter (fun _ -> Random.bool ()) dids) )
  in
  let write space =
    let writes =
      List.init
        (1 + Random.int 30)
        (fun i : Store.write ->
          Create
            { collection=
                pick ["com.example.post"; "com.example.post.more"; "com.a.b"]
            ; rkey= Printf.sprintf "%d" i
            ; value=
                Mist.Lex.String_map.singleton "text"
                  (`String (String.make (Random.int 5000) 'a')) } )
    in
    Space.Changes.transact ~did db (fun tx ->
        Store.apply_writes tx (parsed space) writes >|= ignore )
  in
  let%lwt () = if Random.bool () then write space else Lwt.return_unit in
  let%lwt () = write lobby in
  let state () =
    let%lwt json = get_policy db space in
    let%lwt members = list_members_of space in
    let%lwt writers = get_writers space in
    let%lwt records = list_records_of space in
    let%lwt others = list_records_of lobby in
    Lwt.return
      ( Json.sort json
      , members
      , List.filter
          (fun (writer : Store.writer) ->
            writer.state <> Removed && writer.did <> did )
          writers
      , List.map
          (fun ({path; cid; data; _} : Store.record) -> (path, cid, data))
          (records @ others) )
  in
  let%lwt before = state () in
  let%lwt meta = export_meta db space in
  (* reading it is strict about the order *)
  let%lwt _, _, entries = read_meta meta in
  let%lwt repos =
    Lwt_list.filter_map_s
      (fun space ->
        match%lwt get_state space with
        | None ->
            Lwt.return_none
        | Some _ ->
            export_repo db space >|= Option.some )
      [space; lobby]
  in
  let%lwt () = start_over db in
  let%lwt () = import db "importSpaceMeta" meta in
  let%lwt again = export_meta db space in
  let%lwt _, _, entries_again = read_meta again in
  let without_own =
    List.filter (function
      | Meta_archive.Writer writer ->
          writer.did <> did
      | Member _ ->
          true )
  in
  check bool "exports what was imported" true
    (without_own entries = without_own entries_again) ;
  let%lwt () = Lwt_list.iter_s (import db "importRepo") repos in
  let%lwt after = state () in
  check bool "is the same" true (before = after) ;
  let%lwt () = start_over db in
  Lwt.return (String.length meta)

let test_round_trips db =
  let%lwt () =
    Lwt_list.iter_s
      (fun count -> check_round_trip db ~count >|= ignore)
      (List.init 25 Fun.id)
  in
  (* more than one page of everything *)
  let%lwt size = check_round_trip db ~count:4500 in
  check bool "is large" true (size > Util.Contents.chunk_size) ;
  Lwt.return_unit

(* blobs only come after the records that use them *)
let test_blobs db =
  let data = Bytes.of_string "what's in the file" in
  let cid = Cid.create Raw data in
  let with_blob =
    encode
      [ ( "file"
        , `Map
            (String_map.of_list
               [ ("$type", `String "blob")
               ; ("ref", `Link cid)
               ; ("mimeType", `String "text/plain")
               ; ("size", `Integer (Int64.of_int (Bytes.length data))) ] ) ) ]
  in
  let records =
    [("com.example.post/a", with_blob); ("com.example.post/b", with_blob)]
  in
  let%lwt archive = repo_archive records in
  let%lwt () = import db "importRepo" archive in
  let%lwt page = succeed db "listBlobs" (in_repo lobby []) in
  check (list string) "is known"
    [Cid.to_string cid]
    Json.Util.(to_list (member "cids" page) |> List.map to_string) ;
  let get_blob () =
    let%lwt response =
      request ~auth:me db "getBlob"
        ~query:(query_of (in_repo lobby [("cid", `String (Cid.to_string cid))]))
    in
    let%lwt body = Dream.body response in
    Lwt.return (Dream.status_to_int (Dream.status response), body)
  in
  let%lwt status, _ = get_blob () in
  check int "isn't there yet" 400 status ;
  let%lwt store = User_store.connect did in
  let%lwt _ =
    User_store.put_blob ~is_new_upload:false store cid "text/plain" data
  in
  let%lwt found = get_blob () in
  check (pair int string) "is there" (200, Bytes.to_string data) found ;
  (* still used once *)
  let%lwt archive = repo_archive [List.hd records] in
  let%lwt () = import db "importRepo" archive in
  let%lwt () = User_store.wait_for_tidying store in
  let%lwt found = get_blob () in
  check (pair int string) "is still there" (200, Bytes.to_string data) found ;
  let%lwt archive = repo_archive [("com.example.post/a", note "nothing")] in
  let%lwt () = import db "importRepo" archive in
  let%lwt () = User_store.wait_for_tidying store in
  let%lwt status, _ = get_blob () in
  check int "nobody can read it" 400 status ;
  let%lwt found = User_store.get_blob_metadata store cid in
  check bool "is gone" true (found = None) ;
  Lwt.return_unit

(* imports and exports that take a while *)

let port =
  let socket = Unix.socket PF_INET SOCK_STREAM 0 in
  Unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) ;
  let port =
    match Unix.getsockname socket with ADDR_INET (_, port) -> port | _ -> 0
  in
  Unix.close socket ; port

let connect () =
  let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
  (* only a little can be on its way to a client that isn't reading *)
  Lwt_unix.setsockopt_int socket SO_RCVBUF 32_768 ;
  let%lwt () =
    Lwt_unix.connect socket (ADDR_INET (Unix.inet_addr_loopback, port))
  in
  Lwt.return socket

let start_server () =
  Lwt.async (fun () ->
      Util.Http.serve ~interface:"127.0.0.1" ~port (fun req ->
          let name =
            Dream.target req |> Dream.split_target |> fst |> Filename.extension
            |> fun name -> String.sub name 1 (String.length name - 1)
          in
          let _, handler = List.assoc name handlers in
          handler ({req; db= Option.get !Data_store.pool} : Xrpc.init) ) ) ;
  Lwt_main.run
    (let rec wait () =
       try%lwt Lwt.bind (connect ()) Lwt_unix.close
       with Unix.Unix_error (ECONNREFUSED, _, _) ->
         let%lwt () = Lwt_unix.sleep 0.01 in
         wait ()
     in
     wait () )

let () =
  Random.self_init () ;
  start_server () ;
  let test name f = test_case name `Quick (with_db f) in
  run "space moves"
    [ ( "archives"
      , [ test "of spaces" test_read_meta] )
    ; ( "repos"
      , [test "import" test_import_repo] )
    ; ( "spaces"
      , [ test "import" test_import_meta
        ; test "refused" test_refused_meta
        ; test "round trips" test_round_trips
        ; test "blobs" test_blobs ] )
    ]
