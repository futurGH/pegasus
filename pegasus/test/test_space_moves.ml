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

(* reading archives of repos *)

let read_repo ?chunk_size archive =
  let%lwt commit, records = Archive.read (of_string ?chunk_size archive) in
  let%lwt records = Lwt_seq.to_list records in
  Lwt.return (commit, records)

let refuse_repo why archive =
  match%lwt read_repo archive with
  | _ ->
      fail ("accepted: " ^ why)
  | exception Star.Parse_error reason ->
      check bool (why ^ ": " ^ reason) true (String.length reason > 5) ;
      Lwt.return_unit

let records =
  [ ("com.example.like/a", note "one")
  ; ("com.example.post-more.x/a", note "two")
  ; ("com.example.post.more/a", note "three")
  ; ("com.example.post/A", note "four")
  ; ("com.example.post/a", note "one")
  ; ("com.example.post/a.b", encode []) ]

let test_read_repo _ =
  let%lwt archive = repo_archive records in
  let%lwt () =
    Lwt_list.iter_s
      (fun chunk_size ->
        let%lwt commit, read = read_repo ~chunk_size archive in
        check bool "commit" true
          ( commit
          = { ver= 1
            ; repo= did
            ; space= lobby
            ; rev= some_rev
            ; data= digest records } ) ;
        check bool "records" true
          ( List.map
              (fun ({path; data; _} : Store.imported_record) -> (path, data))
              read
          = records ) ;
        List.iter
          (fun ({cid; data; _} : Store.imported_record) ->
            check string "cid"
              (Cid.to_string (Cid.create Dcbor data))
              (Cid.to_string cid) )
          read ;
        Lwt.return_unit )
      [1; 7; max_int]
  in
  (* no part of it is an archive, and neither is one with something after it *)
  let%lwt () =
    Lwt_list.iter_s
      (fun length ->
        refuse_repo
          (Printf.sprintf "the first %d bytes" length)
          (String.sub archive 0 length) )
      (List.init (String.length archive) Fun.id)
  in
  let%lwt () = refuse_repo "more after the end" (archive ^ "\x00") in
  (* any changed bit is noticed, except for one that turns it into the archive of another
     repo or rev, which nothing in it could show *)
  let%lwt () =
    Lwt_list.iter_s
      (fun i ->
        let changed = Bytes.of_string archive in
        Bytes.set changed i
          (Char.chr
             (Char.code (Bytes.get changed i) lxor (1 lsl Random.int 8)) ) ;
        match%lwt read_repo (Bytes.to_string changed) with
        | commit, _ ->
            check bool
              (Printf.sprintf "changed at %d" i)
              true
              ( commit.data = digest records
              && ( commit.rev <> some_rev || commit.repo <> did
                 || commit.space <> lobby ) ) ;
            Lwt.return_unit
        | exception Star.Parse_error _ ->
            Lwt.return_unit )
      (List.init (String.length archive) Fun.id)
  in
  (* metadata *)
  let meta = repo_meta records in
  let%lwt () =
    Lwt_list.iter_s
      (fun (why, meta) ->
        let%lwt archive = star meta records in
        refuse_repo why archive )
      ( [ ("another type", replace "$type" (`String "atproto-space-meta") meta)
        ; ("a later version", replace "ver" (`Integer 2L) meta)
        ; ("version 0", replace "ver" (`Integer 0L) meta)
        ; ("a version that's text", replace "ver" (`String "1") meta)
        ; ("not a did", replace "repo" (`String "alice.example.com") meta)
        ; ( "a space that has a path"
          , replace "space" (`String (lobby ^ "/com.example.post")) meta )
        ; ("not a space", replace "space" (`String "at://") meta)
        ; ("not a rev", replace "rev" (`String "3kabcdefgh22") meta)
        ; ("a rev that's too late", replace "rev" (`String "zzzzzzzzzzzzz") meta)
        ; ("text as data", replace "data" (`String (String.make 32 'a')) meta)
        ; ("short data", replace "data" (`Bytes (Bytes.make 31 'a')) meta)
        ; ("other data", replace "data" (`Bytes some_data) meta)
        ; ("null", replace "rev" `Null meta) ]
      @ List.map
          (fun (name, _) -> ("no " ^ name, List.remove_assoc name meta))
          meta )
  in
  (* what isn't known about the metadata doesn't change what's in the archive *)
  let%lwt archive = star (("note", `String "hi") :: meta) records in
  let%lwt _, read = read_repo archive in
  check int "more metadata" (List.length records) (List.length read) ;
  (* records *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (why, records) ->
        let%lwt archive = repo_archive records in
        refuse_repo why archive )
      ( [ ( "in the wrong order"
          , [("com.example.post/b", note "a"); ("com.example.post/a", note "b")]
          )
        ; ( "twice"
          , [("com.example.post/a", note "a"); ("com.example.post/a", note "a")]
          )
        ; ( "not in the shortest form"
          , [("com.example.post/a", Bytes.of_string "\xb8\x00")] )
        ; ( "keys in the wrong order"
          , [("com.example.post/a", Bytes.of_string "\xa2\x62bb\x01\x61a\x01")]
          )
        ; ( "keys twice"
          , [("com.example.post/a", Bytes.of_string "\xa2\x61a\x01\x61a\x01")]
          )
        ; ( "more than one value"
          , [("com.example.post/a", Bytes.of_string "\xa0\xa0")] )
        ; ("nothing", [("com.example.post/a", Bytes.empty)])
        ; ("a list", [("com.example.post/a", Dag_cbor.encode (`Array [||]))])
        ; ("text", [("com.example.post/a", Dag_cbor.encode (`String "a"))])
        ; ( "a float"
          , [ ( "com.example.post/a"
              , Bytes.of_string "\xa1\x61a\xfb\x3f\xf8\x00\x00\x00\x00\x00\x00"
              ) ] )
        ; ( "an integer that's too large"
          , [ ( "com.example.post/a"
              , Bytes.of_string "\xa1\x61a\x1b\x00\x20\x00\x00\x00\x00\x00\x00"
              ) ] )
        ; ( "text that isn't utf-8"
          , [("com.example.post/a", Bytes.of_string "\xa1\x61a\x61\xff")] )
        ; ( "deeply nested"
          , [ ( "com.example.post/a"
              , Bytes.of_string
                  ("\xa1\x61a" ^ String.make 100_000 '\x81' ^ "\x80") ) ] ) ]
      @ List.map
          (fun path -> ("the path " ^ path, [(path, note "a")]))
          [ ""
          ; "/"
          ; "a"
          ; "com.example.post"
          ; "com.example.post/"
          ; "/a"
          ; "com.example.post/a/b"
          ; "com.example.post/."
          ; "com.example.post/.."
          ; "com.example.post/a b"
          ; "com.example.post/\xc3\xa4"
          ; "com.example/a"
          ; "com.example.po st/a"
          ; "com.example.post/" ^ String.make 513 'a' ] )
  in
  (* the largest that are possible *)
  let path = "com.example.post/" ^ String.make 512 'a' in
  let%lwt archive = repo_archive [(path, note (String.make 1_048_560 'a'))] in
  let%lwt _, read = read_repo archive in
  check int "large" 1 (List.length read) ;
  let%lwt archive = repo_archive [(path, note (String.make 1_048_576 'a'))] in
  let%lwt () = refuse_repo "too large" archive in
  let%lwt archive = repo_archive [] in
  let%lwt _, read = read_repo archive in
  check int "none" 0 (List.length read) ;
  Lwt.return_unit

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

let test_refused_repos db =
  let refuse_import ?auth ?why archive expected =
    refuse_import ?auth ?why db "importRepo" archive expected
  in
  let invalid = (400, "InvalidRepoFile") in
  let%lwt archive = repo_archive records in
  let%lwt _ = put db lobby "com.example.post/z" in
  let%lwt before = get_state lobby in
  let%lwt () = refuse_import "" invalid ~why:"nothing" in
  let%lwt () = refuse_import "{}" invalid ~why:"json" in
  let%lwt () =
    refuse_import
      (String.sub archive 0 (String.length archive - 1))
      invalid ~why:"cut off"
  in
  let%lwt () = refuse_import (archive ^ "a") invalid ~why:"more after it" in
  let%lwt other = repo_archive ~repo:other_did records in
  let%lwt () = refuse_import other (400, "RepoMismatch") in
  let%lwt () = refuse_import ~auth:Anonymous archive (401, "InvalidToken") in
  let%lwt () =
    refuse_import ~auth:(Website did) archive (401, "InvalidToken")
  in
  let%lwt () =
    refuse_import ~auth:(Session other_did) archive (400, "RepoMismatch")
  in
  (* an app needs all of it, and for any collection *)
  let scope ?(collection = "*") actions =
    App
      (Printf.sprintf "space:%s?authority=%s&collection=%s&%s" space_type forum
         collection
         (String.concat "&" (List.map (( ^ ) "action=") actions)) )
  in
  let all = ["read"; "create"; "update"; "delete"] in
  let refuse_apps =
    Lwt_list.iter_s (fun (why, auth) ->
        refuse_import ~auth ~why archive insufficient_scope )
  in
  let before_apps = used_points () in
  let%lwt () =
    refuse_apps
      ( [ ( "other scopes"
          , App "transition:generic repo:* account:repo?action=manage" )
        ; ("a collection", scope ~collection:"com.example.post" all) ]
      @ List.map
          (fun missing ->
            ( "without " ^ missing
            , scope (List.filter (fun action -> action <> missing) all) ) )
          all )
  in
  check int "nothing is left to import because of them" before_apps
    (used_points ()) ;
  let%lwt () =
    refuse_apps
      [ ( "another space"
        , App
            (Printf.sprintf
               "space:%s?authority=did:web:other.invalid&collection=*&action=read&action=create&action=update&action=delete"
               space_type ) ) ]
  in
  check int "counts, because it isn't known before" (before_apps + 1)
    (used_points ()) ;
  let%lwt () = refuse_import ~why:"no such space" "" invalid in
  let%lwt own_archive = repo_archive ~space:own records in
  let%lwt () = refuse_import own_archive (400, "SpaceNotFound") in
  let%lwt after = get_state lobby in
  check bool "nothing has changed" true (before = after) ;
  let%lwt () = import ~auth:(scope all) db "importRepo" archive in
  let%lwt _ = check_repo lobby ~records in
  (* a space that was deleted *)
  let%lwt space = create_space db "own" in
  check string "space" own space ;
  let%lwt () = import db "importRepo" own_archive in
  let%lwt _ = check_repo own ~records in
  let%lwt _ = succeed db "deleteSpace" [("space", `String own)] in
  refuse_import own_archive (400, "SpaceNotFound") ~why:"deleted"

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

(* whoever writes to a space decides what's in these, so they can't keep it from being
   moved *)
let test_strange_writers db =
  let ahead = rev_at 60 in
  let%lwt () =
    import_meta db
      [ policy_pair public_policy
      ; writer_pair ("did:plc:a", earlier, "3kabcdefgh224")
      ; writer_pair ("did:plc:b", ahead, "3kabcdefgh225")
      ; writer_pair ("did:plc:c", earlier, "3kabcdefgh226") ~data:Bytes.empty
      ; writer_pair
          ("did:plc:d", earlier, "3kabcdefgh227")
          ~data:(Bytes.make 33 'a') ]
  in
  match%lwt get_writers own with
  | [first; {state= Written {rev; data}; space_rev; _}] ->
      check string "one that's fine"
        (view_writer (written ("did:plc:a", earlier, "3kabcdefgh224")))
        (view_writer first) ;
      check bool "one from the future" true
        (rev < ahead && rev > rev_at (-1) && Bytes.equal data some_data) ;
      check string "keeps its spaceRev" "3kabcdefgh225" space_rev ;
      (* the revs of the others aren't used again *)
      let%lwt () =
        import_meta db
          [ policy_pair public_policy
          ; writer_pair ("did:plc:a", later, "3kabcdefgh223")
          ; writer_pair ("did:plc:c", earlier, ahead) ~data:Bytes.empty ]
      in
      let%lwt writers = get_writers own in
      let last_rev =
        List.fold_left
          (fun last ({space_rev; _} : Store.writer) ->
            check bool "new ones are later" true (space_rev > last) ;
            space_rev )
          ahead
          (List.sort
             (fun (a : Store.writer) (b : Store.writer) ->
               String.compare a.space_rev b.space_rev )
             writers )
      in
      (* and neither are the ones from here. it has the same rev, but it's not the same *)
      let data = Bytes.make 32 'b' in
      let%lwt () =
        import_meta db
          [ policy_pair public_policy
          ; writer_pair ("did:plc:a", later, "3kabcdefgh223") ~data ]
      in
      let%lwt writers = get_writers own in
      let {state; space_rev; _} : Store.writer =
        List.find (fun ({did; _} : Store.writer) -> did = "did:plc:a") writers
      in
      check bool "another repo" true (state = Written {rev= later; data}) ;
      check bool "is new" true (space_rev > last_rev) ;
      Lwt.return_unit
  | writers ->
      failf "%d writers" (List.length writers)

(* what apps are told about an import, which is only ever the last change. if there were
   more, it doesn't come after what they know, so they ask *)
let test_updates _ =
  let import writers =
    let%lwt store = User_store.connect did in
    Store.transact store (fun tx ->
        let%lwt _ =
          Space.Settings.import tx (parsed own) Personal ~members:Lwt_seq.empty
            ~writers:(Lwt_seq.of_list writers)
            ~latest_rev:
              (List.fold_left
                 (fun latest ({space_rev; _} : Store.imported_writer) ->
                   max latest (Some space_rev) )
                 None writers )
        in
        Lwt.return tx.updates )
  in
  let writer ?(rev = earlier) did space_rev : Store.imported_writer =
    {did; repo_rev= rev; data= some_data; space_rev}
  in
  let check_updates what writers expected =
    let%lwt updates = import writers in
    check
      (list (pair string (option string)))
      what expected
      (List.map
         (fun ({writer= {did; _}; previous; _} : Store.update) ->
           (did, previous) )
         updates ) ;
    Lwt.return_unit
  in
  let get_rev () =
    read_store (fun conn -> Store.get_space_rev conn (parsed own))
  in
  let a = writer "did:plc:a" "3kabcdefgh224" in
  let b = writer "did:plc:b" "3kabcdefgh223" in
  let%lwt () = check_updates "nobody" [] [] in
  let%lwt () = check_updates "one" [a] [("did:plc:a", None)] in
  let%lwt () = check_updates "the same" [a] [] in
  let%lwt () =
    check_updates "both, one of them again" [a; b]
      [("did:plc:b", Some a.space_rev)]
  in
  let%lwt () = check_updates "nothing new" [a; b] [] in
  let%lwt before = get_rev () in
  let%lwt () =
    let%lwt updates =
      import [{a with repo_rev= later}; {b with repo_rev= later}]
    in
    ( match updates with
    | [{writer= {did; space_rev; _}; previous= Some previous; _}] ->
        check string "the last one" "did:plc:b" did ;
        check bool "there was another one before it" true
          (Some previous > before && previous < space_rev)
    | _ ->
        fail "not once" ) ;
    Lwt.return_unit
  in
  let%lwt before = get_rev () in
  check_updates "the newer ones stay, one is gone" [a] [("did:plc:b", before)]

(* apps go on from the last rev that they know, from here or from the other server. in the
   end, all of them have to know the same *)
let test_apps_go_on _ =
  let%lwt store = User_store.connect did in
  let writers = List.init 4 (Printf.sprintf "did:plc:writer%d") in
  let tid ms = Mist.Tid.of_timestamp_ms ~clockid:0 (Int64.of_int ms) in
  let round i =
    let space = parsed (uri (Printf.sprintf "space%d" i)) in
    (* the other server's clock doesn't have to be right *)
    let started = Util.Time.(now_ms () + ((Random.int 3 - 1) * minute)) in
    let writes = ref 0 in
    (* the writers on the other server, and what each app knows *)
    let there : Store.imported_writer list ref = ref [] in
    let apps = ref [] in
    let list_here ?cursor () =
      read_store (fun conn -> Store.list_writers ?cursor conn space ~limit:100)
    in
    let update known (writer : Store.writer) =
      let others = List.remove_assoc writer.did known in
      match writer.state with
      | Written {rev; data} ->
          (writer.did, (rev, data)) :: others
      | Removed ->
          others
    in
    let note_here () =
      let%lwt found = list_here () in
      let rev =
        List.fold_left
          (fun rev ({space_rev; _} : Store.writer) -> max rev space_rev)
          "" found
      in
      apps := (rev, List.fold_left update [] found) :: !apps ;
      Lwt.return_unit
    in
    let write ~is_there ~is_here =
      incr writes ;
      let did = List.nth writers (Random.int (List.length writers)) in
      let repo_rev = tid (1_000_000 + !writes) in
      let data = Bytes.make 32 (Char.chr !writes) in
      if is_there then (
        let writer : Store.imported_writer =
          {did; repo_rev; data; space_rev= tid (started + !writes)}
        in
        there :=
          writer
          :: List.filter
               (fun (other : Store.imported_writer) -> other.did <> did)
               !there ;
        apps :=
          ( writer.space_rev
          , List.map
              (fun ({did; repo_rev; data; _} : Store.imported_writer) ->
                (did, (repo_rev, data)) )
              !there )
          :: !apps ) ;
      if is_here then
        let%lwt () =
          Store.transact store (fun tx ->
              Store.put_writer tx space ~did ~rev:repo_rev ~data )
        in
        note_here ()
      else Lwt.return_unit
    in
    let import () =
      let sorted =
        List.sort
          (fun (a : Store.imported_writer) (b : Store.imported_writer) ->
            compare a.did b.did )
          !there
      in
      let%lwt () =
        Store.transact store (fun tx ->
            let%lwt _ =
              Space.Settings.import tx space Personal ~members:Lwt_seq.empty
                ~writers:(Lwt_seq.of_list sorted)
                ~latest_rev:
                  (List.fold_left
                     (fun rev ({space_rev; _} : Store.imported_writer) ->
                       max rev (Some space_rev) )
                     None sorted )
            in
            Lwt.return_unit )
      in
      let%lwt () = note_here () in
      let expected = List.sort compare (snd (List.hd !apps)) in
      List.iter
        (fun ({did; repo_rev; _} : Store.imported_writer) ->
          check bool "has the newest state" true
            (fst (List.assoc did expected) >= repo_rev) )
        sorted ;
      Lwt_list.iter_s
        (fun (cursor, known) ->
          let%lwt news = list_here ~cursor () in
          check bool "an app knows everything" true
            (List.sort compare (List.fold_left update known news) = expected) ;
          Lwt.return_unit )
        !apps
    in
    let%lwt () = import () in
    let rec go steps =
      if steps = 0 then import ()
      else
        let%lwt () =
          match Random.int 6 with
          | 0 | 1 ->
              write ~is_there:true ~is_here:false
          | 2 ->
              write ~is_there:false ~is_here:true
          | 3 | 4 ->
              write ~is_there:true ~is_here:true
          | _ ->
              import ()
        in
        go (steps - 1)
    in
    go (Random.int 15)
  in
  Lwt_list.iter_s round (List.init 150 Fun.id)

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

(* accounts that aren't active yet *)

let query db sql =
  Util.Sqlite.use_pool db (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.collect_list
        Caqti_request.Infix.(Caqti_type.(unit ->* string) ~oneshot:true sql)
        () )

let execute db sql =
  Util.Sqlite.use_pool db (fun conn -> Migrations.execute_raw conn sql)

let check_notices what db expected =
  let%lwt notices =
    query db
      "SELECT did || ' ' || kind || ' ' || space FROM space_notice ORDER BY \
       space"
  in
  check (list string) what
    (List.map (fun space -> did ^ " repo " ^ space) expected)
    notices ;
  Lwt.return_unit

let check_kem_request what db expected =
  (* it's requested in the background *)
  let%lwt () = Lwt_unix.sleep 0.05 in
  let%lwt request = get_kem_request db in
  check bool what expected (request <> None) ;
  Lwt.return_unit

(* the accounts of these tests don't have a public repo, which they'd need otherwise *)
let activate ?(is_confirmed = false) db =
  Api.Server.ActivateAccount.activate_if ~is_confirmed ~did db
    ~prepare:Lwt.return_ok
  >|= Result.get_ok

let test_inactive db =
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () =
    import_meta db
      [ policy_pair list_policy
      ; List.hd some_members
      ; writer_pair (did, later, later) ]
  in
  let lounge = uri ~authority:other_did "lounge" in
  let%lwt () =
    Lwt_list.iter_s
      (fun space ->
        Lwt.bind (repo_archive ~space records) (import db "importRepo") )
      [own; lobby; lounge]
  in
  let others = List.sort compare [lobby; lounge] in
  (* an account that's known here could've been deactivated for a while, and others
     could still have its old repo *)
  let%lwt () = check_notices "after the import" db others in
  let%lwt () = check_kem_request "it can't be published yet" db false in
  let%lwt () = execute db "DELETE FROM space_notice" in
  (* it can check that everything is here, or take it somewhere else *)
  let%lwt archive = export_repo db own in
  let%lwt _, read = read_repo archive in
  check int "own records" (List.length records) (List.length read) ;
  let%lwt archive = export_meta db own in
  let%lwt _, _, entries = read_meta archive in
  check int "own entries" 2 (List.length entries) ;
  let%lwt members = get_members db own in
  check int "members" 1 (List.length members) ;
  let%lwt () =
    refuse db "putRecord"
      (at own "com.example.post/a" [("record", record "a")])
      (400, "AccountDeactivated")
  in
  let%lwt () =
    refuse db "getDelegationToken"
      [("space", `String lobby)]
      (400, "AccountDeactivated")
  in
  (* if it can't be activated, nobody is told *)
  let%lwt () =
    execute db
      "CREATE TRIGGER full_disk BEFORE INSERT ON firehose BEGIN SELECT \
       RAISE(ABORT, 'disk full'); END"
  in
  let%lwt activated =
    try%lwt activate db >|= Fun.const true with _ -> Lwt.return_false
  in
  check bool "can't be activated" false activated ;
  let%lwt () = execute db "DROP TRIGGER full_disk" in
  let%lwt () = check_notices "after failing" db [] in
  let%lwt () = check_kem_request "after failing" db false in
  let%lwt () = activate db in
  let%lwt () = check_notices "after activating" db others in
  let%lwt () = check_kem_request "after activating" db true in
  let%lwt () = execute db "DELETE FROM space_notice" in
  let%lwt () = activate db in
  let%lwt () = check_notices "is active already" db [] in
  (* the button on the account page doesn't check where the account is, so others may not
     have believed it. a tool that has moved the account does this later *)
  let%lwt () = activate ~is_confirmed:true db in
  let%lwt () = check_notices "its identity has moved here now" db others in
  let%lwt () = execute db "DELETE FROM space_notice" in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = activate db in
  check_notices "is active again" db others

(* an active account can import something too, which is announced like any change *)
let test_active db =
  let%lwt archive = repo_archive records in
  let%lwt () = import db "importRepo" archive in
  let%lwt () = check_notices "after the import" db [lobby] in
  check_kem_request "is published" db true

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

let rec write_all socket text start =
  let length = String.length text - start in
  if length = 0 then Lwt.return_unit
  else
    let%lwt written = Lwt_unix.write_string socket text start length in
    write_all socket text (start + written)

(* an upload that's sent in pieces *)
let start_upload ?(auth = me) ?length name =
  let%lwt socket = connect () in
  let headers =
    auth_headers auth ~method_:`POST ~target:("/xrpc/com.atproto.space." ^ name)
    @ [ ("Host", "localhost")
      ; ("Content-Type", Archive.content_type)
      ; ( match length with
        | Some length ->
            ("Content-Length", string_of_int length)
        | None ->
            ("Transfer-Encoding", "chunked") ) ]
  in
  let head =
    Printf.sprintf "POST /xrpc/com.atproto.space.%s HTTP/1.1\r\n%s\r\n" name
      (String.concat ""
         (List.map (fun (k, v) -> Printf.sprintf "%s: %s\r\n" k v) headers) )
  in
  let%lwt () = write_all socket head 0 in
  Lwt.return socket

let send_chunk socket text =
  write_all socket (Printf.sprintf "%x\r\n%s\r\n" (String.length text) text) 0

let finish socket = write_all socket "0\r\n\r\n" 0

(* the status and the body, for responses that aren't in chunks *)
let read_response socket =
  let input =
    Lwt_io.of_fd ~mode:Lwt_io.input ~close:(fun () -> Lwt.return_unit) socket
  in
  let%lwt line = Lwt_io.read_line input in
  let rec skip length =
    match%lwt Lwt_io.read_line input with
    | "" ->
        Lwt.return length
    | line -> (
      match String.split_on_char ':' (String.lowercase_ascii line) with
      | ["content-length"; value] ->
          skip (int_of_string (String.trim value))
      | _ ->
          skip length )
  in
  let%lwt length = skip 0 in
  let body = Bytes.create length in
  let%lwt () = Lwt_io.read_into_exactly input body 0 length in
  let%lwt () = Lwt_unix.close socket in
  Lwt.return
    ( int_of_string (List.nth (String.split_on_char ' ' line) 1)
    , Bytes.to_string body )

let check_response what socket (expected_status, expected_error) =
  let%lwt status, body =
    Lwt_unix.with_timeout 10. (fun () -> read_response socket)
  in
  check (pair int string) what
    (expected_status, expected_error)
    (status, if body = "" then "" else text "error" (parse body)) ;
  Lwt.return_unit

let open_files () = Array.length (Sys.readdir "/dev/fd")

let rec eventually ?(tries = 200) what f =
  if f () then Lwt.return_unit
  else if tries = 0 then fail (what ())
  else
    let%lwt () = Lwt_unix.sleep 0.02 in
    eventually ~tries:(tries - 1) what f

(* there can be one more connection to the database than before *)
let nothing_left ~files () =
  let%lwt () =
    eventually
      (fun () -> "archives are left")
      (fun () -> Hashtbl.length Spool.counts = 0)
  in
  check bool "nothing in the folder" false
    (Array.exists
       (String.starts_with ~prefix:".archive-")
       (Sys.readdir Util.Constants.data_dir) ) ;
  eventually
    (fun () -> Printf.sprintf "%d files instead of %d" (open_files ()) files)
    (fun () -> open_files () <= files + 2)

let with_ref ref value f =
  let before = !ref in
  ref := value ;
  Lwt.finalize f (fun () ->
      ref := before ;
      Lwt.return_unit )

let half text = String.sub text 0 (String.length text / 2)

let other_half text =
  let start = String.length text / 2 in
  String.sub text start (String.length text - start)

(* while the archive is on its way *)
let test_changes_meanwhile db =
  let files = open_files () in
  let%lwt archive = repo_archive records in
  let during ?(name = "importRepo") ?(archive = archive) f expected =
    let%lwt socket = start_upload name in
    let%lwt () = send_chunk socket (half archive) in
    let%lwt () =
      eventually (fun () -> "isn't there") (fun () -> Spool.count did = 1)
    in
    let%lwt () = f () in
    let%lwt () = send_chunk socket (other_half archive) in
    let%lwt () = finish socket in
    let%lwt () = check_response "the import" socket expected in
    nothing_left ~files ()
  in
  let%lwt () =
    during (fun () -> Data_store.deactivate_actor did db) (200, "")
  in
  let%lwt _ = check_repo lobby ~records in
  let%lwt () = during (fun () -> activate db) (200, "") in
  let%lwt () =
    during
      (fun () ->
        let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
        Lwt.return_unit )
      (400, "RepoNotFound")
  in
  check bool "stays gone" false
    (Sys.file_exists (Util.Constants.user_db_filepath did)) ;
  let%lwt () = create_account db did "space-owner" in
  let%lwt () = during (fun () -> start_over db) (400, "RepoNotFound") in
  let%lwt state = get_state lobby in
  check bool "nothing for the new account" true (state = None) ;
  (* everyone is signed out *)
  let%lwt member =
    meta_archive own
      [policy_pair list_policy; member_pair ("did:plc:someone", true, true)]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun change ->
        let%lwt () = during change (400, "ExpiredToken") in
        during ~name:"importSpaceMeta" ~archive:member change
          (400, "ExpiredToken") )
      [ (fun () -> Data_store.update_password ~did ~password:"new" db)
      ; (fun () -> Data_store.end_sessions ~did db) ]
  in
  let%lwt state = get_state lobby in
  check bool "nothing after they were signed out" true (state = None) ;
  let%lwt members = list_members_of own in
  check int "nobody after they were signed out" 0 (List.length members) ;
  (* its own space *)
  let%lwt space = create_space db "own" in
  let%lwt archive = repo_archive ~space records in
  let%lwt socket = start_upload "importRepo" in
  let%lwt () = send_chunk socket (half archive) in
  let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
  let%lwt () = send_chunk socket (other_half archive) in
  let%lwt () = finish socket in
  check_response "a deleted space" socket (400, "SpaceNotFound")

(* a large export is sent from a file, so that nothing else has to wait *)
let test_slow_readers db =
  let files = open_files () in
  (* more than what can be on its way to someone who isn't reading *)
  let dids = List.init 60_000 (Printf.sprintf "did:plc:%06d") in
  let%lwt () =
    import_meta db
      ( policy_pair list_policy
      :: List.map (fun did -> member_pair (did, true, true)) dids )
  in
  let start () =
    let%lwt socket = connect () in
    let target =
      "/xrpc/com.atproto.space.exportSpaceMeta?space=" ^ Uri.pct_encode own
    in
    let%lwt () =
      write_all socket
        (Printf.sprintf
           "GET %s HTTP/1.1\r\n\
            Host: localhost\r\n\
            Authorization: Bearer %s\r\n\
            \r\n"
           target
           (fst (Jwt.generate_jwt did)) )
        0
    in
    let%lwt () =
      eventually (fun () -> "isn't there") (fun () -> Spool.count did = 1)
    in
    Lwt.return socket
  in
  (* an account's other requests aren't held up *)
  let%lwt socket = start () in
  let%lwt () = import_meta db [policy_pair list_policy] in
  let%lwt () = Lwt_unix.close socket in
  let%lwt () = nothing_left ~files () in
  let%lwt () =
    import_meta db
      ( policy_pair list_policy
      :: List.map (fun did -> member_pair (did, true, true)) dids )
  in
  let%lwt () =
    with_ref Archive.max_stall 0.3 (fun () ->
        let%lwt socket = start () in
        let%lwt () = nothing_left ~files:(files + 2) () in
        (* the response ends in the middle, so the reader can tell *)
        let received = Buffer.create 1_000_000 in
        let chunk = Bytes.create 65_536 in
        let rec read () =
          match%lwt Lwt_unix.read socket chunk 0 65_536 with
          | 0 ->
              Lwt.return_unit
          | exception Unix.Unix_error (ECONNRESET, _, _) ->
              Lwt.return_unit
          | n ->
              Buffer.add_subbytes received chunk 0 n ;
              read ()
        in
        let%lwt () = Lwt_unix.with_timeout 5. read in
        check bool "looks complete" false
          (String.ends_with (Buffer.contents received) ~suffix:"0\r\n\r\n") ;
        Lwt_unix.close socket )
  in
  let%lwt archive = export_meta db own in
  let%lwt _, _, entries = read_meta archive in
  check int "all of them" (List.length dids) (List.length entries) ;
  nothing_left ~files ()

let () =
  Random.self_init () ;
  start_server () ;
  let test name f = test_case name `Quick (with_db f) in
  run "space moves"
    [ ( "archives"
      , [test "of repos" test_read_repo; test "of spaces" test_read_meta] )
    ; ( "repos"
      , [test "import" test_import_repo; test "refused" test_refused_repos] )
    ; ( "spaces"
      , [ test "import" test_import_meta
        ; test "strange writers" test_strange_writers
        ; test "updates" test_updates
        ; test "apps go on" test_apps_go_on
        ; test "refused" test_refused_meta
        ; test "round trips" test_round_trips
        ; test "blobs" test_blobs ] )
    ; ("accounts", [test "inactive" test_inactive; test "active" test_active])
    ; ( "transfers"
      , [ test "changes meanwhile" test_changes_meanwhile
        ; test "slow readers" test_slow_readers ] ) ]
