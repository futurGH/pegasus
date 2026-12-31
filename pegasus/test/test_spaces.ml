open Alcotest
open Pegasus
open Lwt.Infix
open Space_requests

let test_manage db =
  let%lwt space = create_space db "general" in
  check string "its address" (uri "general") space ;
  let%lwt found = succeed db "getSpace" [("space", `String space)] in
  check string "what it's like"
    (Json.to_string (`Assoc [("space", `String space); ("policy", personal)]))
    (Json.to_string found) ;
  let%lwt () =
    refuse db "createSpace"
      [ ("spaceType", `String space_type)
      ; ("skey", `String "general")
      ; ("policy", personal) ]
      (400, "SpaceAlreadyExists")
  in
  let%lwt named =
    succeed db "createSpace"
      [("spaceType", `String space_type); ("policy", personal)]
    >|= text "space"
  in
  ( match Util.Space_uri.parse_space named with
  | Some {authority; space_type= t; skey} ->
      check string "its authority" did authority ;
      check string "its type" space_type t ;
      check bool "has a new key" true (Mist.Tid.is_valid skey)
  | None ->
      failf "invalid address: %s" named ) ;
  let%lwt () = put db space "com.example.post/a" >|= ignore in
  let%lwt body =
    succeed db "updateSpace" [("space", `String space); ("policy", personal)]
  in
  check bool "nothing to say" true (body = `Null) ;
  let%lwt () = check_paths db space ["com.example.post/a"] in
  let%lwt () =
    Lwt_list.iter_s
      (fun () ->
        let%lwt body = succeed db "deleteSpace" [("space", `String space)] in
        check bool "nothing to say" true (body = `Null) ;
        Lwt.return_unit )
      [(); ()]
  in
  let not_found = (400, "SpaceNotFound") in
  let%lwt () = refuse db "getSpace" [("space", `String space)] not_found in
  let%lwt () =
    refuse db "updateSpace"
      [("space", `String space); ("policy", personal)]
      not_found
  in
  let%lwt () =
    refuse db "createRecord"
      (in_repo space
         [ ("collection", `String "com.example.post")
         ; ("record", record "too late") ] )
      not_found
  in
  let%lwt () = check_paths db space [] in
  let never = [("space", `String (uri "never"))] in
  let%lwt () = refuse db "getSpace" never not_found in
  let%lwt () = refuse db "deleteSpace" never not_found in
  (* it can be created again, but nothing comes back *)
  let%lwt _ = create_space db "general" in
  check_paths db space []

let test_records db =
  let%lwt own = create_space db "own" in
  Lwt_list.iter_s
    (fun space ->
      let post = "com.example.post" in
      let%lwt created =
        succeed db "createRecord"
          (in_repo space
             [("collection", `String post); ("record", record "first")] )
      in
      let created_uri = text "uri" created in
      let rkey =
        match Util.Space_uri.parse_record created_uri with
        | Some {space= s; author; collection; rkey} ->
            check string "in the space" space (Util.Space_uri.space_to_string s) ;
            check string "by the account" did author ;
            check string "in the collection" post collection ;
            check bool "has a new key" true (Mist.Tid.is_valid rkey) ;
            rkey
        | None ->
            failf "invalid address: %s" created_uri
      in
      check string "not checked" "unknown" (text "validationStatus" created) ;
      let%lwt found =
        succeed db "getRecord" (at space (post ^ "/" ^ rkey) [])
      in
      let expected =
        `Assoc [("$type", `String post); ("text", `String "first")]
      in
      check string "same address" created_uri (text "uri" found) ;
      check string "same cid" (text "cid" created) (text "cid" found) ;
      check bool "same value" true (Json.equal expected (member "value" found)) ;
      check string "its cid"
        (Cid.to_string (Cid.create Dcbor (Dag_cbor.encode_yojson expected)))
        (text "cid" found) ;
      let path = post ^ "/named" in
      let%lwt () =
        succeed db "createRecord"
          (at space path [("record", record "a"); ("validate", `Bool false)])
        >|= fun body ->
        check bool "nothing about validation" true
          (List.sort compare (Json.Util.keys body) = ["cid"; "uri"])
      in
      let%lwt () =
        refuse db "createRecord"
          (at space path [("record", record "b")])
          (400, "RecordAlreadyExists")
      in
      let%lwt () = get_text db space path >|= check string "unchanged" "a" in
      let%lwt () = put db space path ~value:(record "b") >|= ignore in
      let%lwt () = get_text db space path >|= check string "updated" "b" in
      let%lwt () = put db space (post ^ "/new") >|= ignore in
      let%lwt () =
        Lwt_list.iter_s
          (fun () ->
            let%lwt body = succeed db "deleteRecord" (at space path []) in
            check string "an empty object" "{}" (Json.to_string body) ;
            Lwt.return_unit )
          [(); ()]
      in
      let%lwt () =
        refuse db "getRecord" (at space path []) (400, "RecordNotFound")
      in
      check_paths db space [post ^ "/new"; post ^ "/" ^ rkey] )
    [own; foreign]

let test_apply_writes db =
  let space = foreign in
  let%lwt body = succeed db "applyWrites" (in_repo space (apply [])) in
  check string "nothing to do" {|{"results":[]}|} (Json.to_string body) ;
  let%lwt () = put db space "com.example.post/old" >|= ignore in
  let%lwt body =
    succeed db "applyWrites"
      (in_repo space
         (apply
            [ create_ "com.example.post/"
            ; update_ "com.example.post/old" ~text:"changed"
            ; delete_ "com.example.post/old"
            ; create_ "com.example.like/a"
            ; create_ "com.example.post/" ] ) )
  in
  let results = Json.Util.(to_list (member "results" body)) in
  check (list string) "in the same order"
    [ "createResult"
    ; "updateResult"
    ; "deleteResult"
    ; "createResult"
    ; "createResult" ]
    (List.map
       (fun result ->
         Scanf.sscanf (text "$type" result) "com.atproto.space.applyWrites#%s"
           Fun.id )
       results ) ;
  check string "nothing about what was deleted"
    {|{"$type":"com.atproto.space.applyWrites#deleteResult"}|}
    (Json.to_string (List.nth results 2)) ;
  check string "the address"
    (space ^ "/" ^ did ^ "/com.example.like/a")
    (text "uri" (List.nth results 3)) ;
  check string "not checked" "unknown"
    (text "validationStatus" (List.nth results 3)) ;
  let%lwt before = list_records db space in
  check int "records" 3 (List.length (paths before)) ;
  (* all or nothing *)
  let too_large = String.make Star.max_value_length 'a' in
  let%lwt () =
    Lwt_list.iter_s
      (fun (last, expected) ->
        refuse db "applyWrites"
          (in_repo space (apply [create_ "com.example.post/b"; last]))
          expected )
      [ (create_ "com.example.like/a", (400, "RecordAlreadyExists"))
      ; (create_ "com.example.post/b", (400, "RecordAlreadyExists"))
      ; (update_ "com.example.like/b", (400, "RecordNotFound"))
      ; (delete_ "com.example.like/b", (400, "RecordNotFound"))
      ; (create_ "com.example.post/c" ~text:too_large, invalid)
      ; (create_ "com.example.post/..", invalid)
      ; (create_ "post/a", invalid)
      ; (write "update" "com.example.post/" [("value", record "a")], invalid)
      ; (write "create" "com.example.post/c" [], invalid)
      ; (write "create" "com.example.post/c" [("value", `Null)], invalid)
      ; (write "replace" "com.example.post/c" [("value", record "a")], invalid)
      ; (`Null, invalid)
      ; (`Assoc [], invalid) ]
  in
  let%lwt after = list_records db space in
  check string "nothing changed" (Json.to_string before) (Json.to_string after) ;
  let creates count = List.init count (fun _ -> create_ "com.example.many/") in
  let%lwt () =
    refuse db "applyWrites" (in_repo space (apply (creates 201))) invalid
  in
  let%lwt body =
    succeed db "applyWrites" (in_repo space (apply (creates 200)))
  in
  let uris =
    List.map (text "uri") Json.Util.(to_list (member "results" body))
  in
  check bool "keys are in the order of the writes" true
    (List.sort_uniq String.compare uris = uris) ;
  check int "all of them" 200 (List.length uris) ;
  Lwt.return_unit

let test_own_repo_only db =
  let%lwt space = create_space db "own" in
  let%lwt () = put db space "com.example.post/a" >|= ignore in
  let path = "com.example.post/a" in
  let value = [("record", record "a")] in
  let%lwt () =
    Lwt_list.iter_s
      (fun (auth, repo) ->
        let%lwt () =
          Lwt_list.iter_s
            (fun (name, fields) ->
              refuse db name fields (403, "Forbidden") ~auth )
            [ ("createRecord", at ~repo space path value)
            ; ("putRecord", at ~repo space path value)
            ; ("deleteRecord", at ~repo space path [])
            ; ("applyWrites", in_repo ~repo space (apply [delete_ path]))
            ; ("clearRecords", in_repo ~repo space []) ]
        in
        Lwt_list.iter_s
          (fun (name, fields) ->
            refuse db name fields (400, "RepoNotFound") ~auth )
          [ ("getRecord", at ~repo space path [])
          ; ("listRecords", in_repo ~repo space [])
          ; ("getBlob", in_repo ~repo space [("cid", `String no_blob)])
          ; ("listBlobs", in_repo ~repo space []) ] )
      [ (Session other_did, did)
      ; (me, other_did)
      ; (App "space:*?authority=*&collection=*&manage=delete", other_did)
      ; (me, "did:plc:nobody") ]
  in
  let not_authorized = (400, "NotAuthorized") in
  let%lwt () =
    Lwt_list.iter_s
      (fun (auth, space) ->
        let%lwt () =
          refuse db "getSpace" [("space", `String space)] not_authorized ~auth
        in
        let%lwt () =
          refuse db "updateSpace"
            [("space", `String space); ("policy", personal)]
            not_authorized ~auth
        in
        let%lwt () =
          refuse db "removeWriter" (in_repo space []) not_authorized ~auth
        in
        refuse db "deleteSpace" [("space", `String space)] not_authorized ~auth )
      [ (Session other_did, space)
      ; (Session other_did, uri "never")
      ; (me, foreign)
      ; ( App "space:*?authority=*&action=read_self&manage=update&manage=delete"
        , foreign ) ]
  in
  (* everyone has their own repo *)
  let auth = Session other_did in
  let%lwt () =
    succeed ~auth db "putRecord"
      (at ~repo:other_did space path [("record", record "theirs")])
    >|= ignore
  in
  let%lwt () = get_text db space path >|= check string "mine" "hi" in
  succeed ~auth db "getRecord" (at ~repo:other_did space path [])
  >|= fun json ->
  check string "theirs" "theirs" (text "text" (member "value" json))

let test_authentication db =
  let%lwt space = create_space db "own" in
  let bearer token = Headers [("Authorization", "Bearer " ^ token)] in
  let access, refresh = Jwt.generate_jwt did in
  let service =
    Jwt.generate_service_jwt ~did ~aud:Env.did ~lxm:"com.atproto.space.getSpace"
      ~signing_key:Env.jwt_key
  in
  let basic =
    Headers
      [ ( "Authorization"
        , "Basic " ^ Base64.encode_string ("admin:" ^ Env.admin_password) ) ]
  in
  let path = "com.example.post/a" and written = "com.example.post/written" in
  let%lwt () =
    succeed db "createRecord" (at space written [("record", record "hi")])
    >|= ignore
  in
  let requests =
    [ ("putMembers", [("space", `String space); ("members", `List [])])
    ; ("removeMembers", [("space", `String space); ("dids", `List [])])
    ; ("listMembers", [("space", `String space)])
    ; ("createSpace", [("spaceType", `String space_type); ("policy", personal)])
    ; ("updateSpace", [("space", `String space); ("policy", personal)])
    ; ("deleteSpace", [("space", `String space)])
    ; ("getSpace", [("space", `String space)])
    ; ("listSpaces", [])
    ; ("createRecord", at space path [("record", record "a")])
    ; ("putRecord", at space path [("record", record "a")])
    ; ("deleteRecord", at space written [])
    ; ("applyWrites", in_repo space (apply [create_ path]))
    ; ("clearRecords", in_repo space [])
    ; ("getRecord", at space written [])
    ; ("listRecords", in_repo space [])
    ; ( "getBlob"
      , in_repo space
          [ ( "cid"
            , `String (Cid.to_string (Cid.create Raw (Bytes.of_string "a"))) )
          ] )
    ; ("listBlobs", in_repo space [])
    ; ("getLatestCommit", in_repo space [])
    ; ("listRepoOps", in_repo space [])
    ; ("getRepo", in_repo space [])
    ; ("exportSpaceMeta", [("space", `String space)])
    ; ("getDelegationToken", [("space", `String space)])
    ; ("removeWriter", in_repo space []) ]
  in
  (* it's only known what they're about once there's an archive, see
     test_space_moves.ml *)
  let imports = ["importRepo"; "importSpaceMeta"] in
  let for_others =
    [ "authorizeSpaceSync"
    ; "listWriters"
    ; "notifyRepoUpdate"
    ; "notifyCredentialsRevoked" ]
  in
  check (list string) "every method"
    (List.filter
       (fun name -> not (List.mem name (for_others @ imports)))
       (List.map fst handlers) )
    (List.map fst requests) ;
  let check_status what auth (name, fields) expected =
    let%lwt response = send ~auth db name fields in
    check int
      (name ^ " with " ^ what)
      expected
      (Dream.status_to_int (Dream.status response)) ;
    (* archives have to be read to the end *)
    Lwt.map ignore (Dream.body response)
  in
  let refuse_all what auth expected_status =
    Lwt_list.iter_s
      (fun request -> check_status what auth request expected_status)
      requests
  in
  let%lwt () = refuse_all "nothing" Anonymous 401 in
  let%lwt () = refuse_all "the website" (Website did) 401 in
  let%lwt () = refuse_all "the admin password" basic 401 in
  let%lwt () = refuse_all "a refresh token" (bearer refresh) 400 in
  let%lwt () = refuse_all "a service token" (bearer service) 400 in
  let%lwt () = refuse_all "garbage" (bearer "a.b.c") 400 in
  let%lwt () =
    refuse_all "an app without access"
      (App "transition:generic transition:chat.bsky repo:* blob:*/*") 401
  in
  let%lwt () = Data_store.deactivate_actor did db in
  (* it can still read what it has, to take that somewhere else *)
  let%lwt () =
    Lwt_list.iter_s
      (fun ((name, _) as request) ->
        check_status "a deactivated account" (bearer access) request
          ( match name with
          | "getSpace"
          | "listSpaces"
          | "getRecord"
          | "listRecords"
          | "listBlobs"
          | "listRepoOps"
          | "getLatestCommit"
          | "getRepo"
          | "exportSpaceMeta" ->
              200
          | _ ->
              400 ) )
      requests
  in
  let%lwt () =
    refuse db "createSpace"
      (List.assoc "createSpace" requests)
      (400, "AccountDeactivated")
  in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt () = check_paths db space [written] in
  succeed db "getSpace" [("space", `String space)] >|= ignore

let test_manage_scopes db =
  let create skey =
    ("spaceType", `String space_type)
    :: ("policy", personal)
    :: Option.fold skey ~none:[] ~some:(fun skey -> [("skey", `String skey)])
  in
  let app = Printf.sprintf "space:com.example.forum?authority=%s%s" did in
  let%lwt () =
    Lwt_list.iter_s
      (fun (scope, skey, is_allowed) ->
        let auth = App scope in
        if is_allowed then
          succeed db "createSpace" (create skey) ~auth >|= ignore
        else
          refuse db "createSpace" (create skey) insufficient_scope ~auth
            ~why:scope )
      [ (app "&manage=create", Some "a", true)
      ; (app "&manage=create", None, true)
      ; (app "&manage=create&skey=b", Some "b", true)
      ; (app "&manage=create&skey=c", Some "d", false)
        (* the key isn't the one that it may use *)
      ; (app "&manage=create&skey=c", None, false)
      ; (app "&manage=update&manage=delete", Some "c", false)
      ; (app "&collection=*", Some "c", false)
      ; ("space:com.example.other?authority=*&manage=create", Some "c", false)
      ; ( Printf.sprintf "space:com.example.forum?authority=%s&manage=create"
            other_did
        , Some "c"
        , false ) ]
  in
  let%lwt () = put db foreign "com.example.post/a" >|= ignore in
  let%lwt _ = create_space db "z" ~space_type:"com.example.other" in
  let list_spaces ?auth fields =
    let%lwt body = succeed ?auth db "listSpaces" fields in
    Lwt.return
      (List.map (text "space") Json.Util.(to_list (member "spaces" body)))
  in
  let everything = "space:*?authority=*&action=read_self" in
  let by_type = ("spaceType", `String space_type) in
  let by_authority = ("spaceDid", `String did) in
  let%lwt all = list_spaces [] in
  check int "all of them" 5 (List.length all) ;
  let%lwt () =
    list_spaces [] ~auth:(App everything) >|= check (list string) "same" all
  in
  Lwt_list.iter_s
    (fun (scope, fields, is_allowed) ->
      if is_allowed then list_spaces fields ~auth:(App scope) >|= ignore
      else
        refuse db "listSpaces" fields insufficient_scope ~auth:(App scope)
          ~why:scope )
    [ (app "&action=read_self", [], false)
    ; (app "&action=read_self", [by_type], false)
    ; (app "&action=read_self", [by_authority], false)
    ; (app "&action=read_self", [by_type; by_authority], true)
    ; (app "&action=read_self&skey=a", [by_type; by_authority], false)
    ; (app "&action=create&collection=*", [by_type; by_authority], false)
    ; ("space:com.example.forum?authority=*", [by_type], true)
    ; ("space:com.example.forum?authority=*", [], false)
    ; ( Printf.sprintf "space:*?authority=%s&action=read_self" did
      , [by_authority]
      , true )
    ; (Printf.sprintf "space:*?authority=%s&action=read_self" did, [], false) ]

let test_list_spaces db =
  let names = List.init 5 (fun i -> Printf.sprintf "space-%d" i) in
  let%lwt own = Lwt_list.map_s (create_space db) names in
  let%lwt () = put db foreign "com.example.post/a" >|= ignore in
  let%lwt () = put db (List.hd own) "com.example.post/a" >|= ignore in
  let list_spaces fields = all_pages db "listSpaces" ~items:"spaces" ~fields in
  let names pages = List.map (text "space") (List.concat pages) in
  let%lwt () =
    Lwt_list.iter_s
      (fun (limit, sizes) ->
        let%lwt pages = list_spaces [("limit", `Int limit)] in
        check (list string) "all of them" (own @ [foreign]) (names pages) ;
        check (list int) "sizes" sizes (List.map List.length pages) ;
        Lwt.return_unit )
      [(1, [1; 1; 1; 1; 1; 1; 0]); (4, [4; 2]); (100, [6])]
  in
  let%lwt () =
    list_spaces [("spaceDid", `String did); ("limit", `Int 2)]
    >|= names
    >|= check (list string) "own" own
  in
  let%lwt () =
    list_spaces [("spaceDid", `String "did:web:forum.example.com")]
    >|= names
    >|= check (list string) "someone else's" [foreign]
  in
  let%lwt () =
    list_spaces [("spaceType", `String "com.example.nothing")]
    >|= names
    >|= check (list string) "another type" []
  in
  let%lwt pages = list_spaces [] in
  let views = List.concat pages in
  check (list string) "nothing that isn't known" ["space"]
    (Json.Util.keys (List.nth views 1)) ;
  let view = List.hd views in
  let%lwt store = User_store.connect did in
  let%lwt repo =
    Store.read store (fun conn ->
        Store.get_repo conn
          (Option.get (Util.Space_uri.parse_space (List.hd own))) )
  in
  let ({rev; hash} : Store.repo) = Option.get repo in
  check string "rev" rev (text "repoRev" view) ;
  check string "hash"
    (Json.to_string (Dag_cbor.to_yojson (`Bytes (Lthash.digest hash))))
    (Json.to_string (member "data" view)) ;
  Lwt.return_unit

let put_public_record ~blobs =
  let blob cid =
    `Assoc
      [ ("$type", `String "blob")
      ; ("ref", `Assoc [("$link", `String cid)])
      ; ("mimeType", `String "text/html")
      ; ("size", `Int 5) ]
  in
  let value =
    `Assoc
      [ ("$type", `String "com.example.post")
      ; ("files", `List (List.map blob blobs)) ]
    |> Repository.Lex.repo_record_of_yojson |> Result.get_ok
  in
  let%lwt repo = Repository.load did in
  Repository.apply_writes repo
    [ Create
        { type'= "com.atproto.repo.applyWrites#create"
        ; collection= "com.example.post"
        ; rkey= None
        ; value } ]
    None
  >|= ignore

let test_blobs db =
  let%lwt store = User_store.connect did in
  let upload text =
    let data = Bytes.of_string text in
    let cid = Cid.create Raw data in
    let%lwt _ = User_store.put_blob store cid "text/html" data in
    Lwt.return (Cid.to_string cid)
  in
  let file cid =
    `Assoc
      [ ("$type", `String "blob")
      ; ("ref", `Assoc [("$link", `String cid)])
      ; ("mimeType", `String "text/html")
      ; ("size", `Int 5) ]
  in
  let%lwt cids =
    Lwt_list.map_s upload ["<b>1</b>"; "<b>2</b>"; "<b>3</b>"]
    >|= List.sort compare
  in
  let%lwt unused = upload "not used" in
  let value files = `Assoc [("files", `List (List.map file files))] in
  let%lwt () =
    put db foreign "com.example.post/a" ~value:(value cids) >|= ignore
  in
  let%lwt own = create_space db "own" in
  let get space cid = in_repo space [("cid", `String cid)] in
  let%lwt response =
    request ~auth:me db "getBlob"
      ~query:[("space", foreign); ("repo", did); ("cid", List.hd cids)]
  in
  let%lwt body = Dream.body response in
  check string "the file" (List.hd cids)
    (Cid.to_string (Cid.create Raw (Bytes.of_string body))) ;
  List.iter
    (fun (name, value) ->
      check (option string) name (Some value) (Dream.header response name) )
    [ ("Cache-Control", "private")
    ; ("X-Content-Type-Options", "nosniff")
    ; ("Content-Security-Policy", "default-src 'none'; sandbox")
    ; ( "Content-Disposition"
      , Printf.sprintf {|attachment; filename="%s"|} (List.hd cids) ) ] ;
  let not_found = (400, "BlobNotFound") in
  let%lwt () = refuse db "getBlob" (get foreign unused) not_found in
  let%lwt () = refuse db "getBlob" (get own (List.hd cids)) not_found in
  let%lwt () =
    refuse db "getBlob"
      (get foreign (Cid.to_string (Cid.create Raw (Bytes.of_string "never"))))
      not_found
  in
  let%lwt is_public =
    User_store.get_public_blob_metadata store (Cid.as_cid (List.hd cids))
  in
  check bool "nobody else can get it" true (is_public = None) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (limit, sizes) ->
        let%lwt pages =
          all_pages db "listBlobs" ~items:"cids"
            ~fields:(in_repo foreign [("limit", `Int limit)])
        in
        check (list string) "all of them" cids
          (List.map Json.Util.to_string (List.concat pages)) ;
        check (list int) "sizes" sizes (List.map List.length pages) ;
        Lwt.return_unit )
      [(1, [1; 1; 1; 0]); (2, [2; 1]); (1000, [3])]
  in
  (* once nothing uses it, it's gone *)
  let%lwt () =
    put db foreign "com.example.post/a" ~value:(value (List.tl cids)) >|= ignore
  in
  let%lwt () = refuse db "getBlob" (get foreign (List.hd cids)) not_found in
  let%lwt () =
    refuse db "putRecord"
      (at own "com.example.post/a" [("record", value [List.hd cids])])
      not_found
  in
  (* admins see where files are used, and their browsers don't keep the ones that aren't
     public *)
  let%lwt repo = Repository.load did in
  let%lwt _ = Repository.put_initial_commit repo in
  let%lwt used_publicly = upload "public" in
  let%lwt () = put_public_record ~blobs:[used_publicly] in
  let%lwt used_twice = upload "public and in a space" in
  let%lwt () = put_public_record ~blobs:[used_twice] in
  let%lwt () =
    put db own "com.example.post/b" ~value:(value [used_twice]) >|= ignore
  in
  let%lwt listed, _ =
    Api.Admin_.Blobs.list_all_blobs ~limit:100 ~cursor:"" db
  in
  let uses =
    List.map
      (fun ({cid; is_public; is_in_space; _} : Frontend.AdminBlobsPage.blob) ->
        (cid, (is_public, is_in_space)) )
      listed
  in
  let check_use what cid expected =
    check (option (pair bool bool)) what expected (List.assoc_opt cid uses)
  in
  check_use "in a space" (List.nth cids 1) (Some (false, true)) ;
  check_use "not used yet" unused (Some (false, false)) ;
  check_use "public" used_publicly (Some (true, false)) ;
  check_use "both" used_twice (Some (true, true)) ;
  let caching cid =
    let view req =
      let%lwt () = Session.set_admin_authenticated req true in
      Api.Admin_.Blobs.view_handler {req; db}
    in
    let%lwt response =
      Dream.memory_sessions view
        (Dream.request
           ~target:(Printf.sprintf "/admin/blobs/view?did=%s&cid=%s" did cid)
           "" )
    in
    check int "can be opened" 200 (Dream.status_to_int (Dream.status response)) ;
    Lwt.return (Dream.header response "Cache-Control")
  in
  let%lwt () =
    caching (List.nth cids 1)
    >|= check (option string) "secret" (Some "no-store")
  in
  caching used_twice
  >|= check (option string) "public" (Some "private, max-age=31536000")

(* accounts from before spaces get their second key when they first use one *)
let test_key_publication db =
  let is_requested expected why =
    (* it's done in the background *)
    let%lwt () = Lwt_unix.sleep 0.1 in
    let%lwt state = get_kem_request db in
    check bool why expected (state = Some Queued) ;
    Kem_backfill.withdraw ~did db >|= ignore
  in
  let%lwt () =
    refuse db "createSpace"
      [("spaceType", `String "forum"); ("policy", personal)]
      invalid
  in
  let%lwt () =
    refuse db "getSpace" [("space", `String (uri "a"))] (400, "SpaceNotFound")
  in
  let%lwt () = succeed db "listSpaces" [] >|= ignore in
  let%lwt () = check_paths db foreign [] in
  let%lwt () =
    succeed db "deleteRecord" (at foreign "com.example.post/a" []) >|= ignore
  in
  let%lwt () =
    succeed db "applyWrites" (in_repo foreign (apply [])) >|= ignore
  in
  let%lwt () = is_requested false "nothing was written" in
  let%lwt () = create_space db "own" >|= ignore in
  let%lwt () = is_requested true "for a new space" in
  let%lwt () = put db foreign "com.example.post/a" >|= ignore in
  let%lwt () = is_requested true "for a record" in
  let%lwt () =
    succeed db "createRecord"
      (at foreign "com.example.post/b" [("record", record "a")])
    >|= ignore
  in
  let%lwt () = is_requested true "for a new record" in
  let%lwt () =
    succeed db "applyWrites"
      (in_repo foreign (apply [create_ "com.example.post/c"]))
    >|= ignore
  in
  let%lwt () = is_requested true "for a batch" in
  (* the write has nothing to do with it *)
  let%lwt () =
    Util.Sqlite.use_pool db (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        C.exec
          Caqti_request.Infix.(
            Caqti_type.(unit ->. unit) "DROP TABLE kem_publication" )
          () )
  in
  let%lwt () = put db foreign "com.example.post/d" >|= ignore in
  Lwt_unix.sleep 0.1

let test_not_ready db =
  let%lwt space = create_space db "own" in
  let%lwt () = put db space "com.example.post/a" >|= ignore in
  let%lwt {db= user_db; _} = User_store.connect did in
  let execute sql =
    Util.Sqlite.use_pool user_db (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        C.exec
          Caqti_request.Infix.(Caqti_type.(unit ->. unit) ~oneshot:true sql)
          () )
  in
  let%lwt () =
    execute "DELETE FROM schema_migrations WHERE name = 'backfill_blob_refs'"
  in
  let not_ready = (500, "NotReady") in
  let value = [("record", record "a")] in
  let%lwt () =
    refuse db "createRecord" (at space "com.example.post/b" value) not_ready
  in
  let%lwt () =
    refuse db "putRecord" (at space "com.example.post/a" value) not_ready
  in
  let%lwt () =
    refuse db "applyWrites"
      (in_repo space (apply [create_ "com.example.post/b"]))
      not_ready
  in
  let%lwt () = check_paths db space ["com.example.post/a"] in
  let%lwt () =
    succeed db "deleteRecord" (at space "com.example.post/a" []) >|= ignore
  in
  check_paths db space []

let () =
  let test name f = test_case name `Quick (with_db f) in
  run "spaces"
    [ ( "spaces"
      , [ test "create, update and delete" test_manage
        ; test "listing" test_list_spaces
        ] )
    ; ( "records"
      , [ test "one at a time" test_records
        ; test "batches" test_apply_writes
        ; test "blobs" test_blobs
        ] )
    ; ( "access"
      , [ test "authentication" test_authentication
        ; test "only the account's own repo" test_own_repo_only
        ; test "scopes for spaces" test_manage_scopes
        ]
      )
    ; ( "requests"
      , [ test "key publication" test_key_publication
        ; test "account that isn't ready" test_not_ready ] ) ]
