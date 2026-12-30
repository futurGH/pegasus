open Alcotest
open Pegasus
module PutRecord = Api.Repo.PutRecord

let collection = "place.stream.chat.profile"

let rkey = "self"

let value_of json = Repository.Lex.repo_record_of_yojson json |> Result.get_ok

let color red =
  value_of
    (`Assoc
       [ ("$type", `String collection)
       ; ( "color"
         , `Assoc [("red", `Int red); ("green", `Int 146); ("blue", `Int 60)] )
       ] )

let cid_of value =
  Repository.Lex.to_cbor_block
    (`LexMap (Repository.record_with_type collection value))
  |> fst

let commit_a = Cid.create Dcbor (Dag_cbor.encode_yojson (`String "commit a"))

let commit_b = Cid.create Dcbor (Dag_cbor.encode_yojson (`String "commit b"))

let describe : PutRecord.plan -> string = function
  | Unchanged cid ->
      "unchanged " ^ Cid.to_string cid
  | Write (Create _) ->
      "create"
  | Write (Update {swap_record; _}) ->
      "update, swap " ^ Option.fold ~none:"none" ~some:Cid.to_string swap_record
  | Write _ ->
      "something else"

let plan ?swap_record ?swap_commit ?(current_commit = Some commit_a) ~existing
    value =
  PutRecord.plan ~collection ~rkey ~value ~existing ~swap_record ~swap_commit
    ~current_commit
  |> describe

let test_creates_when_missing () =
  check string "nothing there yet" "create" (plan ~existing:None (color 251))

let test_replaces_without_swap () =
  check string "a different record is replaced, not rejected"
    "update, swap none"
    (plan ~existing:(Some (cid_of (color 1))) (color 251))

let test_unchanged_is_a_no_op () =
  let value = color 251 in
  check string "re-saving the same record writes nothing"
    ("unchanged " ^ Cid.to_string (cid_of value))
    (plan ~existing:(Some (cid_of value)) value)

let test_unchanged_without_type () =
  (* $type defaults to the collection, so it's the same record either way *)
  let typed = color 251 in
  let untyped =
    value_of
      (`Assoc
         [ ( "color"
           , `Assoc [("red", `Int 251); ("green", `Int 146); ("blue", `Int 60)]
           ) ] )
  in
  check string "untyped write of a typed record is still a no-op"
    ("unchanged " ^ Cid.to_string (cid_of typed))
    (plan ~existing:(Some (cid_of typed)) untyped)

let test_matching_swaps_still_no_op () =
  let value = color 251 in
  let cid = cid_of value in
  check string "swapRecord and swapCommit that match"
    ("unchanged " ^ Cid.to_string cid)
    (plan ~existing:(Some cid) ~swap_record:cid ~swap_commit:commit_a value)

let test_stale_swap_record_is_written () =
  (* apply_writes rejects it with InvalidSwap *)
  let value = color 251 in
  let stale = cid_of (color 1) in
  check string "a stale swapRecord isn't swallowed by the no-op"
    ("update, swap " ^ Cid.to_string stale)
    (plan ~existing:(Some (cid_of value)) ~swap_record:stale value)

let test_stale_swap_commit_is_written () =
  let value = color 251 in
  check string "a stale swapCommit isn't swallowed by the no-op"
    "update, swap none"
    (plan ~existing:(Some (cid_of value)) ~swap_commit:commit_b value)

let test_swap_record_without_record () =
  let swap = cid_of (color 1) in
  check string "swapRecord on a missing record goes to apply_writes"
    ("update, swap " ^ Cid.to_string swap)
    (plan ~existing:None ~swap_record:swap (color 251))

let did = "did:plc:putrecordtest"

let temp_db store =
  let path = Filename.temp_file "pegasus-put-record-test" ".db" in
  let%lwt db =
    Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
  in
  let%lwt () = Migrations.run_migrations store db in
  let cleanup () =
    let%lwt () = Util.Sqlite.close db in
    List.iter
      (fun suffix -> try Sys.remove (path ^ suffix) with Sys_error _ -> ())
      [""; "-wal"; "-shm"] ;
    Lwt.return_unit
  in
  Lwt.return (db, cleanup)

let with_repo f () =
  List.iter
    (fun name ->
      Rate_limiter.Shared.register ~name ~duration_ms:Util.Time.day
        ~points:35000 )
    ["repo-write-hour"; "repo-write-day"] ;
  Lwt_main.run
    (let%lwt db, remove_db = temp_db Data_store in
     let%lwt user_db, remove_user_db = temp_db User_store in
     let store = User_store.{did; db= user_db} in
     Lwt.finalize
       (fun () ->
         Data_store.pool := Some db ;
         Hashtbl.replace User_store.pool_cache did store ;
         let%lwt () =
           Data_store.create_actor db ~did ~handle:"put-record-test.invalid"
             ~email:"test@example.invalid" ~password:"test-only"
             ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
             ~kem_key:
               Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
         in
         let%lwt repo = Repository.load did in
         let%lwt _ = Repository.put_initial_commit repo in
         f db store )
       (fun () ->
         Data_store.pool := None ;
         Hashtbl.remove User_store.pool_cache did ;
         let%lwt () = remove_db () in
         remove_user_db () ) )

let post db handler nsid body =
  let access_token, _ = Jwt.generate_jwt did in
  let req =
    Dream.request ~method_:`POST ~target:("/xrpc/" ^ nsid)
      ~headers:
        [ ("Authorization", "Bearer " ^ access_token)
        ; ("Content-Type", "application/json") ]
      body
  in
  let%lwt response = handler ({req; db} : Xrpc.init) in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), body)

(* writes [record], which is json, with each of the methods that can *)
let write_with_all db record =
  let write name =
    Printf.sprintf
      {|{"$type": "com.atproto.repo.applyWrites#%s", "collection": "%s",
         "rkey": "%s", "value": %s}|}
      name collection
  in
  let create = Printf.sprintf {|{"repo": "%s", "collection": "%s", %s}|} in
  Lwt_list.map_s
    (fun (name, handler, nsid, body) ->
      let%lwt status, body = post db handler nsid body in
      Lwt.return (name, status, body) )
    [ ( "createRecord"
      , Api.Repo.CreateRecord.handler
      , "com.atproto.repo.createRecord"
      , create did collection (Printf.sprintf {|"record": %s|} record) )
    ; ( "putRecord"
      , PutRecord.handler
      , "com.atproto.repo.putRecord"
      , create did collection
          (Printf.sprintf {|"rkey": "put", "record": %s|} record) )
    ; ( "applyWrites create"
      , Api.Repo.ApplyWrites.handler
      , "com.atproto.repo.applyWrites"
      , Printf.sprintf {|{"repo": "%s", "writes": [%s, %s]}|} did
          (write "create" "before" "{}")
          (write "create" "after" record) )
    ; ( "applyWrites update"
      , Api.Repo.ApplyWrites.handler
      , "com.atproto.repo.applyWrites"
      , Printf.sprintf {|{"repo": "%s", "writes": [%s]}|} did
          (write "update" "put" record) ) ]

let test_malformed_records =
  with_repo (fun db store ->
      let cid = Cid.to_string commit_a in
      let%lwt () =
        Lwt_list.iter_s
          (fun value ->
            let record = Printf.sprintf {|{"a": [{"b": %s}]}|} value in
            let%lwt responses = write_with_all db record in
            List.iter
              (fun (name, status, body) ->
                let name = Printf.sprintf "%s with %s" name value in
                check int (name ^ ": " ^ body) 400 status ;
                check string name "InvalidRequest"
                  Yojson.Safe.Util.(
                    Yojson.Safe.from_string body |> member "error" |> to_string ) )
              responses ;
            (* not even the valid write that was sent with it *)
            let%lwt count = User_store.count_records store in
            check int "nothing was written" 0 count ;
            Lwt.return_unit )
          [ {|{"$bytes": "A"}|}
          ; {|{"$bytes": "="}|}
          ; {|{"$bytes": "YWJj="}|}
          ; {|{"$bytes": "AAAAA"}|}
          ; {|{"$bytes": "_-_-"}|}
          ; {|{"$link": ""}|}
          ; {|{"$link": "bafyreinope"}|}
          ; Printf.sprintf {|{"$link": "%s!"}|} (String.sub cid 0 58)
          ; Printf.sprintf {|{"$link": "z%s"}|} (String.make 58 '0')
          ; {|{"$type": "blob"}|}
          ; {|{"$type": "blob", "ref": {"$link": "a"}, "mimeType": "a/b", "size": 1}|}
          ; Printf.sprintf
              {|{"$type": "blob", "ref": {"$link": "%s"}, "mimeType": "a/b",
                 "size": 1, "name": "x"}|}
              cid
          ; Printf.sprintf
              {|{"$type": "blob", "ref": {"$link": "%s"}, "mimeType": "a/b"}|}
              cid
          ; "1e400"
          ; "-1e999"
          ; "NaN"
          ; "Infinity"
          ; "-Infinity"
          ; "9007199254740992"
          ; "-9007199254740992"
          ; "9223372036854775807"
          ; "-9223372036854775808"
          ; "123456789012345678901234567890" ]
      in
      let%lwt responses =
        write_with_all db
          (Printf.sprintf
             {|{"padded": {"$bytes": "YQ=="}, "unpadded": {"$bytes": "YQ"},
                "link": {"$link": "%s"}, "large": 9007199254740991,
                "small": -9007199254740991}|}
             cid )
      in
      List.iter
        (fun (name, status, body) -> check int (name ^ ": " ^ body) 200 status)
        responses ;
      let%lwt count = User_store.count_records store in
      check int "everything was written" 4 count ;
      Lwt.return_unit )

let query db handler nsid params =
  let req =
    Dream.request
      ~target:
        (Printf.sprintf "/xrpc/%s?%s" nsid
           (Dream.to_form_urlencoded (("repo", did) :: params)) )
      ""
  in
  let%lwt response = handler ({req; db} : Xrpc.init) in
  let%lwt body = Dream.body response in
  check int
    (nsid ^ ": " ^ body)
    200
    (Dream.status_to_int (Dream.status response)) ;
  Lwt.return (Yojson.Safe.from_string body)

(* reads all records with both of the methods that can, checking that they agree *)
let read_records db collection =
  let open Yojson.Safe.Util in
  let%lwt list =
    query db Api.Repo.ListRecords.handler "com.atproto.repo.listRecords"
      [("collection", collection)]
  in
  Lwt_list.map_s
    (fun record ->
      let rkey =
        member "uri" record |> to_string |> String.split_on_char '/' |> List.rev
        |> List.hd
      in
      let%lwt one =
        query db Api.Repo.GetRecord.handler "com.atproto.repo.getRecord"
          [("collection", collection); ("rkey", rkey)]
      in
      check string "same record"
        (Yojson.Safe.to_string record)
        (Yojson.Safe.to_string one) ;
      Lwt.return (rkey, member "cid" record |> to_string, member "value" record) )
    (member "records" list |> to_list)

(* objects can have the same properties as a blob without being one *)
let test_blob_lookalikes =
  with_repo (fun db _ ->
      let blob =
        Cid.to_string (Cid.create Raw (Bytes.of_string "not uploaded"))
      in
      let wrap = Printf.sprintf {|{"$type": "%s", "a": [{"b": %s}]}|} in
      let records =
        [ Printf.sprintf
            {|{"$type": "%s", "cid": "%s", "mimeType": "text/plain",
               "name": "x"}|}
            collection blob
        ; Printf.sprintf {|{"$type": "%s", "cid": "%s", "mimeType": "a/b"}|}
            collection blob ]
        @ List.map (wrap collection)
            [ Printf.sprintf
                {|{"$type": "com.example.file", "cid": "%s", "mimeType": "a/b",
                   "name": "x"}|}
                blob
            ; Printf.sprintf {|{"cid": "%s", "mimeType": "a/b", "name": "x"}|}
                blob
            ; Printf.sprintf {|{"cid": {"$link": "%s"}, "mimeType": "a/b"}|}
                blob
            ; Printf.sprintf {|{"cid": "%s", "mimeType": 1}|} blob
            ; Printf.sprintf {|{"cid": "%s", "mimeType": ""}|} blob
            ; Printf.sprintf {|{"cid": "z%s", "mimeType": "a/b"}|}
                (String.make 58 '0')
            ; {|{"cid": "a", "mimeType": "a/b"}|}
            ; {|{"cid": 1, "mimeType": "a/b"}|}
              (* these are blobs, and shouldn't change either *)
            ; Printf.sprintf {|{"cid": "%s", "mimeType": "a/b"}|} blob
            ; Printf.sprintf
                {|{"$type": "blob", "ref": {"$link": "%s"}, "mimeType": "a/b",
                   "size": 5}|}
                blob ]
      in
      let%lwt () =
        Lwt_list.iteri_s
          (fun i record ->
            let%lwt status, body =
              post db PutRecord.handler "com.atproto.repo.putRecord"
                (Printf.sprintf
                   {|{"repo": "%s", "collection": "%s", "rkey": "%d",
                      "record": %s}|}
                   did collection i record )
            in
            check int (record ^ ": " ^ body) 200 status ;
            Lwt.return_unit )
          records
      in
      let%lwt stored = read_records db collection in
      check int "all of them" (List.length records) (List.length stored) ;
      List.iter
        (fun (rkey, cid, value) ->
          let json =
            Yojson.Safe.from_string (List.nth records (int_of_string rkey))
          in
          check string "same json"
            (Yojson.Safe.to_string (Yojson.Safe.sort json))
            (Yojson.Safe.to_string (Yojson.Safe.sort value)) ;
          check string "same cid"
            (Cid.to_string (Cid.create Dcbor (Dag_cbor.encode_yojson json)))
            cid )
        stored ;
      (* "size": 5.0 is the same number *)
      let%lwt status, body =
        post db PutRecord.handler "com.atproto.repo.putRecord"
          (Printf.sprintf
             {|{"repo": "%s", "collection": "%s", "rkey": "%d", "record": %s}|}
             did collection
             (List.length records - 1)
             (wrap collection
                (Printf.sprintf
                   {|{"$type": "blob", "ref": {"$link": "%s"},
                      "mimeType": "a/b", "size": 5.0}|}
                   blob ) ) )
      in
      check int body 200 status ;
      check bool "unchanged" true
        Yojson.Safe.Util.(
          Yojson.Safe.from_string body |> member "commit" = `Null ) ;
      Lwt.return_unit )

(* records from before these checks, or from other servers. one of them can't make
   the others unavailable *)
let test_reads_odd_records =
  with_repo (fun db store ->
      let put rkey value =
        let data = Dag_cbor.encode value in
        User_store.put_record_raw store
          ~path:(collection ^ "/" ^ rkey)
          ~cid:(Cid.create Dcbor data) ~data ~since:rkey
      in
      let map fields = `Map (Dag_cbor.String_map.of_list fields) in
      let blob size : Dag_cbor.value =
        map
          [ ( "file"
            , map
                [ ("$type", `String "blob")
                ; ("ref", `Link (Cid.create Raw Bytes.empty))
                ; ("mimeType", `String "a/b")
                ; ("size", size) ] ) ]
      in
      let%lwt () = put "0" (map [("v", `Integer 1L)]) in
      let%lwt () = put "1" (map [("v", `Float infinity)]) in
      let%lwt () = put "2" (map [("v", `Float nan)]) in
      let%lwt () = put "3" (blob `Null) in
      let%lwt () = put "4" (map [("file", map [("$type", `String "blob")])]) in
      let%lwt records = read_records db collection in
      let link = Cid.to_string (Cid.create Raw Bytes.empty) in
      (* with their properties in the order that they're stored in *)
      check
        (list (pair string string))
        "records"
        [ ("0", {|{"v":1}|})
        ; ("1", {|{"v":null}|})
        ; ("2", {|{"v":null}|})
        ; ( "3"
          , Printf.sprintf
              {|{"file":{"ref":{"$link":"%s"},"size":null,"$type":"blob","mimeType":"a/b"}}|}
              link )
        ; ("4", {|{"file":{"$type":"blob"}}|}) ]
        ( List.map
            (fun (rkey, _, value) -> (rkey, Yojson.Safe.to_string value))
            records
        |> List.sort compare ) ;
      Lwt.return_unit )

let apply_writes db ?(more = "") writes =
  post db Api.Repo.ApplyWrites.handler "com.atproto.repo.applyWrites"
    (Printf.sprintf {|{"repo": "%s", "writes": [%s]%s}|} did
       (String.concat ", " writes)
       more )

let write ?(value = "{}") action collection rkey =
  Printf.sprintf
    {|{"$type": "com.atproto.repo.applyWrites#%s", "collection": "%s",
       "rkey": "%s", "value": %s}|}
    action collection rkey value

let test_invalid_paths =
  with_repo (fun db store ->
      let refused name (status, body) =
        check int (name ^ ": " ^ body) 400 status ;
        check string name "InvalidRequest"
          Yojson.Safe.Util.(
            Yojson.Safe.from_string body |> member "error" |> to_string ) ;
        let%lwt count = User_store.count_records store in
        check int (name ^ " writes nothing") 0 count ;
        Lwt.return_unit
      in
      let single collection rkey =
        Printf.sprintf
          {|{"repo": "%s", "collection": "%s", "rkey": "%s", "record": {}}|} did
          collection rkey
      in
      let refuses_create collection rkey =
        let name = Printf.sprintf "%S/%S" collection rkey in
        let%lwt () =
          apply_writes db
            [ write "create" "com.example.good" "good"
            ; write "create" collection rkey ]
          |> Fun.flip Lwt.bind (refused name)
        in
        let%lwt () =
          post db Api.Repo.CreateRecord.handler "com.atproto.repo.createRecord"
            (single collection rkey)
          |> Fun.flip Lwt.bind (refused (name ^ " with createRecord"))
        in
        post db PutRecord.handler "com.atproto.repo.putRecord"
          (single collection rkey)
        |> Fun.flip Lwt.bind (refused (name ^ " with putRecord"))
      in
      let%lwt () =
        Lwt_list.iter_s
          (refuses_create "com.example.good")
          [ "a/b/c"
          ; ""
          ; "."
          ; ".."
          ; "a b"
          ; "e\\u0301"
          ; "é"
          ; "a?b"
          ; "it's"
          ; "a\\n"
          ; String.make 513 'a' ]
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun collection -> refuses_create collection "a")
          [""; "x"; "com.example"; "a/b/c"; "com.example.a b"; "com.example.%"]
      in
      Lwt_list.iter_s
        (fun action ->
          apply_writes db
            [ write "create" "com.example.good" "good"
            ; write action "com.example.good" "a/b/c" ]
          |> Fun.flip Lwt.bind (refused action) )
        ["update"; "delete"] )

(* a swap that can't match isn't a server error *)
let test_malformed_swaps =
  with_repo (fun db store ->
      let%lwt status, _ =
        apply_writes db [write "create" collection "existing"]
      in
      check int "created" 200 status ;
      let%lwt commit = User_store.get_commit store in
      Lwt_list.iter_s
        (fun swap ->
          let single more =
            Printf.sprintf
              {|{"repo": "%s", "collection": "%s", "rkey": "existing",
                 "record": {"new": true}, "%s": "%s"}|}
              did collection more swap
          in
          let refused name (status, body) =
            let name = Printf.sprintf "%s with %S" name swap in
            check int (name ^ ": " ^ body) 400 status ;
            let%lwt after = User_store.get_commit store in
            check bool (name ^ " writes nothing") true
              (Option.map fst commit = Option.map fst after) ;
            Lwt.return_unit
          in
          let ( >>= ) = Lwt.bind in
          let%lwt () =
            apply_writes db
              ~more:(Printf.sprintf {|, "swapCommit": "%s"|} swap)
              [write "create" collection "new"]
            >>= refused "applyWrites"
          in
          let%lwt () =
            post db Api.Repo.CreateRecord.handler
              "com.atproto.repo.createRecord" (single "swapCommit")
            >>= refused "createRecord"
          in
          Lwt_list.iter_s
            (fun property ->
              let%lwt () =
                post db PutRecord.handler "com.atproto.repo.putRecord"
                  (single property)
                >>= refused ("putRecord " ^ property)
              in
              post db Api.Repo.DeleteRecord.handler
                "com.atproto.repo.deleteRecord" (single property)
              >>= refused ("deleteRecord " ^ property) )
            ["swapCommit"; "swapRecord"] )
        [""; "nope"; "z" ^ String.make 58 '0'] )

(* these could be created before, so there has to be a way to get rid of them *)
let test_odd_paths_can_be_deleted =
  with_repo (fun db store ->
      let%lwt _ = User_store.put_record store (`LexMap (color 1)) "x/.." in
      let%lwt repo = Repository.load did in
      let%lwt _ = Repository.rebuild_mst repo |> Lwt_result.get_exn in
      let%lwt status, body =
        apply_writes db [write "update" "x" ".."; write "delete" "x" ".."]
      in
      check int body 200 status ;
      let%lwt count = User_store.count_records store in
      check int "deleted" 0 count ;
      Lwt.return_unit )

(* creating a record with one of these failed, but only after it was saved *)
let test_leftover_records =
  let paths =
    [ (collection, "a b")
    ; (collection, "a/b/c")
    ; (collection, "é")
    ; (collection, "it's")
    ; (collection, "")
    ; ("", "a")
    ; (collection, String.make 1024 'a') ]
  in
  let to_path (collection, rkey) = collection ^ "/" ^ rkey in
  let delete db (collection, rkey) =
    post db Api.Repo.DeleteRecord.handler "com.atproto.repo.deleteRecord"
      (Yojson.Safe.to_string
         (`Assoc
            [ ("repo", `String did)
            ; ("collection", `String collection)
            ; ("rkey", `String rkey) ] ) )
  in
  with_repo (fun db store ->
      (* unused blobs are only deleted after this *)
      let%lwt _ = User_store.backfill_blob_refs store.db in
      let succeeds name (status, body) =
        check int (name ^ ": " ^ body) 200 status
      in
      let repo_data () =
        let%lwt commit = User_store.get_commit store in
        Lwt.return (Cid.to_string (snd (Option.get commit)).data)
      in
      let%lwt response = apply_writes db [write "create" collection "good"] in
      succeeds "create" response ;
      let data = Bytes.of_string "blob" in
      let blob = Cid.create Raw data in
      let%lwt _ =
        User_store.put_blob ~is_new_upload:false store blob "text/plain" data
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun path ->
            let path = to_path path in
            let%lwt _ = User_store.put_record store (`LexMap (color 1)) path in
            User_store.put_blob_refs store path [blob]
            |> Lwt_result.get_exn |> Lwt.map ignore )
          paths
      in
      let%lwt before = repo_data () in
      (* rebuilding the repo leaves them out, instead of leaving it broken *)
      let%lwt repo = Repository.load did in
      let%lwt _ = Repository.rebuild_mst repo |> Lwt_result.get_exn in
      let%lwt rebuilt = repo_data () in
      check string "same repo after rebuilding" before rebuilt ;
      let%lwt () =
        Lwt_list.iteri_s
          (fun i path ->
            let name = Printf.sprintf "%S" (to_path path) in
            let%lwt status, _ =
              apply_writes db [write "update" (fst path) (snd path)]
            in
            check int (name ^ " can't be updated") 400 status ;
            let%lwt response = delete db path in
            succeeds name response ;
            let%lwt after = repo_data () in
            check string (name ^ " wasn't in the repo") before after ;
            let%lwt count = User_store.count_records store in
            check int (name ^ " is gone") (List.length paths - i) count ;
            (* nothing left to delete *)
            let%lwt status, _ = delete db path in
            check int (name ^ " twice") 400 status ;
            Lwt.return_unit )
          paths
      in
      let%lwt refs = User_store.count_referenced_blobs store in
      check int "no blob refs are left" 0 refs ;
      let%lwt blob = User_store.get_blob_metadata store blob in
      check bool "neither is the blob" true (blob = None) ;
      let%lwt response =
        apply_writes db
          [write "create" collection "more"; write "delete" collection "good"]
      in
      succeeds "the repo still works" response ;
      Lwt.return_unit )

let () =
  run "put record"
    [ ( "plan"
      , [ test_case "creates when missing" `Quick test_creates_when_missing
        ; test_case "replaces without swapRecord" `Quick
            test_replaces_without_swap
        ; test_case "unchanged record is a no-op" `Quick
            test_unchanged_is_a_no_op
        ; test_case "$type defaults before comparing" `Quick
            test_unchanged_without_type
        ; test_case "matching swaps are still a no-op" `Quick
            test_matching_swaps_still_no_op
        ; test_case "stale swapRecord is written" `Quick
            test_stale_swap_record_is_written
        ; test_case "stale swapCommit is written" `Quick
            test_stale_swap_commit_is_written
        ; test_case "swapRecord without a record" `Quick
            test_swap_record_without_record ] )
    ; ( "handlers"
      , [ test_case "malformed records" `Quick test_malformed_records
        ; test_case "objects that look like blobs" `Quick test_blob_lookalikes
        ; test_case "reading odd records" `Quick test_reads_odd_records
        ; test_case "invalid paths" `Quick test_invalid_paths
        ; test_case "malformed swaps" `Quick test_malformed_swaps
        ; test_case "leftover records" `Quick test_leftover_records
        ; test_case "deleting odd paths" `Quick test_odd_paths_can_be_deleted ]
      ) ]
