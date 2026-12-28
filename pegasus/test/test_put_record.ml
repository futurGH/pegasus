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
    let%lwt () = Caqti_lwt_unix.Pool.drain db in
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
          ; {|{"$bytes": "YQ="}|}
          ; {|{"$bytes": "AAAAA"}|}
          ; {|{"$bytes": "_-_-"}|}
          ; {|{"$link": ""}|}
          ; {|{"$link": "bafyreinope"}|}
          ; Printf.sprintf {|{"$link": "%s!"}|} (String.sub cid 0 58)
          ; {|{"$type": "blob"}|}
          ; {|{"$type": "blob", "ref": {"$link": "a"}, "mimeType": "a/b", "size": 1}|}
          ; {|{"cid": "a", "mimeType": "a/b"}|}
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
    ; ("handlers", [test_case "malformed records" `Quick test_malformed_records])
    ]
