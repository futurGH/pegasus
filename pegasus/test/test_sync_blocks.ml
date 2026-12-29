open Alcotest
open Pegasus
module Block_map = Mist.Storage.Block_map

let did = "did:plc:syncblockstest"

let cid_testable =
  testable
    (fun fmt cid -> Format.pp_print_string fmt (Cid.to_string cid))
    Cid.equal

let with_store f () =
  let path = Filename.temp_file "pegasus-sync-blocks-test" ".db" in
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     Lwt.finalize
       (fun () ->
         let%lwt () = Migrations.run_migrations User_store db in
         f User_store.{did; db} )
       (fun () ->
         let%lwt () = Caqti_lwt_unix.Pool.drain db in
         List.iter
           (fun suffix ->
             try Sys.remove (path ^ suffix) with Sys_error _ -> () )
           [""; "-wal"; "-shm"] ;
         Lwt.return_unit ) )

(* an mst block plus a signed commit pointing at it *)
let seed store =
  let mst_data = Dag_cbor.encode_yojson (`Assoc [("e", `List [])]) in
  let mst_cid = Cid.create Dcbor mst_data in
  let commit : User_store.Types.signed_commit =
    { did
    ; version= 3
    ; data= mst_cid
    ; rev= Mist.Tid.now ()
    ; prev= None
    ; signature= Bytes.make 64 '\x01' }
  in
  let commit_data =
    commit |> User_store.Types.signed_commit_to_yojson |> Dag_cbor.encode_yojson
  in
  let commit_cid = Cid.create Dcbor commit_data in
  let%lwt committed =
    User_store.commit_changes store ~expected:None
      ~commit:(commit_cid, commit_data)
      ~blocks:[(mst_cid, mst_data)]
      ~records:[]
  in
  check bool "seeded" true committed ;
  Lwt.return (mst_cid, commit_cid)

let test_commit_block_is_served =
  with_store (fun store ->
      let%lwt _, commit_cid = seed store in
      let%lwt {blocks; missing} =
        User_store.get_repo_blocks store [commit_cid]
      in
      check (list cid_testable) "nothing missing" [] missing ;
      ( match Block_map.get commit_cid blocks with
      | None ->
          fail "commit block not returned"
      | Some data ->
          check cid_testable "commit block hashes to the commit cid" commit_cid
            (Cid.create Dcbor data) ) ;
      Lwt.return_unit )

let test_commit_and_mst_blocks_together =
  with_store (fun store ->
      let%lwt mst_cid, commit_cid = seed store in
      let%lwt {blocks; missing} =
        User_store.get_repo_blocks store [mst_cid; commit_cid]
      in
      check (list cid_testable) "nothing missing" [] missing ;
      check (list cid_testable) "both blocks returned"
        (List.sort Cid.compare [mst_cid; commit_cid])
        (Block_map.keys blocks |> List.sort Cid.compare) ;
      Lwt.return_unit )

let test_unknown_block_still_missing =
  with_store (fun store ->
      let%lwt _, commit_cid = seed store in
      let unknown =
        Cid.create Dcbor (Dag_cbor.encode_yojson (`String "not stored"))
      in
      let%lwt {blocks; missing} =
        User_store.get_repo_blocks store [commit_cid; unknown]
      in
      check (list cid_testable) "unknown block reported missing" [unknown]
        missing ;
      check bool "commit block still returned" true
        (Block_map.has commit_cid blocks) ;
      Lwt.return_unit )

let put_profile store =
  let record =
    Repository.Lex.repo_record_of_yojson
      (`Assoc
         [ ("$type", `String "app.bsky.actor.profile")
         ; ("displayName", `String "sync blocks test") ] )
    |> Result.get_ok
  in
  User_store.put_record store (`LexMap record) "app.bsky.actor.profile/self"

let test_record_block_is_served =
  with_store (fun store ->
      let%lwt _ = seed store in
      let%lwt record_cid, _ = put_profile store in
      let%lwt {blocks; missing} =
        User_store.get_repo_blocks store [record_cid]
      in
      check (list cid_testable) "nothing missing" [] missing ;
      ( match Block_map.get record_cid blocks with
      | None ->
          fail "record block not returned"
      | Some data ->
          check cid_testable "record block hashes to the record cid" record_cid
            (Cid.create Dcbor data) ) ;
      Lwt.return_unit )

let test_commit_mst_and_record_blocks_together =
  with_store (fun store ->
      let%lwt mst_cid, commit_cid = seed store in
      let%lwt record_cid, _ = put_profile store in
      let%lwt {blocks; missing} =
        User_store.get_repo_blocks store [commit_cid; mst_cid; record_cid]
      in
      check (list cid_testable) "nothing missing" [] missing ;
      check (list cid_testable) "all three blocks returned"
        (List.sort Cid.compare [commit_cid; mst_cid; record_cid])
        (Block_map.keys blocks |> List.sort Cid.compare) ;
      Lwt.return_unit )

let test_deleted_record_not_served =
  with_store (fun store ->
      let%lwt _ = seed store in
      let%lwt record_cid, _ = put_profile store in
      let%lwt () =
        Util.Sqlite.use_pool store.db
        @@ User_store.Queries.delete_record "app.bsky.actor.profile/self"
      in
      let%lwt {missing; _} = User_store.get_repo_blocks store [record_cid] in
      check (list cid_testable) "deleted record reported missing" [record_cid]
        missing ;
      Lwt.return_unit )

let () =
  run "sync blocks"
    [ ( "get_repo_blocks"
      , [ test_case "serves the current commit block" `Quick
            test_commit_block_is_served
        ; test_case "serves commit and mst blocks together" `Quick
            test_commit_and_mst_blocks_together
        ; test_case "still reports unknown blocks missing" `Quick
            test_unknown_block_still_missing
        ; test_case "serves record blocks" `Quick test_record_block_is_served
        ; test_case "serves commit, mst and record blocks together" `Quick
            test_commit_mst_and_record_blocks_together
        ; test_case "doesn't serve deleted records" `Quick
            test_deleted_record_not_served ] ) ]
