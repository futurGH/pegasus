open Alcotest
open Pegasus
module Block_map = Mist.Storage.Block_map

let did = "did:plc:syncblockstest"

let cid_testable =
  testable (fun fmt cid -> Format.pp_print_string fmt (Cid.to_string cid)) Cid.equal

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

(* an mst block plus a signed commit pointing at it, stored the way
   Repository.put_commit stores them *)
let seed store =
  let mst_data = Dag_cbor.encode_yojson (`Assoc [("e", `List [])]) in
  let mst_cid = Cid.create Dcbor mst_data in
  let%lwt _ = User_store.put_block store mst_cid mst_data in
  let commit : User_store.Types.signed_commit =
    { did
    ; version= 3
    ; data= mst_cid
    ; rev= Mist.Tid.now ()
    ; prev= None
    ; signature= Bytes.make 64 '\x01' }
  in
  let%lwt commit_cid = User_store.put_commit store commit |> Lwt_result.get_exn in
  Lwt.return (mst_cid, commit_cid)

let test_commit_block_is_served =
  with_store (fun store ->
      let%lwt _, commit_cid = seed store in
      let%lwt {blocks; missing} = User_store.get_repo_blocks store [commit_cid] in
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

let () =
  run "sync blocks"
    [ ( "get_repo_blocks"
      , [ test_case "serves the current commit block" `Quick
            test_commit_block_is_served
        ; test_case "serves commit and mst blocks together" `Quick
            test_commit_and_mst_blocks_together
        ; test_case "still reports unknown blocks missing" `Quick
            test_unknown_block_still_missing ] ) ]
