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
         let%lwt () = Util.Sqlite.close db in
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

let put_profile store =
  let record =
    Repository.Lex.repo_record_of_yojson
      (`Assoc
         [ ("$type", `String "app.bsky.actor.profile")
         ; ("displayName", `String "sync blocks test") ] )
    |> Result.get_ok
  in
  User_store.put_record store (`LexMap record) "app.bsky.actor.profile/self"

let find ?(max_size = 1_000_000) store cids =
  let%lwt found = User_store.get_blocks_that_fit store cids ~max_size in
  let%lwt missing = User_store.list_missing_blocks store cids in
  Lwt.return (found, missing)

(* they all fit, and are what they should be *)
let check_found found cids =
  check (list cid_testable) "found"
    (List.sort Cid.compare cids)
    (List.map fst (Cid.Map.bindings found)) ;
  Cid.Map.iter
    (fun cid data ->
      check cid_testable "content" cid (Cid.create Dcbor (Option.get data)) )
    found

let test_nodes_and_records =
  with_store (fun store ->
      let%lwt mst_cid, _ = seed store in
      let%lwt record_cid, _ = put_profile store in
      let%lwt () =
        Lwt_list.iter_s
          (fun cids ->
            let%lwt found, missing = find store cids in
            check_found found cids ;
            check (list cid_testable) "nothing missing" [] missing ;
            Lwt.return_unit )
          [[]; [mst_cid]; [record_cid]; [mst_cid; record_cid]]
      in
      let%lwt found, _ = find store [record_cid; mst_cid; record_cid] in
      check_found found [mst_cid; record_cid] ;
      Lwt.return_unit )

let test_unknown =
  with_store (fun store ->
      let%lwt mst_cid, _ = seed store in
      let unknown =
        Cid.create Dcbor (Dag_cbor.encode_yojson (`String "not stored"))
      in
      let%lwt found, missing = find store [unknown; mst_cid] in
      check_found found [mst_cid] ;
      check (list cid_testable) "missing" [unknown] missing ;
      Lwt.return_unit )

let test_deleted_record =
  with_store (fun store ->
      let%lwt _ = seed store in
      let%lwt record_cid, _ = put_profile store in
      let%lwt () =
        Util.Sqlite.use_pool store.db
        @@ User_store.Queries.delete_record "app.bsky.actor.profile/self"
      in
      let%lwt found, missing = find store [record_cid] in
      check_found found [] ;
      check (list cid_testable) "missing" [record_cid] missing ;
      Lwt.return_unit )

(* the first ones that fit have their data, however long the characters in it are, and
   it's known which ones it didn't get to *)
let test_limit =
  with_store (fun store ->
      let block kind i =
        let data =
          Dag_cbor.encode_yojson
            (`String (kind ^ string_of_int i ^ String.make 992 '\000'))
        in
        (Cid.create Dcbor data, data)
      in
      let nodes = List.init 10 (block "node") in
      let records = List.init 10 (block "text") in
      check int "size" 1000 (Bytes.length (snd (List.hd records))) ;
      let%lwt () =
        Util.Sqlite.use_pool store.db (User_store.Bulk.put_blocks nodes)
      in
      let%lwt () =
        Lwt_list.iteri_s
          (fun i (cid, data) ->
            User_store.put_record_raw store
              ~path:("app.test.text/" ^ string_of_int i)
              ~cid ~data ~since:(Mist.Tid.now ()) )
          records
      in
      let unknown i = fst (block "gone" i) in
      let check_limit ~max_size cids ~read ~unread =
        let%lwt found, _ = find store cids ~max_size in
        let read_ones, unread_ones =
          Cid.Map.bindings found
          |> List.partition (fun (_, data) -> Option.is_some data)
        in
        let sort = List.sort Cid.compare in
        check (list cid_testable) "read" (sort read) (List.map fst read_ones) ;
        check (list cid_testable) "unread" (sort unread)
          (List.map fst unread_ones) ;
        Lwt.return_unit
      in
      let take n blocks = List.map fst (List.take n blocks) in
      let drop n blocks = List.map fst (List.drop n blocks) in
      let%lwt () =
        Lwt_list.iter_s
          (fun blocks ->
            let cids = List.map fst blocks in
            let check_limit max_size n =
              check_limit cids ~max_size ~read:(take n blocks)
                ~unread:(drop n blocks)
            in
            let%lwt () = check_limit 0 1 in
            let%lwt () = check_limit 999 1 in
            let%lwt () = check_limit 1000 1 in
            let%lwt () = check_limit 1999 1 in
            let%lwt () = check_limit 2000 2 in
            let%lwt () = check_limit 9999 9 in
            let%lwt () = check_limit 10_000 10 in
            check_limit 1_000_000 10 )
          [nodes; List.rev nodes; records; List.rev records]
      in
      (* ones that are missing before the last one that was read are known to be. later
         ones could also be there *)
      let node i = fst (List.nth nodes i) in
      let record i = fst (List.nth records i) in
      let%lwt () =
        check_limit ~max_size:2_000
          [unknown 0; record 1; unknown 2; record 3; unknown 4; node 5]
          ~read:[record 1; record 3]
          ~unread:[unknown 4; node 5]
      in
      let%lwt () =
        check_limit ~max_size:1_500
          [unknown 0; node 1; record 2; node 3; record 4; node 5]
          ~read:[node 1; record 2]
          ~unread:[node 3; record 4; node 5]
      in
      Lwt.return_unit )

let () =
  run "sync blocks"
    [ ( "blocks"
      , [ test_case "nodes and records" `Quick test_nodes_and_records
        ; test_case "unknown ones" `Quick test_unknown
        ; test_case "deleted records" `Quick test_deleted_record
        ; test_case "no more than what fits" `Quick test_limit ] ) ]
