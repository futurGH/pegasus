(* a repo that's being read has to be the one of a single commit, whatever is written
   to it meanwhile *)

open Pegasus
module Block_map = Mist.Storage.Block_map
module Mem_mst = Mist.Mst.Make (Mist.Storage.Memory_blockstore)
module String_map = Map.Make (String)

(* the repos here are small, but should still be read in several parts *)
let () =
  Repository.max_part_size := 2_000 ;
  Repository.max_part_blocks := 15 ;
  Car_response.piece_size := 300

let did = "did:plc:repodownloadstest"

let collection = "app.test.text"

(* what's in the repo at each commit: the texts of its records by path *)
let commits : (string, string String_map.t) Hashtbl.t = Hashtbl.create 100

let current = ref String_map.empty

let load () = Repository.load did

let add_commit cid = Hashtbl.replace commits (Cid.to_string cid) !current

(* readers can see a commit before the write that made it has returned *)
let rec records_at ?(tries = 100) commit =
  match Hashtbl.find_opt commits commit with
  | Some records ->
      Lwt.return records
  | None when tries = 0 ->
      Alcotest.fail ("unknown commit " ^ commit)
  | None ->
      let%lwt () = Lwt_unix.sleep 0.05 in
      records_at ~tries:(tries - 1) commit

let write (changes : (string * string option) list) =
  let%lwt repo = load () in
  let path rkey = collection ^ "/" ^ rkey in
  let to_write (rkey, text) : Repository.repo_write =
    let value text =
      Repository.Lex.repo_record_of_yojson
        (`Assoc [("$type", `String collection); ("text", `String text)])
      |> Result.get_ok
    in
    match text with
    | None ->
        Delete
          { type'= Repository.Write_op.delete
          ; collection
          ; rkey
          ; swap_record= None }
    | Some text when String_map.mem (path rkey) !current ->
        Update
          { type'= Repository.Write_op.update
          ; collection
          ; rkey
          ; value= value text
          ; swap_record= None }
    | Some text ->
        Create
          { type'= Repository.Write_op.create
          ; collection
          ; rkey= Some rkey
          ; value= value text }
  in
  let%lwt {commit= cid, _; _} =
    Repository.apply_writes repo (List.map to_write changes) None
  in
  current :=
    List.fold_left
      (fun records (rkey, text) ->
        String_map.update (path rkey) (Fun.const text) records )
      !current changes ;
  add_commit cid ;
  Lwt.return_unit

let count = 400

let rkey = Printf.sprintf "%06d"

let check_nothing_kept () =
  Alcotest.(check int) "repos" 0 (Hashtbl.length Replaced_records.repos) ;
  Alcotest.(check int) "kept" 0 !Replaced_records.total_size ;
  Alcotest.(check int) "readers" 0 (Hashtbl.length User_store.readers)

(* or one test that fails makes the next ones fail too *)
let forget_kept () =
  Hashtbl.reset Replaced_records.repos ;
  Replaced_records.total_size := 0 ;
  Lwt.return_unit

let database = ref None

let get handler query =
  let query = List.map (fun (k, v) -> k ^ "=" ^ v) query in
  let req = Dream.request ~target:("/?" ^ String.concat "&" query) "" in
  handler ({req; db= Option.get !database} : Xrpc.init)

let with_repo f () =
  let data = Filename.temp_file "pegasus-repo-downloads-test" ".db" in
  let remove () =
    List.iter
      (fun file ->
        List.iter
          (fun suffix -> try Sys.remove (file ^ suffix) with Sys_error _ -> ())
          [""; "-wal"; "-shm"] )
      [data; Util.Constants.user_db_filepath did]
  in
  remove () ;
  let%lwt db =
    Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ data))
  in
  Lwt.finalize
    (fun () ->
      let%lwt () = Migrations.run_migrations Data_store db in
      Data_store.pool := Some db ;
      database := Some db ;
      let%lwt () =
        Data_store.create_actor db ~did ~handle:"downloads-test.invalid"
          ~email:"test@example.invalid" ~password:"test-only"
          ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
          ~kem_key:
            Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
      in
      let%lwt repo = Repository.load ~create:true did in
      let%lwt _ = Repository.put_initial_commit repo in
      current := String_map.empty ;
      let%lwt () =
        write (List.init count (fun i -> (rkey i, Some ("first " ^ rkey i))))
      in
      let%lwt () = f () in
      check_nothing_kept () ; Lwt.return_unit )
    (fun () ->
      Data_store.pool := None ;
      let store = Hashtbl.find_opt User_store.pool_cache did in
      Hashtbl.remove User_store.pool_cache did ;
      let%lwt () =
        match store with
        | Some {db; _} ->
            Util.Sqlite.close db
        | None ->
            Lwt.return_unit
      in
      let%lwt () = Util.Sqlite.close db in
      Hashtbl.reset commits ; remove () ; forget_kept () )

let text_of data =
  match String_map.find_opt "text" (Mist.Lex.of_cbor data) with
  | Some (`String text) ->
      text
  | _ ->
      Alcotest.fail "a record without text"

let read_blocks car =
  let%lwt roots, blocks = Car.read_car_stream (Lwt_seq.return car) in
  let%lwt blocks = Lwt_seq.to_list blocks in
  List.iter
    (fun (cid, data) ->
      if not (Cid.equal cid (Cid.create Dcbor data)) then
        Alcotest.fail "a block doesn't match its cid" )
    blocks ;
  Lwt.return (List.hd roots, Block_map.of_seq (List.to_seq blocks))

let commit_of (root, blocks) =
  Block_map.get root blocks |> Option.get |> Dag_cbor.decode_to_yojson
  |> User_store.Types.signed_commit_of_yojson |> Result.get_ok

(* the nodes and records of a tree, which has to be complete *)
let nodes_and_leaves blocks root =
  let nodes = ref [] in
  let rec leaves ~previous cid =
    match Block_map.get cid blocks with
    | None ->
        failwith ("missing mst node block: " ^ Cid.to_string cid)
    | Some node ->
        nodes := cid :: !nodes ;
        Mist.Mst.read_links ~previous node
        |> List.concat_map (function
          | Mist.Mst.Record {key; cid} ->
              [(key, cid)]
          | Subtree {cid; previous} ->
              leaves ~previous cid )
  in
  let leaves = leaves ~previous:"" root in
  (!nodes, leaves)

(* the records of a complete repo, and which commit it's from *)
let read_repo car =
  let%lwt ((root, blocks) as contents) = read_blocks car in
  let nodes, leaves = nodes_and_leaves blocks (commit_of contents).data in
  let records =
    List.map
      (fun (path, cid) ->
        match Block_map.get cid blocks with
        | Some data ->
            (path, text_of data)
        | None ->
            Alcotest.failf "the record at %s is missing" path )
      leaves
  in
  let distinct = List.sort_uniq Cid.compare (List.map snd leaves) in
  Alcotest.(check int)
    "blocks"
    (1 + List.length nodes + List.length distinct)
    (Block_map.size blocks) ;
  Lwt.return (root, records)

let check_repo ?commit car =
  let%lwt root, records = read_repo car in
  let root = Cid.to_string root in
  Option.iter
    (fun commit -> Alcotest.(check string) "commit" commit root)
    commit ;
  let%lwt expected = records_at root in
  Alcotest.(check (list (pair string string)))
    "records"
    (String_map.bindings expected)
    records ;
  Lwt.return_unit

let current_commit () =
  let%lwt {commit; _} = load () in
  Lwt.return (Cid.to_string (fst (Option.get commit)))

(* adds the next [n] parts of a stream to [received], or all of them *)
let rec read received n stream =
  if n = 0 then Lwt.return stream
  else
    match%lwt stream () with
    | Lwt_seq.Nil ->
        Lwt.return Lwt_seq.empty
    | Cons (chunk, rest) ->
        Buffer.add_bytes received chunk ;
        read received (n - 1) rest

(* reads the beginning of the repo, and returns a function that reads the rest *)
let start_download () =
  let%lwt repo, close = Repository.open_for_export did in
  let received = Buffer.create 100_000 in
  let%lwt rest = read received 10 (Repository.export_car repo) in
  Lwt.return (fun () ->
      Lwt.finalize
        (fun () ->
          let%lwt _ = read received (-1) rest in
          Lwt.return (Buffer.to_bytes received) )
        close )

let test_changes changes =
  with_repo (fun () ->
      let%lwt commit = current_commit () in
      let%lwt finish = start_download () in
      let%lwt () = Lwt_list.iter_s write changes in
      let%lwt car = finish () in
      let%lwt () = check_repo ~commit car in
      let%lwt commit = current_commit () in
      let%lwt finish = start_download () in
      let%lwt car = finish () in
      check_repo ~commit car )

let all change = List.init count (fun i -> (rkey i, change i))

let test_updated = test_changes [all (fun i -> Some ("second " ^ rkey i))]

let test_deleted = test_changes [all (Fun.const None)]

(* the first version of a record is replaced, is there again, and then it's gone *)
let test_changed_often =
  let first = all (fun i -> Some ("first " ^ rkey i)) in
  let same = all (fun _ -> Some "the same") in
  test_changes
    [same; first; same; all (Fun.const None); first; all (Fun.const None)]

let test_created =
  test_changes
    [List.init count (fun i -> (rkey i ^ "x", Some "new")); [(rkey 7, Some "")]]

let kept () = !Replaced_records.total_size

(* each one gets the repo as it was when it started, and what only earlier ones need
   isn't kept for later ones *)
let test_overlapping =
  with_repo (fun () ->
      let%lwt () = write [(rkey 1, Some "nobody reads")] in
      Alcotest.(check int) "nothing kept" 0 (kept ()) ;
      let%lwt first_commit = current_commit () in
      let%lwt finish_first = start_download () in
      let%lwt () = write (all (fun _ -> Some "second")) in
      let%lwt second_commit = current_commit () in
      let%lwt finish_second = start_download () in
      let%lwt () = write [(rkey 399, None); (rkey 300, Some "third")] in
      let%lwt third_commit = current_commit () in
      let%lwt finish_third = start_download () in
      let for_both = kept () in
      let%lwt car = finish_first () in
      let%lwt () = check_repo ~commit:first_commit car in
      let for_second = kept () in
      if not (0 < for_second && for_second < for_both / 100) then
        Alcotest.failf "%d of %d bytes still kept" for_second for_both ;
      let%lwt car = finish_third () in
      let%lwt () = check_repo ~commit:third_commit car in
      Alcotest.(check int) "still needed" for_second (kept ()) ;
      let%lwt car = finish_second () in
      let%lwt () = check_repo ~commit:second_commit car in
      check_nothing_kept () ; Lwt.return_unit )

let is_waiting promise =
  let%lwt () = Lwt_unix.sleep 0.1 in
  Lwt.return (Lwt.is_sleeping promise)

let rec wait_until ?(tries = 100) condition =
  if condition () then Lwt.return_unit
  else if tries = 0 then Alcotest.fail "waited too long"
  else
    let%lwt () = Lwt_unix.sleep 0.05 in
    wait_until ~tries:(tries - 1) condition

(* a write that nobody was reading at the start of doesn't keep anything *)
let test_wait_for_write =
  with_repo (fun () ->
      let promise, resolver = Lwt.wait () in
      let writing =
        Replaced_records.while_writing did (fun ~keep ->
            Alcotest.(check bool) "first" false keep ;
            promise )
      in
      let download = start_download () in
      let%lwt is_waiting' = is_waiting download in
      Alcotest.(check bool) "waits" true is_waiting' ;
      (* it only waits for the ones that are going on *)
      let second_promise, second_resolver = Lwt.wait () in
      let second =
        Replaced_records.while_writing did (fun ~keep ->
            Alcotest.(check bool) "second" true keep ;
            second_promise )
      in
      Lwt.wakeup_later resolver () ;
      let%lwt () = writing in
      let%lwt finish = Lwt_unix.with_timeout 5. (fun () -> download) in
      Lwt.wakeup_later second_resolver () ;
      let%lwt () = second in
      let%lwt () = write (all (Fun.const None)) in
      let%lwt car = finish () in
      check_repo car )

let with_setting setting value f () =
  let default = !setting in
  setting := value ;
  Lwt.finalize f (fun () ->
      setting := default ;
      Lwt.return_unit )

let test_wait_too_long =
  with_repo
    (with_setting Replaced_records.max_wait 0.05 (fun () ->
         let promise, resolver = Lwt.wait () in
         let writing =
           Replaced_records.while_writing did (fun ~keep:_ -> promise)
         in
         let%lwt finish =
           Lwt_unix.with_timeout 5. (fun () -> start_download ())
         in
         Lwt.wakeup_later resolver () ;
         let%lwt () = writing in
         let%lwt car = finish () in
         check_repo car ) )

let test_failed_write =
  with_repo (fun () ->
      let%lwt () =
        try%lwt
          Replaced_records.while_writing did (fun ~keep:_ ->
              failwith "full disk" )
        with Failure _ -> Lwt.return_unit
      in
      check_nothing_kept () ;
      let%lwt finish = start_download () in
      let%lwt () =
        try%lwt write [(rkey 1, None); ("missing", None)]
        with Errors.InvalidRequestError _ -> Lwt.return_unit
      in
      let%lwt car = finish () in
      check_repo car )

let expect_replaced finish =
  match%lwt finish () with
  | _ ->
      Alcotest.fail "should have been cut off"
  | exception Repository.Commit_replaced ->
      Lwt.return_unit

(* the oldest ones aren't kept if there are too many, so readers that have started
   after that still get theirs *)
let test_too_much =
  with_repo
    (with_setting Replaced_records.max_repo_size 100_000 (fun () ->
         let%lwt finish_first = start_download () in
         let%lwt () = write (all (fun _ -> Some (String.make 100 'x'))) in
         let%lwt finish_second = start_download () in
         let%lwt () = write [(rkey 399, None)] in
         let%lwt () = expect_replaced finish_first in
         let%lwt car = finish_second () in
         let%lwt () = check_repo car in
         check_nothing_kept () ; Lwt.return_unit ) )

(* one write that replaces more than that *)
let test_too_much_at_once =
  with_repo
    (with_setting Replaced_records.max_repo_size 2_000 (fun () ->
         let%lwt () = write [(rkey 3, Some (String.make 100_000 'x'))] in
         let%lwt finish = start_download () in
         let%lwt () = write (all (Fun.const None)) in
         if kept () > 2_000 then Alcotest.failf "%d bytes kept" (kept ()) ;
         expect_replaced finish ) )

(* the length of the second one is saved with a zero in it, and the third one has fewer
   characters than bytes *)
let test_sizes =
  with_repo (fun () ->
      let texts = ["abc"; String.make 256 'x'; "\u{e9}\u{1f98b}"] in
      let texts = List.mapi (fun i text -> (rkey i, text)) texts in
      let%lwt () =
        write (List.map (fun (rkey, text) -> (rkey, Some text)) texts)
      in
      let paths = List.map (fun (rkey, _) -> collection ^ "/" ^ rkey) texts in
      let%lwt {db; _} = load () in
      let%lwt sizes =
        Util.Sqlite.use_pool db.db (User_store.Queries.list_record_sizes paths)
      in
      let%lwt records =
        User_store.get_records_by_cids db (List.map fst sizes)
      in
      let sort sizes =
        List.sort compare
          (List.map (fun (cid, size) -> (Cid.to_string cid, size)) sizes)
      in
      Alcotest.(check (list (pair string int)))
        "sizes"
        (sort (List.map (fun (cid, data) -> (cid, Bytes.length data)) records))
        (sort sizes) ;
      Alcotest.(check int) "records" 3 (List.length sizes) ;
      Lwt.return_unit )

(* the same record is replaced twice, and only the first reader needs the first time *)
let test_replaced_twice () =
  Fun.flip Lwt.finalize forget_kept
  @@ fun () ->
  let data = Bytes.of_string "the same" in
  let record = (Cid.create Dcbor data, data) in
  let find reader = Replaced_records.find reader (fst record) in
  let first = Replaced_records.start_reading did in
  Replaced_records.add did [record] ;
  let second = Replaced_records.start_reading did in
  Replaced_records.add did [record] ;
  let both = kept () in
  Alcotest.(check (option bytes)) "first" (Some data) (find first) ;
  Replaced_records.stop_reading first ;
  Alcotest.(check int) "one left" (both / 2) (kept ()) ;
  Alcotest.(check (option bytes)) "second" (Some data) (find second) ;
  Replaced_records.stop_reading second ;
  check_nothing_kept () ;
  Lwt.return_unit

(* one repo can't push out what's kept for another one *)
let test_too_much_in_total () =
  Fun.flip Lwt.finalize forget_kept
  @@ fun () ->
  let blocks n size =
    List.init n (fun i ->
        let data = Bytes.make size (Char.chr i) in
        (Cid.create Dcbor data, data) )
  in
  let small = blocks 3 100 and large = blocks 200 1000 in
  let find reader (cid, _) = Replaced_records.find reader cid <> None in
  with_setting Replaced_records.max_total_size 100_000
    (fun () ->
      let reader = Replaced_records.start_reading "a" in
      let other = Replaced_records.start_reading "b" in
      let late = Replaced_records.start_reading "c" in
      Replaced_records.add "a" small ;
      Replaced_records.add "b" large ;
      Replaced_records.add "c" small ;
      Replaced_records.add "nobody reads" large ;
      Alcotest.(check bool) "limited" true (kept () <= 100_000) ;
      Alcotest.(check bool) "small" true (List.for_all (find reader) small) ;
      Alcotest.(check bool) "late" true (List.for_all (find late) small) ;
      Alcotest.(check bool) "oldest" false (find other (List.hd large)) ;
      Alcotest.(check bool) "newest" true (find other (List.nth large 199)) ;
      List.iter Replaced_records.stop_reading [reader; other; late] ;
      Replaced_records.stop_reading late ;
      check_nothing_kept () ;
      Lwt.return_unit )
    ()

let export () = Lwt.bind (start_download ()) (fun finish -> finish ())

let import ?(before_replacing = fun () -> Lwt.return_unit) car =
  let%lwt repo = load () in
  let key = Kleidos.derive_pubkey repo.key in
  let signing_keys _ =
    Lwt.return Repository.{current= key; earlier= (fun () -> Lwt.return [])}
  in
  let before_replacing ~record_count:_ _ = before_replacing () in
  match%lwt
    Repository.import_car ~signing_keys ~before_replacing repo
      (Lwt_seq.return car)
  with
  | Ok _ ->
      Lwt.return_unit
  | Error exn ->
      raise exn

(* that replaces everything, so what's going on can't be finished, but it must not
   look as if it were complete either *)
let test_import =
  with_repo (fun () ->
      let%lwt () = write [(rkey 1, Some "second")] in
      let%lwt same = export () in
      let%lwt () = write (all (fun _ -> Some "third")) in
      let%lwt finish = start_download () in
      let%lwt () = import same in
      let%lwt () = expect_replaced finish in
      let%lwt car = export () in
      let%lwt () = check_repo car in
      (* the same one again doesn't change anything *)
      let%lwt finish = start_download () in
      let%lwt () = import same in
      let%lwt car = finish () in
      let%lwt () = check_repo car in
      (* a download that's started meanwhile waits for it *)
      let%lwt () = write (all (fun _ -> Some "fourth")) in
      let%lwt {db; _} = User_store.connect did in
      let promise, resolver = Lwt.wait () in
      let holding = ref Lwt.return_unit in
      (* keeps it waiting for the database *)
      let before_replacing () =
        holding := Util.Sqlite.use_pool db (fun _ -> Lwt_result.ok promise) ;
        Lwt.return_unit
      in
      let importing = import ~before_replacing same in
      let%lwt download, is_waiting =
        Lwt.finalize
          (fun () ->
            let%lwt () = wait_until (fun () -> Lwt.is_sleeping !holding) in
            let download = start_download () in
            let%lwt is_waiting = is_waiting download in
            Lwt.return (download, is_waiting) )
          (fun () ->
            Lwt.wakeup_later resolver () ;
            !holding )
      in
      let%lwt finish = download in
      let%lwt () = importing in
      let%lwt root, _ = read_blocks same in
      let%lwt car = finish () in
      Alcotest.(check bool) "waits" true is_waiting ;
      check_repo ~commit:(Cid.to_string root) car )

(* an older copy, and then the one that was there at the start of the download again. the
   commit is the same then, but not everything could be read in between *)
let test_imported_twice =
  with_repo (fun () ->
      (* its place in the tree is in the root, which is read long before the record *)
      let%lwt {db; commit; _} = load () in
      let mst : Repository.Mst.t =
        {blockstore= db; root= (snd (Option.get commit)).data}
      in
      let%lwt in_root =
        Lwt_list.filter_s
          (fun i ->
            let%lwt _, nodes =
              Repository.Mst.find_with_path mst (collection ^ "/" ^ rkey i)
            in
            Lwt.return (List.length nodes = 1) )
          (List.init (count - 200) (fun i -> 200 + i))
      in
      let%lwt older = export () in
      let%lwt () = write [(rkey (List.hd in_root), Some "changed")] in
      let%lwt newest = export () in
      let%lwt commit = current_commit () in
      let download n =
        let%lwt () = import newest in
        let%lwt repo, close = Repository.open_for_export did in
        let received = Buffer.create 100_000 in
        Lwt.finalize
          (fun () ->
            let stream = Repository.export_car repo in
            let%lwt stream = read received n stream in
            match%lwt
              let%lwt () = import older in
              let%lwt stream = read received 1 stream in
              let%lwt () = import newest in
              read received (-1) stream
            with
            | _ ->
                let%lwt () = check_repo ~commit (Buffer.to_bytes received) in
                Lwt.return 0
            | exception Repository.Commit_replaced ->
                Lwt.return 1 )
          close
      in
      let%lwt cut_off =
        Lwt_list.map_s download (List.init 15 (fun i -> 3 * i))
      in
      if not (List.mem 1 cut_off) then Alcotest.fail "never cut off" ;
      Lwt.return_unit )

(* as before, only what's missing is left out of a repo that's damaged *)
let test_damaged =
  with_repo (fun () ->
      let damaged = List.map (fun i -> collection ^ "/" ^ rkey i) [100; 200] in
      let%lwt {db; _} = User_store.connect did in
      let%lwt () =
        Lwt_list.iter_s
          (fun path ->
            Util.Sqlite.use_pool db (User_store.Queries.delete_record path) )
          damaged
      in
      let%lwt car = export () in
      let%lwt ((_, blocks) as contents) = read_blocks car in
      let _, leaves = nodes_and_leaves blocks (commit_of contents).data in
      Alcotest.(check (list string))
        "missing" damaged
        ( List.filter (fun (_, cid) -> not (Block_map.has cid blocks)) leaves
        |> List.map fst ) ;
      (* rebuilding it takes those out of the tree *)
      let%lwt finish = start_download () in
      let%lwt repo = load () in
      let%lwt cid, _ = Repository.rebuild_mst repo |> Lwt_result.get_exn in
      let%lwt () = expect_replaced finish in
      current :=
        List.fold_left
          (fun records path -> String_map.remove path records)
          !current damaged ;
      add_commit cid ;
      let%lwt car = export () in
      check_repo ~commit:(Cid.to_string cid) car )

let body res =
  let%lwt body = Dream.body res in
  if Dream.status res <> `OK then Alcotest.fail body ;
  Lwt.return (Bytes.of_string body)

let get_record path =
  match String.split_on_char '/' path with
  | [collection; rkey] ->
      let%lwt res =
        get Api.Sync.GetRecord.handler
          [("did", did); ("collection", collection); ("rkey", rkey)]
      in
      Lwt.bind (body res) read_blocks
  | _ ->
      assert false

(* looks the record up in what was returned, and compares it with what the repo had
   at the commit that was returned *)
let check_record path =
  let%lwt ((root, blocks) as contents) = get_record path in
  let mst =
    Mem_mst.create
      (Mist.Storage.Memory_blockstore.create ~blocks ())
      (commit_of contents).data
  in
  let%lwt cid, nodes = Mem_mst.find_with_path mst path in
  let text =
    Option.map (fun cid -> text_of (Option.get (Block_map.get cid blocks))) cid
  in
  Alcotest.(check int)
    "nothing else"
    (1 + List.length nodes + Bool.to_int (cid <> None))
    (Block_map.size blocks) ;
  let%lwt expected = records_at (Cid.to_string root) in
  Alcotest.(check (option string)) path (String_map.find_opt path expected) text ;
  Lwt.return text

let test_records =
  with_repo (fun () ->
      let%lwt () =
        String_map.bindings !current
        |> Lwt_list.iter_s (fun (path, text) ->
            let%lwt found = check_record path in
            Alcotest.(check (option string)) path (Some text) found ;
            Lwt.return_unit )
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun path ->
            let%lwt found = check_record path in
            Alcotest.(check (option string)) path None found ;
            Lwt.return_unit )
          [ collection ^ "/0"
          ; collection ^ "/000100x"
          ; collection ^ "/zzz"
          ; "a.b.c/self"
          ; "zzz.b.c/self" ]
      in
      let%lwt () = write (all (Fun.const None)) in
      let%lwt found = check_record (collection ^ "/000100") in
      Alcotest.(check (option string)) "empty repo" None found ;
      Lwt.return_unit )

(* the commit comes first, and only once if it's asked for too *)
let test_blocks =
  with_repo (fun () ->
      let%lwt ({commit; _} as repo) = load () in
      let commit_cid, ({data; _} : User_store.Types.signed_commit) =
        Option.get commit
      in
      let%lwt record =
        Repository.get_record_cid repo (collection ^ "/" ^ rkey 1)
      in
      let get_blocks cids =
        let%lwt res =
          get Api.Sync.GetBlocks.handler
            [ ("did", did)
            ; ("cids", String.concat "&cids=" (List.map Cid.to_string cids)) ]
        in
        let%lwt car = body res in
        let%lwt roots, blocks = Car.read_car_stream (Lwt_seq.return car) in
        let%lwt blocks = Lwt_seq.to_list blocks in
        let to_strings = List.map Cid.to_string in
        Alcotest.(check (list string))
          "root"
          [Cid.to_string commit_cid]
          (to_strings roots) ;
        Alcotest.(check string)
          "first" (Cid.to_string commit_cid)
          (Cid.to_string (fst (List.hd blocks))) ;
        Alcotest.(check (slist string compare))
          "blocks"
          (List.sort_uniq compare (to_strings (commit_cid :: cids)))
          (to_strings (List.map fst blocks)) ;
        Lwt.return_unit
      in
      let%lwt () = get_blocks [data; Option.get record] in
      let%lwt () = get_blocks [commit_cid] in
      let%lwt () = get_blocks [data; commit_cid; data] in
      let unknown i = Cid.create Dcbor (Bytes.of_string i) in
      let asked = List.map unknown ["1"; "2"; "3"; "4"; "2"; "1"] in
      let%lwt res =
        get Api.Sync.GetBlocks.handler
          [ ("did", did)
          ; ( "cids"
            , List.map Cid.to_string ((data :: asked) @ [commit_cid])
              |> String.concat "&cids=" ) ]
      in
      Alcotest.(check int) "status" 400 (Dream.status_to_int (Dream.status res)) ;
      let%lwt message = Dream.body res in
      Alcotest.(check string)
        "names each of them once"
        ( List.take 4 asked |> List.map Cid.to_string |> String.concat ", "
        |> Printf.sprintf
             {|{"error":"BlockNotFound","message":"missing the following blocks: %s"}|}
        )
        message ;
      Lwt.return_unit )

(* readers of all kinds next to someone who writes all the time *)
let test_busy =
  with_repo (fun () ->
      let is_done = ref false and commits = ref 0 in
      let rec keep_writing () =
        let change () =
          let i = Random.int count in
          (* only a few of them matter for the other tests *)
          let i = if Random.bool () then i else 10 * Random.int 3 in
          let is_there = String_map.mem (collection ^ "/" ^ rkey i) !current in
          if is_there && Random.int 3 = 0 then (rkey i, None)
          else (rkey i, Some (string_of_int (Random.bits ())))
        in
        let changes = List.init (1 + Random.int 5) (fun _ -> change ()) in
        let%lwt () =
          write (List.sort_uniq (fun (a, _) (b, _) -> compare a b) changes)
        in
        incr commits ;
        if !is_done then Lwt.return_unit else keep_writing ()
      in
      let rec repeat n f =
        if n = 0 then Lwt.return_unit
        else
          let%lwt () = f () in
          repeat (n - 1) f
      in
      let download () =
        let%lwt res = get Api.Sync.GetRepo.handler [("did", did)] in
        Lwt.bind (body res) (fun car -> check_repo car)
      in
      let read_record () =
        let%lwt _ =
          check_record (collection ^ "/" ^ rkey (10 * Random.int 3))
        in
        Lwt.return_unit
      in
      let get_blocks () =
        let%lwt {commit; _} = load () in
        let data = (snd (Option.get commit)).data in
        let%lwt res =
          get Api.Sync.GetBlocks.handler
            [("did", did); ("cids", Cid.to_string data)]
        in
        let%lwt root, blocks = Lwt.bind (body res) read_blocks in
        Alcotest.(check bool) "has it" true (Block_map.has data blocks) ;
        Alcotest.(check bool) "has the root" true (Block_map.has root blocks) ;
        Lwt.return_unit
      in
      let writing = keep_writing () in
      let%lwt () =
        Lwt.join
          [ repeat 5 download
          ; repeat 5 download
          ; repeat 5 download
          ; repeat 50 read_record
          ; repeat 50 get_blocks ]
      in
      is_done := true ;
      let%lwt () = writing in
      if !commits < 10 then Alcotest.failf "only %d commits" !commits ;
      Lwt.return_unit )

let drop_read_ahead () =
  while Hashtbl.length Util.Read_ahead.kept > 0 do
    Util.Read_ahead.drop_oldest ()
  done

(* what a client gets that's so slow that what was read ahead for it is often dropped.
   [between] is called after each piece *)
let receive ?(between = fun _ -> Lwt.return_unit) car =
  let t = Car_response.create car in
  let received = Buffer.create 100_000 in
  let rec go n =
    match%lwt Car_response.next_piece t with
    | Some piece ->
        Buffer.add_string received piece ;
        if Random.int 3 > 0 then drop_read_ahead () ;
        let%lwt () = between n in
        go (n + 1)
    | None ->
        Lwt.return (Buffer.to_bytes received)
  in
  Lwt.finalize
    (fun () -> go 1)
    (fun () -> Car_response.forget t ; Lwt.return_unit)

let receive_repo ?between () =
  let%lwt repo, close = Repository.open_for_export did in
  Lwt.finalize (fun () -> receive ?between (Repository.export repo)) close

let check_same what expected received =
  Alcotest.(check int)
    (what ^ ", length") (Bytes.length expected) (Bytes.length received) ;
  Alcotest.(check bool) what true (Bytes.equal expected received)

(* also has records that don't fit into a part *)
let write_large () =
  write
    (List.init 5 (fun i ->
         (rkey (i * 90), Some (String.make (1_000 * (i + 1)) 'x')) ) )

let test_dropped =
  with_repo (fun () ->
      let%lwt () = write_large () in
      let%lwt expected = export () in
      let%lwt received = receive_repo () in
      check_same "unchanged" expected received ;
      let%lwt received =
        receive_repo () ~between:(function
          | 5 ->
              write (all (fun i -> Some ("second " ^ rkey i)))
          | 20 ->
              write [(rkey 399, Some "third")]
          | 40 ->
              write (all (Fun.const None))
          | _ ->
              Lwt.return_unit )
      in
      check_same "changed" expected received ;
      let%lwt expected = export () in
      let%lwt received = receive_repo () in
      check_same "empty" expected received ;
      Alcotest.(check int) "read ahead" 0 !Util.Read_ahead.total_size ;
      Lwt.return_unit )

(* a single node can have all records of a repo. unless it's dropped, it isn't read again
   for each part *)
let test_large_node =
  with_repo (fun () ->
      let%lwt () = write (all (Fun.const None)) in
      let rkeys =
        Seq.ints count |> Seq.map rkey
        |> Seq.filter (fun rkey ->
            Mist.Util.leading_zeros_on_hash (collection ^ "/" ^ rkey) = 0 )
        |> Seq.take 100 |> List.of_seq
      in
      let%lwt () = write (List.map (fun rkey -> (rkey, Some rkey)) rkeys) in
      let%lwt expected = export () in
      let%lwt {db; commit; _} = load () in
      let root = (snd (Option.get commit)).data in
      (* nothing notices that it's gone, unless it's needed *)
      let receive ~is_dropped =
        let%lwt repo, close = Repository.open_for_export did in
        let t = Car_response.create (Repository.export repo) in
        let received = Buffer.create 10_000 in
        let rec go () =
          match%lwt Car_response.next_piece t with
          | Some piece ->
              Buffer.add_string received piece ;
              if is_dropped then drop_read_ahead () ;
              go ()
          | None ->
              Lwt.return (Buffer.to_bytes received)
        in
        Lwt.finalize
          (fun () ->
            let%lwt first = Car_response.next_piece t in
            Buffer.add_string received (Option.get first) ;
            let%lwt node = User_store.get_bytes db root in
            let%lwt _ = User_store.delete_block db root in
            let%lwt received = go () in
            let%lwt _ = User_store.put_block db root (Option.get node) in
            Lwt.return received )
          (fun () -> Car_response.forget t ; close ())
      in
      let%lwt received = receive ~is_dropped:false in
      check_same "repo" expected received ;
      match%lwt receive ~is_dropped:true with
      | _ ->
          Alcotest.fail "the node is needed again"
      | exception Repository.Commit_replaced ->
          Lwt.return_unit )

(* parts have a certain number of bytes and blocks at most, but at least one block. what
   follows is kept, with its size *)
let test_parts =
  with_repo (fun () ->
      let%lwt t = load () in
      let check name ~sizes ~expected =
        let blocks =
          List.mapi
            (fun i size ->
              let data = Bytes.make size (Char.chr i) in
              (Cid.create Dcbor data, data) )
            sizes
        in
        let read =
          Repository.read_part t
            ~in_turn:(fun f -> f ())
            ~on_missing:(fun _ -> Alcotest.fail "missing")
            ~items_after:(fun position ->
              List.mapi
                (fun i (cid, data) ->
                  (Repository.Block (cid, data), i + 1, Fun.const (100 * i)) )
                blocks
              |> List.drop position |> Lwt_seq.of_list )
        in
        let rec go parts (place : int Repository.place) =
          let start = place.position in
          let%lwt {chunks; size; after} = read place in
          let car = Bytes.concat Bytes.empty chunks in
          Alcotest.(check int) "size" (Bytes.length car) size ;
          let next =
            Option.map
              (fun (place : _ Repository.place) ->
                (place.position, Repository.size_of_place place) )
              after
          in
          let count =
            Option.fold next ~none:(List.length blocks) ~some:fst - start
          in
          let root = fst (List.hd blocks) in
          let%lwt expected =
            List.drop start blocks |> List.take count |> Lwt_seq.of_list
            |> Car.blocks_to_car root
          in
          let received = Bytes.cat (Car.header root) car in
          Alcotest.(check bool) "blocks" true (Bytes.equal expected received) ;
          let parts = (count, Option.map snd next) :: parts in
          match after with
          | None ->
              Lwt.return (List.rev parts)
          | Some place ->
              go parts place
        in
        let%lwt parts = go [] {position= 0; next= None} in
        Alcotest.(check (list (pair int (option int)))) name expected parts ;
        Lwt.return_unit
      in
      let sizes n size = List.init n (Fun.const size) in
      let%lwt () = check "one" ~sizes:[10] ~expected:[(1, None)] in
      let%lwt () =
        check "large ones"
          ~sizes:[5000; 1; 5000; 5000; 1; 1]
          ~expected:
            [ (1, Some 6201)
            ; (1, Some 6200)
            ; (1, Some 6300)
            ; (1, Some 1502)
            ; (2, None) ]
      in
      let%lwt () =
        check "as many as fit" ~sizes:(sizes 7 800)
          ~expected:[(2, Some 2000); (2, Some 2200); (2, Some 2400); (1, None)]
      in
      check "small ones" ~sizes:(sizes 40 10)
        ~expected:[(15, Some 5150); (15, Some 5000); (10, None)] )

(* there's no empty piece if everything that follows gets lost *)
let test_lost_end =
  with_repo (fun () ->
      let%lwt repo, close = Repository.open_for_export did in
      let t = Car_response.create (Repository.export repo) in
      let rec read_part () =
        let%lwt _ = Car_response.next_piece t in
        if Option.is_some !(t.part) then read_part () else Lwt.return_unit
      in
      let%lwt () = read_part () in
      drop_read_ahead () ;
      let%lwt {db; _} = load () in
      let%lwt () = Util.Sqlite.use_pool db.db User_store.Queries.clear_mst in
      let%lwt () =
        Lwt_list.iter_s
          (fun i ->
            Util.Sqlite.use_pool db.db
              (User_store.Queries.delete_record (collection ^ "/" ^ rkey i)) )
          (List.init count Fun.id)
      in
      let%lwt piece = Car_response.next_piece t in
      Alcotest.(check (option string)) "end" None piece ;
      Car_response.forget t ;
      close () )

(* takes all [turns] until the function that's returned is called *)
let take_turns (turns : Util.Turns.t) =
  let taken =
    List.init turns.max (fun i ->
        Util.Turns.create_turn turns ~owner:(Printf.sprintf "test %d" i) )
  in
  let%lwt () = Lwt_list.iter_s Util.Turns.start taken in
  Lwt.return (fun () -> List.iter Util.Turns.stop taken)

(* what's read ahead for downloads that wait for a turn doesn't stay in memory either *)
let test_dropped_while_waiting =
  with_repo (fun () ->
      let%lwt expected = export () in
      let%lwt repo, close = Repository.open_for_export did in
      let t = Car_response.create (Repository.export repo) in
      let received = Buffer.create 10_000 in
      (* what's kept is all counted *)
      let check_size () =
        let size_after = Option.fold ~none:0 ~some:Repository.size_of_place in
        let size =
          match (!(t.part), !(t.place)) with
          | Some {size; after; _}, Some {next; _} ->
              Alcotest.(check bool) "only kept once" true (Option.is_none next) ;
              size + size_after after
          | _, place ->
              size_after place
        in
        Alcotest.(check int) "kept" size !Util.Read_ahead.total_size
      in
      let next () =
        match%lwt Car_response.next_piece t with
        | Some piece ->
            check_size () ;
            Buffer.add_string received piece ;
            Lwt.return_true
        | None ->
            Lwt.return_false
      in
      let rec read_part () =
        let%lwt _ = next () in
        if Option.is_some !(t.part) then read_part () else Lwt.return_unit
      in
      let%lwt () = read_part () in
      let is_kept () =
        match !(t.place) with
        | Some {next; _} ->
            Option.is_some next
        | None ->
            Alcotest.fail "already at the end"
      in
      let%lwt stop = take_turns Repository.export_turns in
      let waiting = next () in
      let%lwt () = Lwt_unix.sleep 0.05 in
      Alcotest.(check bool) "waits" true (Lwt.is_sleeping waiting) ;
      Alcotest.(check bool) "kept" true (is_kept ()) ;
      drop_read_ahead () ;
      Alcotest.(check bool) "dropped" false (is_kept ()) ;
      (* others don't have to wait for whole repos *)
      let request handler query =
        let%lwt res = get handler (("did", did) :: query) in
        Lwt.map ignore (body res)
      in
      let%lwt () =
        request Api.Sync.GetRecord.handler
          [("collection", collection); ("rkey", rkey 1)]
      in
      let root, _ = Option.get repo.commit in
      let%lwt () =
        request Api.Sync.GetBlocks.handler [("cids", Cid.to_string root)]
      in
      Alcotest.(check bool) "still waits" true (Lwt.is_sleeping waiting) ;
      stop () ;
      let%lwt _ = waiting in
      let rec go () = if%lwt next () then go () else Lwt.return_unit in
      let%lwt () = go () in
      check_same "repo" expected (Buffer.to_bytes received) ;
      Car_response.forget t ;
      Alcotest.(check int) "read ahead" 0 !Util.Read_ahead.total_size ;
      close () )

(* a proof is read in one turn, and sent without another one, unless it was dropped *)
let test_proof_turns =
  with_repo (fun () ->
      (* this one has several parts *)
      let%lwt () = write_large () in
      let record = [("collection", collection); ("rkey", rkey 360)] in
      let%lwt expected =
        let%lwt res = get Api.Sync.GetRecord.handler (("did", did) :: record) in
        body res
      in
      let%lwt repo, close = Repository.load_for_reading did in
      let path = collection ^ "/" ^ rkey 360 in
      let%lwt car = Repository.prove_record repo path in
      let%lwt dropped = Repository.prove_record repo path in
      let%lwt stop = take_turns Repository.lookup_turns in
      let read car () =
        let t = Car_response.create car in
        let rec go received =
          match%lwt Car_response.next_piece t with
          | Some piece ->
              if car == dropped then drop_read_ahead () ;
              go (received ^ piece)
          | None ->
              Car_response.forget t ;
              Lwt.return (Bytes.of_string received)
        in
        go ""
      in
      let%lwt received = Lwt_unix.with_timeout 1. (read car) in
      check_same "proof" expected received ;
      let waiting = read dropped () in
      let%lwt () = Lwt_unix.sleep 0.1 in
      Alcotest.(check bool) "waits" true (Lwt.is_sleeping waiting) ;
      stop () ;
      let%lwt received = waiting in
      check_same "proof" expected received ;
      close () )

(* someone who asks for a lot at once doesn't keep others waiting *)
let test_other_networks =
  with_repo (fun () ->
      let%lwt repo, close = Repository.load_for_reading did in
      let check name ask =
        let order = ref [] in
        let start who ip =
          let%lwt () = ask ip in
          order := who :: !order ;
          Lwt.return_unit
        in
        let many =
          List.init 60 (fun i ->
              start "many" (Printf.sprintf "2001:db8:1:%x::1" (i mod 20)) )
        in
        let others = List.map (start "other") ["2001:db8:2::1"; "10.0.0.1"] in
        let%lwt () = Lwt.join (many @ others) in
        let last =
          List.rev !order
          |> List.mapi (fun i who -> (i, who))
          |> List.filter (fun (_, who) -> who = "other")
          |> List.map fst |> List.fold_left max 0
        in
        if last > 15 then
          Alcotest.failf "%s: had to wait for %d of 60" name last ;
        Lwt.return_unit
      in
      let%lwt () =
        check "proofs" (fun ip ->
            let%lwt _ =
              Repository.prove_record repo ~ip (collection ^ "/" ^ rkey 1)
            in
            Lwt.return_unit )
      in
      let%lwt () =
        check "blocks" (fun ip ->
            let data = (snd (Repository.commit_of repo)).data in
            let%lwt _ = receive (Repository.blocks_car repo ~ip [data]) in
            Lwt.return_unit )
      in
      let%lwt () =
        check "repos" (fun ip ->
            (* the first part of it *)
            Lwt.map ignore (Repository.export_car repo ~ip ()) )
      in
      let%lwt () = close () in
      (* also if what's asked for can't be read at the moment *)
      let stuck, go_on = Lwt.wait () in
      let check (in_turn : ip:string -> (unit -> unit Lwt.t) -> unit Lwt.t) =
        let slow =
          List.init 20 (fun _ -> in_turn ~ip:"10.0.0.1" (fun () -> stuck))
        in
        let same = in_turn ~ip:"10.0.0.1" Lwt.return in
        let%lwt () =
          Lwt_unix.with_timeout 0.1 (fun () ->
              in_turn ~ip:"10.0.0.2" Lwt.return )
        in
        Alcotest.(check bool) "has to wait" true (Lwt.is_sleeping same) ;
        let%lwt () = same in
        Alcotest.(check bool)
          "they go on" true
          (List.for_all Lwt.is_sleeping slow) ;
        Lwt.return slow
      in
      let%lwt lookups =
        check (fun ~ip f -> Repository.with_lookup_turn ~ip f)
      in
      let%lwt exports =
        check (fun ~ip f -> Repository.with_export_turn ~ip f)
      in
      Lwt.wakeup_later go_on () ;
      let%lwt () = Lwt.join (lookups @ exports) in
      Alcotest.(check int)
        "no turns left" 0
        (List.length
           (Repository.export_turns.running @ Repository.lookup_turns.running) ) ;
      Lwt.return_unit )

(* if the repo is replaced before anything was sent, the response has the new one *)
let test_replaced_early =
  with_repo (fun () ->
      let%lwt older = export () in
      let record = [("collection", collection); ("rkey", rkey 1)] in
      let request handler query =
        let%lwt res = get handler (("did", did) :: query) in
        let status = Dream.status_to_int (Dream.status res) in
        if status = 200 then Lwt.map (fun body -> (status, body)) (body res)
        else Lwt.return (status, Bytes.empty)
      in
      let%lwt older_proof = request Api.Sync.GetRecord.handler record in
      let%lwt () = write (all (fun i -> Some ("second " ^ rkey i))) in
      let%lwt {commit; _} = load () in
      let data = (snd (Option.get commit)).data in
      let%lwt stop_exports = take_turns Repository.export_turns in
      let%lwt stop_lookups = take_turns Repository.lookup_turns in
      let download = request Api.Sync.GetRepo.handler [] in
      let proof = request Api.Sync.GetRecord.handler record in
      let blocks =
        request Api.Sync.GetBlocks.handler [("cids", Cid.to_string data)]
      in
      let%lwt () = Lwt_unix.sleep 0.1 in
      Alcotest.(check bool)
        "all wait" true
        (List.for_all Lwt.is_sleeping [download; proof; blocks]) ;
      let%lwt () = import older in
      stop_exports () ;
      stop_lookups () ;
      let%lwt status, received = download in
      Alcotest.(check int) "status" 200 status ;
      check_same "repo" older received ;
      let%lwt status, received = proof in
      Alcotest.(check int) "status" 200 status ;
      check_same "proof" (snd older_proof) received ;
      let%lwt status, _ = blocks in
      Alcotest.(check int) "isn't there anymore" 400 status ;
      (* but not again and again *)
      let loaded = ref 0 and closed = ref 0 in
      let load _ =
        incr loaded ;
        Lwt.return ((), fun () -> incr closed ; Lwt.return_unit)
      in
      let%lwt () =
        let car : int Repository.car =
          let next =
            {Repository.items= Lwt_seq.empty; size= 1000; is_read= false}
          in
          { start= {position= 0; next= Some next}
          ; read= (fun _ -> Lwt.fail Repository.Commit_replaced) }
        in
        let%lwt res =
          Car_response.respond ~did ~load (fun () -> Lwt.return car)
        in
        let%lwt body = Dream.body res in
        Alcotest.(check (pair int string))
          "try again later"
          ( 503
          , {|{"error":"NotEnoughResources","message":"the repo is being replaced, try again later"}|}
          )
          (Dream.status_to_int (Dream.status res), body) ;
        Lwt.return_unit
      in
      Alcotest.(check (pair int int)) "attempts" (3, 3) (!loaded, !closed) ;
      Alcotest.(check int) "read ahead" 0 !Util.Read_ahead.total_size ;
      Lwt.return_unit )

(* the connection of a download can be closed while its client is waited for *)
let test_closed_reader =
  with_repo (fun () ->
      let%lwt expected = export () in
      let times = ref 0 in
      let between n =
        match Hashtbl.find_opt User_store.readers did with
        | Some {store; reads_from; _} when n mod 20 = 0 ->
            incr times ;
            let%lwt () = Util.Closable.close_now store.db.closable in
            if n mod 40 = 0 then Util.Closable.close_now reads_from.db.closable
            else Lwt.return_unit
        | Some _ ->
            Lwt.return_unit
        | None ->
            Alcotest.fail "no reader"
      in
      let%lwt received = receive_repo ~between () in
      check_same "repo" expected received ;
      if !times < 5 then Alcotest.failf "only closed %d times" !times ;
      Lwt.return_unit )

(* what it had before was read from the database of an account that's gone *)
let test_deleted_account =
  with_repo (fun () ->
      let between = function
        | 20 ->
            let {User_store.store; _} = Hashtbl.find User_store.readers did in
            let%lwt () = Util.Closable.close_now store.db.closable in
            User_store.with_closed did (fun () ->
                Lwt.return (User_store.delete_files did) )
        | _ ->
            Lwt.return_unit
      in
      let%lwt () =
        match%lwt receive_repo ~between () with
        | _ ->
            Alcotest.fail "should have been cut off"
        | exception Errors.InvalidRequestError ("RepoNotFound", _) ->
            Lwt.return_unit
      in
      let file = Util.Constants.user_db_filepath did in
      Alcotest.(check bool) "still gone" false (Sys.file_exists file) ;
      Lwt.return_unit )

(* a part that was started can't be finished with something else *)
let test_dropped_and_imported =
  with_repo (fun () ->
      let%lwt older = export () in
      let%lwt () = write (all (fun i -> Some ("second " ^ rkey i))) in
      let%lwt newest = export () in
      let is_cut_off n =
        let between i =
          if i = n then (
            let%lwt () = import older in
            drop_read_ahead () ; import newest )
          else Lwt.return_unit
        in
        match%lwt receive_repo ~between () with
        | received ->
            check_same "repo" newest received ;
            Lwt.return false
        | exception Repository.Commit_replaced ->
            Lwt.return true
      in
      (* blocks that are there again can still be read *)
      let%lwt _ = Lwt_list.map_s is_cut_off [1; 2; 3; 10; 50; 100] in
      let between = function 10 -> import older | _ -> Lwt.return_unit in
      let%lwt () =
        match%lwt receive_repo ~between () with
        | _ ->
            Alcotest.fail "should have been cut off"
        | exception Repository.Commit_replaced ->
            Lwt.return_unit
      in
      check_nothing_kept () ; Lwt.return_unit )

(* if records get lost, the rest of the part that had them would be shifted *)
let test_dropped_and_damaged =
  with_repo (fun () ->
      let%lwt whole = export () in
      let lose_half () =
        let%lwt {db; _} = load () in
        Lwt_list.iter_s
          (fun i ->
            Util.Sqlite.use_pool db.db
              (User_store.Queries.delete_record (collection ^ "/" ^ rkey i)) )
          (List.init (count / 2) (fun i -> 2 * i))
      in
      let is_cut_off n =
        let%lwt () = import whole in
        let between i =
          if i = n then (drop_read_ahead () ; lose_half ()) else Lwt.return_unit
        in
        match%lwt receive_repo ~between () with
        | received ->
            let%lwt _, blocks = Car.read_car_stream (Lwt_seq.return received) in
            let%lwt () =
              Lwt_seq.iter
                (fun (cid, data) ->
                  Alcotest.(check string)
                    "content" (Cid.to_string cid)
                    (Cid.to_string (Cid.create Dcbor data)) )
                blocks
            in
            Lwt.return false
        | exception Repository.Commit_replaced ->
            Lwt.return true
      in
      let%lwt cut_off = Lwt_list.map_s is_cut_off [100; 101; 102; 103; 104] in
      (* it can also have been at the end of a part *)
      let count = List.length (List.filter Fun.id cut_off) in
      if count < 3 then Alcotest.failf "%d of 5 cut off" count ;
      Lwt.return_unit )

(* single blocks, and a record with what proves it, while everything is deleted *)
let test_dropped_blocks =
  with_repo (fun () ->
      let%lwt () = write_large () in
      let%lwt repo = load () in
      let%lwt all_records = User_store.get_all_record_cids repo.db in
      let%lwt _, blocks =
        let%lwt car = export () in
        Car.read_car_stream (Lwt_seq.return car)
      in
      let%lwt blocks = Lwt_seq.to_list blocks in
      let path = collection ^ "/" ^ rkey 360 in
      let request handler query =
        let%lwt res = get handler (("did", did) :: query) in
        body res
      in
      let cids = List.map fst (List.tl blocks) |> List.sort_uniq Cid.compare in
      let query cids =
        [("cids", String.concat "&cids=" (List.map Cid.to_string cids))]
      in
      let record = [("collection", collection); ("rkey", rkey 360)] in
      let%lwt all_blocks = request Api.Sync.GetBlocks.handler (query cids) in
      let%lwt proof = request Api.Sync.GetRecord.handler record in
      let%lwt car_blocks =
        let%lwt _, blocks = Car.read_car_stream (Lwt_seq.return all_blocks) in
        Lwt_seq.to_list blocks
      in
      let to_strings blocks =
        List.map (fun (cid, _) -> Cid.to_string cid) blocks
      in
      Alcotest.(check (slist string compare))
        "blocks" (to_strings blocks) (to_strings car_blocks) ;
      let%lwt for_blocks, close_blocks = Repository.load_for_reading did in
      let%lwt for_proof, close_proof = Repository.load_for_reading did in
      let%lwt car = Repository.prove_record for_proof path in
      let between = function
        | 10 ->
            write (all (Fun.const None))
        | _ ->
            Lwt.return_unit
      in
      let%lwt received =
        receive ~between (Repository.blocks_car for_blocks cids)
      in
      check_same "blocks" all_blocks received ;
      let%lwt received = receive car in
      check_same "proof" proof received ;
      let%lwt missing = Repository.find_missing_blocks for_blocks cids in
      Alcotest.(check int) "missing" 0 (List.length missing) ;
      let%lwt () = close_blocks () in
      let%lwt () = close_proof () in
      check_nothing_kept () ;
      (* they're really gone now *)
      let%lwt res =
        get Api.Sync.GetBlocks.handler
          (("did", did) :: query [snd (List.hd all_records)])
      in
      Alcotest.(check int) "status" 400 (Dream.status_to_int (Dream.status res)) ;
      Lwt.return_unit )

(* requests that fail don't leave a reader behind *)
let test_refused =
  with_repo (fun () ->
      let check_refused status query handler =
        let%lwt res = get handler query in
        Alcotest.(check int)
          "status" status
          (Dream.status_to_int (Dream.status res)) ;
        check_nothing_kept () ;
        Lwt.return_unit
      in
      let record = [("collection", collection); ("rkey", rkey 1)] in
      let check_both status did =
        let%lwt () =
          check_refused status [("did", did)] Api.Sync.GetRepo.handler
        in
        check_refused status (("did", did) :: record) Api.Sync.GetRecord.handler
      in
      let%lwt () =
        check_refused 400
          (("did", "did:plc:nobody") :: record)
          Api.Sync.GetRecord.handler
      in
      let%lwt () = check_both 400 "../../etc/passwd" in
      let%lwt {db; _} = load () in
      let%lwt () =
        Util.Sqlite.use_pool db.db
          (User_store.Queries.delete_record (collection ^ "/" ^ rkey 1))
      in
      let%lwt () =
        check_refused 500 (("did", did) :: record) Api.Sync.GetRecord.handler
      in
      let%lwt () = Data_store.deactivate_actor did (Option.get !database) in
      check_both 400 did )

let () =
  let test name f =
    Alcotest.test_case name `Quick (fun () ->
        Lwt_main.run (Lwt_unix.with_timeout 60. f) )
  in
  Alcotest.run "repo downloads"
    [ ( "downloads"
      , [ test "records that are updated" test_updated
        ; test "records that are deleted" test_deleted
        ; test "records that are changed again and again" test_changed_often
        ; test "records that are created" test_created
        ; test "several at once" test_overlapping
        ; test "a write that's going on" test_wait_for_write
        ; test "a write that takes too long" test_wait_too_long
        ; test "a write that fails" test_failed_write
        ; test "the same record twice" test_replaced_twice
        ; test "a repo that's imported" test_import
        ; test "a repo that's imported twice" test_imported_twice
        ; test "a damaged repo" test_damaged ] )
    ; ( "slow clients"
      , [ test "what's read ahead is dropped" test_dropped
        ; test "sizes of parts" test_parts
        ; test "it's dropped while waiting for a turn"
            test_dropped_while_waiting
        ; test "all records in a single node" test_large_node
        ; test "a proof" test_proof_turns
        ; test "other networks" test_other_networks
        ; test "replaced before the start" test_replaced_early
        ; test "the database is closed" test_closed_reader
        ; test "the account is deleted" test_deleted_account
        ; test "a repo that's imported" test_dropped_and_imported
        ; test "a record that's lost" test_dropped_and_damaged
        ; test "everything that follows is lost" test_lost_end
        ; test "blocks" test_dropped_blocks ] )
    ; ( "limits"
      , [ test "too many replaced records" test_too_much
        ; test "too many at once" test_too_much_at_once
        ; test "sizes of records" test_sizes
        ; test "too many of all accounts" test_too_much_in_total ] )
    ; ( "requests"
      , [ test "records and what proves them" test_records
        ; test "blocks" test_blocks
        ; test "a busy account" test_busy
        ; test "refused ones" test_refused ] ) ]
