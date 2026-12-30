(* a repo that's being read has to be the one of a single commit, whatever is written
   to it meanwhile *)

open Pegasus
module Block_map = Mist.Storage.Block_map
module Mem_mst = Mist.Mst.Make (Mist.Storage.Memory_blockstore)
module String_map = Map.Make (String)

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
  let nodes, leaves =
    nodes_and_leaves blocks (commit_of contents).data
  in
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
  let%lwt rest = Lwt.bind (Repository.export_car repo) (read received 10) in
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
            let%lwt stream = Repository.export_car repo in
            let%lwt stream = read received n stream in
            let%lwt () = import older in
            let%lwt stream = read received 100 stream in
            let%lwt () = import newest in
            match%lwt read received (-1) stream with
            | _ ->
                let%lwt () = check_repo ~commit (Buffer.to_bytes received) in
                Lwt.return 0
            | exception Repository.Commit_replaced ->
                Lwt.return 1 )
          close
      in
      let%lwt cut_off =
        Lwt_list.map_s download (List.init 15 (fun i -> (100 * i) + 10))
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
      let _, leaves =
        nodes_and_leaves blocks
          (commit_of contents).data
      in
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
      get_blocks [data; commit_cid; data] )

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
