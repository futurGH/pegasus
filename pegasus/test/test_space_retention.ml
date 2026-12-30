(* what's only kept for a while. the clock is only changed for what's deleted, so everything
   else still happens now *)

open Alcotest
open Pegasus
open Lwt.Infix
open Space_requests
module Retention = Space.Retention
module Outbox = Space.Outbox
module Clock = Space.Clock
module Tid = Mist.Tid

let day = Util.Time.day

let set_time ms = Clock.now := fun () -> Util.Time.now_ms () + ms

(* [ms] from now, as far as that's about what's kept *)
let clean ?(ms = 0) db =
  set_time ms ;
  Lwt.finalize
    (fun () -> Retention.clean_all db)
    (fun () -> set_time 0 ; Lwt.return_unit)

(* or the account's database would be opened every day for nothing *)
let check_done ?(ms = 0) () =
  let now = Util.Time.now_ms () + ms in
  User_store.peek did
    (Store.list_outdated ~log_start:(Retention.log_start ~now)
       ~removed_by:(now - !Retention.removed_writer_age)
       ~deleted_by:(now - !Retention.deleted_space_age) )
  >|= function
  | Ok outdated ->
      check int "nothing is left to do" 0 (List.length outdated)
  | Error e ->
      fail e

let batch_size = !Retention.batch_size

let log_age = !Retention.log_age

let with_db f =
  with_db (fun db ->
      Lwt.finalize
        (fun () -> f db)
        (fun () ->
          Clock.now := Util.Time.now_ms ;
          Clock.sleep := Lwt_unix.sleep ;
          Retention.batch_size := batch_size ;
          Retention.log_age := log_age ;
          Tid.clock := Unix.gettimeofday ;
          Atomic.set Tid.last_timestamp 0 ;
          Lwt.return_unit ) )

(* everything in [f] is written this long ago *)
let ago ms f =
  Atomic.set Tid.last_timestamp 0 ;
  (Tid.clock := fun () -> Unix.gettimeofday () -. (Float.of_int ms /. 1000.)) ;
  Lwt.finalize f (fun () ->
      Tid.clock := Unix.gettimeofday ;
      Lwt.return_unit )

let in_store ?(did = did) f =
  let%lwt store = User_store.connect did in
  Util.Sqlite.use_pool store.db f

let execute ?did sql =
  in_store ?did (fun (module C : Caqti_lwt.CONNECTION) ->
      C.exec
        (Caqti_request.Infix.(Caqti_type.(unit ->. unit)) ~oneshot:true sql)
        () )

let query ?did sql : (string * string) list Lwt.t =
  in_store ?did (fun (module C : Caqti_lwt.CONNECTION) ->
      C.collect_list
        (Caqti_request.Infix.(Caqti_type.(unit ->* t2 string string))
           ~oneshot:true sql )
        () )

let pairs = list (pair string string)

let ops ?did space =
  query ?did
    (Printf.sprintf
       "SELECT path, idx || '' FROM space_op WHERE space = '%s' ORDER BY rev, \
        idx"
       space )

let paths_in_log ?did space = ops ?did space >|= List.map fst

let path n = Printf.sprintf "com.example.post/%03d" n

let numbered from upto = List.init (upto - from + 1) (fun i -> path (from + i))

let create_all db space paths =
  succeed db "applyWrites"
    (in_repo space (apply (List.map (fun path -> create_ path) paths)))
  >|= ignore

let list_ops ?(since = "") db space =
  succeed db "listRepoOps"
    (in_repo space (if since = "" then [] else [("since", `String since)]))

let latest db space = succeed db "getLatestCommit" (in_repo space [])

(* the log *)

let test_log db =
  let%lwt space = create_space db "one" in
  let%lwt other = create_space db "two" in
  let write space path = put db space path >|= ignore in
  let%lwt () = ago (40 * day) (fun () -> write space (path 1)) in
  let%lwt () = ago (31 * day) (fun () -> write space (path 2)) in
  let%lwt () = ago (29 * day) (fun () -> write space (path 3)) in
  let%lwt () = write space (path 4) in
  let%lwt () = write foreign (path 5) in
  let%lwt () = ago (40 * day) (fun () -> write other (path 6)) in
  let%lwt before = latest db space in
  let%lwt () = clean db in
  let check_log space expected =
    paths_in_log space >|= check (list string) space expected
  in
  let%lwt () = check_log space [path 3; path 4] in
  let%lwt () = check_log foreign [path 5] in
  (* also if nothing was written since *)
  let%lwt () = check_log other [] in
  let%lwt after = latest db space in
  check bool "the repo is the same" true (before = after) ;
  let%lwt () = check_paths db space (List.rev (numbered 1 4)) in
  let%lwt () = check_paths db other [path 6] in
  let%lwt () = check_done () in
  (* once more changes nothing *)
  let%lwt () = clean db in
  let%lwt () = check_log space [path 3; path 4] in
  (* it goes on like before *)
  let%lwt () = write other (path 7) in
  let%lwt () = check_log other [path 7] in
  let%lwt () = clean db ~ms:(28 * day) in
  let%lwt () = check_log space [path 4] in
  let%lwt () = clean db ~ms:(31 * day) in
  let%lwt () = check_log space [] in
  let%lwt () = check_log foreign [] in
  let%lwt () = write space (path 8) in
  let%lwt () = check_log space [path 8] in
  check_paths db space (path 8 :: List.rev (numbered 1 4))

(* the setting can be for longer than there have been computers, and a clock can be back at
   the start of its time *)
let test_log_forever db =
  let errors = Logs.err_count () in
  let%lwt space = create_space db "one" in
  let%lwt () = ago (50 * day) (fun () -> put db space (path 1) >|= ignore) in
  let check_log what expected =
    paths_in_log space >|= check (list string) what expected
  in
  let%lwt () = clean db ~ms:(-Util.Time.now_ms ()) in
  let%lwt () = check_log "in 1970" [path 1] in
  Retention.log_age := 36_500 * day ;
  let%lwt () = clean db in
  let%lwt () = check_log "a hundred years" [path 1] in
  check int "nothing went wrong" errors (Logs.err_count ()) ;
  Retention.log_age := day ;
  let%lwt () = clean db in
  check_log "a day" []

(* an app that was up to date before the oldest operation that's left finds out that it has
   missed something, since what it has got doesn't have the right hash *)
let test_apps db =
  let%lwt space = create_space db "one" in
  let get_rev () =
    latest db space >|= fun json -> text "rev" (member "commit" json)
  in
  let write_ago days path =
    let%lwt () = ago (days * day) (fun () -> put db space path >|= ignore) in
    get_rev ()
  in
  let%lwt first = write_ago 50 (path 1) in
  let%lwt _ = write_ago 40 (path 2) in
  let%lwt last_old = write_ago 35 (path 3) in
  let%lwt _ = write_ago 5 (path 4) in
  let hash_after ~known since =
    let%lwt page = list_ops db space ~since in
    let ops = Json.Util.to_list (member "ops" page) in
    let hash = Lthash.create () in
    let add path cid = Lthash.add hash (path ^ "/" ^ cid) in
    let%lwt records = list_records db space in
    let cid_of path =
      Json.Util.to_list (member "records" records)
      |> List.find (fun record ->
          text "collection" record ^ "/" ^ text "rkey" record = path )
      |> text "cid"
    in
    List.iter (fun path -> add path (cid_of path)) known ;
    List.iter
      (fun op ->
        add (text "collection" op ^ "/" ^ text "rkey" op) (text "cid" op) )
      ops ;
    let expected =
      member "data" (member "commit" page)
      |> Hermes.lex_bytes_of_yojson |> Result.get_ok
    in
    Lwt.return (Lthash.digest hash = expected)
  in
  let check_match what expected ~known since =
    hash_after ~known since >|= check bool what expected
  in
  let%lwt () = check_match "from the start" true ~known:(numbered 1 1) first in
  let%lwt () = clean db in
  let%lwt () = check_match "missed one" false ~known:(numbered 1 1) first in
  let%lwt () =
    check_match "has everything until then" true ~known:(numbered 1 3) last_old
  in
  let%lwt () = clean db ~ms:(60 * day) in
  let%lwt () =
    check_match "nothing is left" false ~known:(numbered 1 3) last_old
  in
  let%lwt last = get_rev () in
  check_match "nothing is new" true ~known:(numbered 1 4) last

(* a commit can have more operations than are deleted at once *)
let test_log_batches db =
  let%lwt space = create_space db "one" in
  let%lwt () = ago (50 * day) (fun () -> create_all db space (numbered 1 10)) in
  let%lwt () =
    ago (40 * day) (fun () -> create_all db space (numbered 11 13))
  in
  let%lwt () = create_all db space (numbered 14 20) in
  let%lwt () = ago (50 * day) (fun () -> put db foreign (path 1) >|= ignore) in
  let%lwt store = User_store.connect did in
  let forget limit =
    Store.transact store (fun tx ->
        Store.forget_ops tx (parsed space) ~limit
          ~before:
            (Tid.of_timestamp_ms ~clockid:0
               (Int64.of_int (Util.Time.now_ms () - (30 * day))) ) )
  in
  let%lwt has_more = forget 4 in
  check bool "there are more" true has_more ;
  let%lwt () =
    paths_in_log space
    >|= check (list string) "the oldest ones are gone" (numbered 5 20)
  in
  let%lwt has_more = forget 9 in
  check bool "it can't tell" true has_more ;
  let%lwt () =
    paths_in_log space >|= check (list string) "all old ones" (numbered 14 20)
  in
  let%lwt has_more = forget 1 in
  check bool "no more" false has_more ;
  let%lwt () =
    paths_in_log space >|= check (list string) "no others" (numbered 14 20)
  in
  paths_in_log foreign >|= check (list string) "only this space's" [path 1]

let test_all_batch_sizes db =
  Lwt_list.iter_s
    (fun size ->
      Retention.batch_size := size ;
      let%lwt space = create_space db (Printf.sprintf "log-%d" size) in
      let%lwt () =
        ago (50 * day) (fun () -> create_all db space (numbered 1 6))
      in
      let%lwt () = create_all db space (numbered 7 9) in
      let%lwt () = clean db in
      paths_in_log space
      >|= check (list string) (string_of_int size) (numbered 7 9) )
    [1; 2; 3; 5; 6; 7; 1000]

(* writers *)

let writer n = Printf.sprintf "did:web:writer%d.example.com" n

let add_writers space ns =
  let%lwt store = User_store.connect did in
  Store.transact store (fun tx ->
      Lwt_list.iter_s
        (fun n ->
          Store.put_writer tx (parsed space) ~did:(writer n) ~rev:(Tid.now ())
            ~data:(Bytes.make 32 'a') )
        ns )

let remove_writers space ns =
  let%lwt store = User_store.connect did in
  Store.transact store (fun tx ->
      Store.remove_writers tx (parsed space) (List.map writer ns) )

let writers space =
  query
    (Printf.sprintf
       "SELECT did, CASE WHEN removed_at IS NULL THEN 'here' ELSE 'removed' \
        END FROM space_writer WHERE space = '%s' ORDER BY did"
       space )

let check_writers what space ~here ~removed =
  writers space
  >|= check pairs what
        ( List.map (fun n -> (writer n, "here")) here
          @ List.map (fun n -> (writer n, "removed")) removed
        |> List.sort compare )

let get_rev space =
  let%lwt store = User_store.connect did in
  Store.read store (fun conn -> Store.get_space_rev conn (parsed space))

let test_writers db =
  let%lwt space = create_space db "one" in
  let%lwt other = create_space db "two" in
  let%lwt () = add_writers space [1; 2; 3; 4; 5] in
  let%lwt () = add_writers other [1; 2] in
  let%lwt () = remove_writers space [2; 4] in
  let%lwt () = remove_writers other [1; 2] in
  let%lwt () = add_writers space [6] in
  let%lwt rev = get_rev space in
  let%lwt other_rev = get_rev other in
  (* apps have at least three days to find out *)
  let%lwt () = clean db ~ms:(3 * day) in
  let%lwt () =
    check_writers "kept at first" space ~here:[1; 3; 5; 6] ~removed:[2; 4]
  in
  let%lwt () = clean db ~ms:((4 * day) + 1000) in
  let%lwt () = check_writers "gone" space ~here:[1; 3; 5; 6] ~removed:[] in
  let%lwt () = check_done ~ms:((4 * day) + 1000) () in
  (* or the space would go back to an earlier rev *)
  let%lwt () =
    check_writers "the newest one stays" other ~here:[] ~removed:[2]
  in
  let%lwt () = get_rev space >|= check (option string) "rev" rev in
  let%lwt () = get_rev other >|= check (option string) "other rev" other_rev in
  let%lwt () = clean db ~ms:(400 * day) in
  let%lwt () = check_writers "still" space ~here:[1; 3; 5; 6] ~removed:[] in
  let%lwt () = check_writers "still, too" other ~here:[] ~removed:[2] in
  (* they can come back *)
  let%lwt () = add_writers space [2] in
  let%lwt () = add_writers other [1; 2] in
  let%lwt () = check_writers "back" space ~here:[1; 2; 3; 5; 6] ~removed:[] in
  let%lwt () = check_writers "both back" other ~here:[1; 2] ~removed:[] in
  let%lwt later = get_rev other in
  check bool "goes on" true (later > other_rev) ;
  Lwt.return_unit

(* only the ones that have been gone for long enough *)
let test_writer_ages db =
  let%lwt space = create_space db "one" in
  let%lwt () = add_writers space (List.init 9 succ) in
  let%lwt () = remove_writers space [1; 2; 3; 4; 5; 6; 7] in
  let now = Util.Time.now_ms () in
  let%lwt () =
    Lwt_list.iter_s
      (fun (n, age) ->
        execute
          (Printf.sprintf
             "UPDATE space_writer SET removed_at = %d WHERE did = '%s'"
             (now - age) (writer n) ) )
      [ (1, 100 * day)
      ; (2, 5 * day)
      ; (3, (4 * day) + 1000)
      ; (4, (4 * day) - 60_000)
      ; (5, 3 * day)
      ; (6, 0)
      ; (* the clock was wrong *)
        (7, -10 * day) ]
  in
  Lwt_list.iter_s
    (fun size ->
      Retention.batch_size := size ;
      let%lwt () = clean db in
      check_writers (string_of_int size) space ~here:[8; 9] ~removed:[4; 5; 6; 7] )
    [1; 1000]

let test_writer_batches db =
  Lwt_list.iter_s
    (fun size ->
      Retention.batch_size := size ;
      let%lwt space = create_space db (Printf.sprintf "writers-%d" size) in
      let all = List.init 9 succ in
      let%lwt () = add_writers space all in
      let removed = [1; 2; 4; 6; 7; 8] in
      let%lwt () = remove_writers space removed in
      let%lwt () = clean db ~ms:(5 * day) in
      check_writers (string_of_int size) space ~here:[3; 5; 9] ~removed:[8] )
    [1; 2; 3; 5; 6; 7; 1000]

(* deleted spaces *)

let app n : Store.registration =
  {endpoint= Printf.sprintf "https://app%d.invalid" n; token= "secret"}

let delete db space =
  succeed db "deleteSpace" [("space", `String space)] >|= ignore

let ask db space expected =
  refuse_authorization db (authorization space []) expected

let deleted = (400, "SpaceDeleted")

let test_deleted_spaces db =
  let%lwt space = create_space db "one" in
  let%lwt kept = create_space db "two" in
  let%lwt () = add_writers space [1; 2; 3] in
  let%lwt () = put db space (path 1) >|= ignore in
  let%lwt () = delete db space in
  let%lwt () = clean db ~ms:(29 * day) in
  let%lwt () = ask db space deleted in
  let%lwt rows = writers space in
  (* apps can't ask for the list of writers anymore. this one has the space's rev *)
  check int "one writer is left" 1 (List.length rows) ;
  let%lwt () = clean db ~ms:((30 * day) + 1000) in
  let%lwt () = ask db space not_found in
  let%lwt () = writers space >|= check pairs "no writers" [] in
  let%lwt left = query "SELECT uri, (deleted_at IS NULL) || '' FROM space" in
  check pairs "the other one is still there" [(kept, "1")] left ;
  let%lwt _ = succeed db "getSpace" [("space", `String kept)] in
  (* a new one can have the same name *)
  let%lwt again = create_space db "one" in
  check string "same name" space again ;
  let%lwt () = check_paths db space [] in
  Lwt.return_unit

(* until all apps were told, however long that takes *)
let test_untold_apps db =
  let%lwt space = create_space db "one" in
  let%lwt () = delete db space in
  let put_deletions apps =
    Outbox.put_deletions (parsed space) (List.map app apps) db
  in
  let%lwt () = put_deletions [1; 2] in
  (* these are about something else *)
  let%lwt () =
    Outbox.put_expirations (parsed space) ~space_rev:(Tid.now ()) [app 3] db
  in
  let%lwt () = Outbox.put_deletions (parsed (uri "two")) [app 4] db in
  let%lwt () = Outbox.put_repo_notices ~did [parsed foreign] db in
  let forget token =
    Util.Sqlite.use_pool db (fun (module C : Caqti_lwt.CONNECTION) ->
        C.exec
          (Caqti_request.Infix.(Caqti_type.(string ->. unit))
             ~oneshot:true
             "DELETE FROM space_notice WHERE kind = 'deleted' AND endpoint = ?" )
          token )
  in
  let%lwt () = clean db ~ms:(90 * day) in
  let%lwt () = ask db space deleted in
  let%lwt () = forget (app 1).endpoint in
  let%lwt () = clean db ~ms:(90 * day) in
  let%lwt () = ask db space deleted in
  let%lwt () = forget (app 2).endpoint in
  let%lwt () = clean db ~ms:(90 * day) in
  let%lwt () = ask db space not_found in
  Lwt.return_unit

(* nobody can find out that a space is deleted while its account is deactivated *)
let test_deactivated db =
  let%lwt space = create_space db "one" in
  let%lwt () = ago (50 * day) (fun () -> put db foreign (path 1) >|= ignore) in
  let%lwt () = delete db space in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = clean db ~ms:(90 * day) in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt () = ask db space deleted in
  let%lwt () =
    paths_in_log foreign >|= check (list string) "the log isn't needed" []
  in
  let%lwt () = clean db ~ms:(90 * day) in
  ask db space not_found

(* it was created again after somebody has looked for deleted ones *)
let test_created_again db =
  let%lwt space = create_space db "one" in
  let%lwt () = delete db space in
  let%lwt store = User_store.connect did in
  let clean_space ms =
    set_time ms ;
    Retention.clean_space store (parsed space) ~is_active:true
      ~now:(!Clock.now ()) db Deleted_space
  in
  let%lwt _ = create_space db "one" in
  let%lwt () = put db space (path 1) >|= ignore in
  let%lwt () = clean_space (90 * day) in
  let%lwt () = check_paths db space [path 1] in
  let%lwt () = ask db space not_found in
  (* only the last time counts *)
  let%lwt () = delete db space in
  let%lwt () = clean_space (29 * day) in
  let%lwt () = ask db space deleted in
  let%lwt () = clean_space (90 * day) in
  ask db space not_found

(* registrations stay, because these apps have to hear if the space is deleted *)
let test_registrations db =
  let%lwt space = create_space db "one" in
  let%lwt store = User_store.connect did in
  let%lwt () =
    Store.transact store (fun tx ->
        Store.put_registration tx (parsed space) (app 1) ~credential_id:"a"
          ~expires_at:1 ~now:0 )
    >|= check bool "registered" true
  in
  let%lwt () = clean db ~ms:(400 * day) in
  let%lwt apps =
    Store.read store (fun conn -> Store.list_registrations conn (parsed space))
  in
  check int "still there" 1 (List.length apps) ;
  Lwt.return_unit

(* accounts *)

let file_of = Util.Constants.user_db_filepath

let write_file path contents =
  Out_channel.with_open_bin path (fun channel ->
      Out_channel.output_string channel contents )

let add_account db did name =
  Data_store.create_actor db ~did ~handle:(name ^ ".invalid")
    ~email:(name ^ "@example.invalid")
    ~password:"test-only"
    ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
    ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)

let raw_sql path sql =
  Util.Sqlite.with_handle ~create:true (Util.Sqlite.uri_of_file path) (fun db ->
      match Sqlite3.exec db sql with
      | OK ->
          Lwt.return_unit
      | _ ->
          failwith (Sqlite3.errmsg db) )

(* one that can't be read must not keep the others from having theirs cleaned, wherever it
   is among them *)
let test_broken_accounts db =
  let broken =
    [ ("did:plc:aaaamissing", fun _ -> Lwt.return_unit)
    ; ("did:plc:aaaempty", fun path -> write_file path "" ; Lwt.return_unit)
    ; ( "did:plc:aaagarbage"
      , fun path ->
          write_file path (String.make 8192 'x') ;
          Lwt.return_unit )
    ; ("did:plc:aaafolder", fun path -> Lwt_unix.mkdir path 0o755)
    ; (* from before spaces *)
      ("did:plc:aaaold", fun path -> raw_sql path "CREATE TABLE records (a)")
    ; ( "did:plc:zzzbroken"
      , fun path ->
          raw_sql path "CREATE TABLE space_op (a); CREATE TABLE space (b)" ) ]
  in
  let remove path =
    (try Sys.rmdir path with Sys_error _ -> ()) ;
    List.iter
      (fun suffix -> try Sys.remove (path ^ suffix) with Sys_error _ -> ())
      [""; "-wal"; "-shm"]
  in
  let%lwt space = create_space db "one" in
  let%lwt () = ago (50 * day) (fun () -> put db space (path 1) >|= ignore) in
  Lwt.finalize
    (fun () ->
      let%lwt () =
        Lwt_list.iteri_s
          (fun i (did, create) ->
            let%lwt () = add_account db did (Printf.sprintf "broken%d" i) in
            create (file_of did) )
          broken
      in
      let errors = Logs.err_count () in
      let%lwt () = clean db in
      (* there's nothing wrong with the first two and the old one *)
      check int "in the log" 3 (Logs.err_count () - errors) ;
      let%lwt () = paths_in_log space >|= check (list string) "cleaned" [] in
      check bool "no file was created" false
        (Sys.file_exists (file_of "did:plc:aaaamissing")) ;
      List.iter
        (fun (broken, _) ->
          check bool (broken ^ " isn't opened") false
            (Hashtbl.mem User_store.pool_cache broken) )
        broken ;
      User_store.peek "did:plc:aaaold"
        (User_store.Queries.count_tables ~name:"space_op")
      >|= check (result int string) "the old one isn't updated" (Ok 0) )
    (fun () ->
      List.iter (fun (did, _) -> remove (file_of did)) broken ;
      Lwt.return_unit )

(* most accounts have nothing to delete. opening their databases would close others *)
let test_unopened db =
  let%lwt space = create_space db "one" in
  let%lwt () = put db space (path 1) >|= ignore in
  let%lwt () =
    ago (50 * day) (fun () ->
        succeed db "putRecord" ~auth:(Session other_did)
          (in_repo ~repo:other_did foreign
             [ ("collection", `String "com.example.post")
             ; ("rkey", `String "a")
             ; ("record", record "hi") ] )
        >|= ignore )
  in
  let close did =
    let store = Hashtbl.find User_store.pool_cache did in
    let%lwt () = User_store.wait_for_tidying store in
    let%lwt () = Util.Sqlite.close store.db in
    Hashtbl.remove User_store.pool_cache did ;
    Lwt.return_unit
  in
  let%lwt () = close did in
  let%lwt () = close other_did in
  let pauses = ref 0 in
  (Clock.sleep := fun _ -> incr pauses ; Lwt.return_unit) ;
  let%lwt () = clean db in
  check int "after each account and batch" 3 !pauses ;
  check bool "has nothing to delete" false
    (Hashtbl.mem User_store.pool_cache did) ;
  check bool "has something" true (Hashtbl.mem User_store.pool_cache other_did) ;
  paths_in_log ~did:other_did foreign >|= check (list string) "deleted" []

(* while it's being cleaned *)
let test_deleted_account db =
  let%lwt space = create_space db "one" in
  let%lwt () = ago (50 * day) (fun () -> create_all db space (numbered 1 9)) in
  Retention.batch_size := 1 ;
  let cleaning = clean db in
  let rec wait_until_started n =
    let%lwt paths = paths_in_log space in
    if List.length paths < 9 then Lwt.return_unit
    else if n = 0 then fail "it doesn't start"
    else
      let%lwt () = Lwt_unix.sleep 0.001 in
      wait_until_started (n - 1)
  in
  let%lwt () = wait_until_started 2000 in
  let%lwt () =
    User_store.with_closed did (fun () ->
        User_store.delete_files did ;
        Lwt.return_unit )
  in
  let%lwt () = cleaning in
  check bool "it isn't created again" false (Sys.file_exists (file_of did)) ;
  Lwt.return_unit

(* others don't have to wait until all of it is done *)
let test_others_go_on db =
  let pauses = ref [] in
  (Clock.sleep :=
     fun seconds ->
       pauses := seconds :: !pauses ;
       Lwt_unix.sleep 0.0001 ) ;
  let%lwt space = create_space db "one" in
  let%lwt () =
    ago (50 * day) (fun () -> create_all db space (numbered 1 200))
  in
  Retention.batch_size := 1 ;
  let cleaning = clean db in
  let%lwt () = Lwt_unix.sleep 0.02 in
  let%lwt () = put db space (path 300) >|= ignore in
  check bool "it's still going on" true (Lwt.is_sleeping cleaning) ;
  let%lwt () = cleaning in
  check bool "after each" true (List.length !pauses >= 200) ;
  check bool "not too long" true
    (List.for_all (fun seconds -> seconds > 0. && seconds <= 1.) !pauses) ;
  paths_in_log space >|= check (list string) "only the new one" [path 300]

(* tokens in the main database *)
let test_tokens db =
  let now = Util.Time.now_s () in
  let%lwt _ = Data_store.use_space_token ~key:"new" ~until:(now + 60) db in
  let%lwt _ = Data_store.use_space_token ~key:"old" ~until:(now - 60) db in
  let revoke jti until =
    Data_store.revoke_space_credentials ~space:"a" ~until [jti] db
  in
  let%lwt () = revoke "new" (now + 60) in
  let%lwt () = revoke "old" (now - 60) in
  let%lwt () = clean db in
  let%lwt left =
    Util.Sqlite.use_pool db (fun (module C : Caqti_lwt.CONNECTION) ->
        C.collect_list
          (Caqti_request.Infix.(Caqti_type.(unit ->* string))
             ~oneshot:true
             "SELECT 'token ' || key FROM space_used_token UNION ALL SELECT \
              'credential ' || jti FROM space_revoked_credential" )
          () )
  in
  check (list string) "only what counts" ["token new"; "credential new"] left ;
  Lwt.return_unit

(* once a day, whatever happens *)
let test_schedule db =
  let slept = ref [] in
  let wake = ref (fun () -> ()) in
  (Clock.sleep :=
     fun seconds ->
       if seconds <= 1. then Lwt.return_unit
       else
         let sleeper, waker = Lwt.wait () in
         slept := seconds :: !slept ;
         (wake := fun () -> Lwt.wakeup_later waker ()) ;
         sleeper ) ;
  let%lwt space = create_space db "one" in
  let%lwt () = ago (50 * day) (fun () -> put db space (path 1) >|= ignore) in
  Retention.start db ;
  let rec wait_for n tries =
    if List.length !slept >= n then Lwt.return_unit
    else if tries = 0 then fail "it stopped"
    else
      let%lwt () = Lwt_unix.sleep 0.002 in
      wait_for n (tries - 1)
  in
  let%lwt () = wait_for 1 1000 in
  check (list (float 0.)) "not right away" [3600.] !slept ;
  let%lwt () = Lwt_unix.sleep 0.02 in
  let%lwt () =
    paths_in_log space >|= check (list string) "still there" [path 1]
  in
  !wake () ;
  let%lwt () = wait_for 2 2500 in
  let%lwt () = paths_in_log space >|= check (list string) "gone" [] in
  let rename from upto =
    Util.Sqlite.use_pool db (fun (module C : Caqti_lwt.CONNECTION) ->
        C.exec
          (Caqti_request.Infix.(Caqti_type.(unit ->. unit))
             ~oneshot:true
             (Printf.sprintf "ALTER TABLE %s RENAME TO %s" from upto) )
          () )
  in
  let%lwt () = rename "space_used_token" "elsewhere" in
  !wake () ;
  let%lwt () = wait_for 3 2500 in
  let%lwt () = rename "elsewhere" "space_used_token" in
  let%lwt () = ago (50 * day) (fun () -> put db foreign (path 1) >|= ignore) in
  !wake () ;
  let%lwt () = wait_for 4 2500 in
  let%lwt () = paths_in_log foreign >|= check (list string) "goes on" [] in
  check (list (float 0.)) "then daily" [86400.; 86400.; 86400.; 3600.] !slept ;
  Lwt.return_unit

(* settings *)

let test_settings () =
  let name = "PDS_SPACES_TEST_SETTING" in
  let with_value value f = Unix.putenv name value ; f () in
  let refused f =
    match f () with
    | exception Failure message ->
        check bool "says which one" true
          (String.starts_with ~prefix:(name ^ " has to be ") message)
    | _ ->
        fail "it isn't refused"
  in
  let flag ~default () = Env.flag name ~default in
  List.iter
    (fun (value, expected) ->
      with_value value (fun () ->
          check bool value expected (flag ~default:(not expected) ()) ) )
    [ ("true", true)
    ; ("false", false)
    ; ("True", true)
    ; ("FALSE", false)
    ; (" false ", false)
    ; ("true\r", true) ] ;
  with_value "" (fun () ->
      check bool "on by default" true (flag ~default:true ()) ;
      check bool "off by default" false (flag ~default:false ()) ) ;
  List.iter
    (fun value -> with_value value (fun () -> refused (flag ~default:true)))
    ["1"; "0"; "yes"; "no"; "on"; "off"; "\"false\""; "fals"; "true false"] ;
  let days () = Env.days name ~default:30 in
  List.iter
    (fun (value, expected) ->
      with_value value (fun () -> check int value expected (days ())) )
    [("", 30); ("1", 1); ("365", 365); (" 7 ", 7); ("36500", 36500)] ;
  List.iter
    (fun value -> with_value value (fun () -> refused days))
    [ "0"
    ; "-1"
    ; "36501"
    ; "1.5"
    ; "30d"
    ; "abc"
    ; "99999999999999999999999"
    ; "4611686018427387903" ] ;
  check bool "spaces are on unless they're turned off" true Env.spaces_enabled ;
  check int "a month" 30 Env.space_log_days

let () =
  Mirage_crypto_rng_unix.use_default () ;
  let test name f = test_case name `Quick (with_db f) in
  run "space retention"
    [ ( "log"
      , [ test "old operations go" test_log
        ; test "however long it's kept" test_log_forever
        ; test "apps notice" test_apps
        ; test "a few at a time" test_log_batches
        ; test "any number at a time" test_all_batch_sizes ] )
    ; ( "writers"
      , [ test "removed ones go" test_writers
        ; test "only after a while" test_writer_ages
        ; test "a few at a time" test_writer_batches ] )
    ; ( "deleted spaces"
      , [ test "are forgotten" test_deleted_spaces
        ; test "not before apps know" test_untold_apps
        ; test "not while it's deactivated" test_deactivated
        ; test "not if they're created again" test_created_again
        ; test "registrations stay" test_registrations ] )
    ; ( "accounts"
      , [ test "broken ones are left out" test_broken_accounts
        ; test "others aren't opened" test_unopened
        ; test "deleted meanwhile" test_deleted_account
        ; test "others go on meanwhile" test_others_go_on ] )
    ; ( "server"
      , [ test "tokens" test_tokens
        ; test "daily" test_schedule
        ; test_case "settings" `Quick test_settings ] ) ]
