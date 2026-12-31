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

let () =
  Mirage_crypto_rng_unix.use_default () ;
  let test name f = test_case name `Quick (with_db f) in
  run "space retention"
    [ ( "log"
      , [ test "old operations go" test_log
        ] )
    ; ( "writers"
      , [ test "removed ones go" test_writers
        ] )
    ; ( "deleted spaces"
      , [ test "are forgotten" test_deleted_spaces
        ; test "not before apps know" test_untold_apps
        ] )
    ; ( "server"
      , [ test "daily" test_schedule
        ] ) ]
