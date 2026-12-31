open Alcotest
open Pegasus
open Lwt.Infix
module Store = Space.Store
module Space_uri = Util.Space_uri
module String_map = Map.Make (String)

let did = "did:plc:spacestoretest"

let own : Space_uri.space =
  {authority= did; space_type= "com.example.group"; skey= "own"}

let other : Space_uri.space =
  { authority= "did:web:example.com"
  ; space_type= "com.example.group"
  ; skey= "someone-elses" }

let policy = `Assoc [("$type", `String "com.atproto.personalspace.policy")]

let with_db store f =
  let path = Filename.temp_file "pegasus-space-store-test" ".db" in
  let%lwt db =
    Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
  in
  Lwt.finalize
    (fun () ->
      let%lwt () = Migrations.run_migrations store db in
      f db )
    (fun () ->
      let%lwt () = Util.Sqlite.close db in
      List.iter
        (fun suffix -> try Sys.remove (path ^ suffix) with Sys_error _ -> ())
        [""; "-wal"; "-shm"] ;
      Lwt.return_unit )

let with_store ?(backfilled = true) f () =
  Lwt_main.run
    ( with_db Data_store
    @@ fun data_store ->
    with_db User_store
    @@ fun db ->
    let store = User_store.{did; db} in
    Lwt.finalize
      (fun () ->
        Data_store.pool := Some data_store ;
        let%lwt () =
          Data_store.create_actor data_store ~did
            ~handle:"space-store-test.invalid" ~email:"test@example.invalid"
            ~password:"test-only"
            ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
            ~kem_key:""
        in
        let%lwt () =
          if backfilled then User_store.backfill_blob_refs db >|= ignore
          else Lwt.return_unit
        in
        Hashtbl.replace User_store.pool_cache did store ;
        let%lwt () = f store in
        let%lwt () = User_store.wait_for_tidying store in
        check int "no locks are left" 0
          ( Hashtbl.length User_store.write_locks
          + Hashtbl.length User_store.blob_locks ) ;
        Lwt.return_unit )
      (fun () ->
        Data_store.pool := None ;
        Hashtbl.remove User_store.pool_cache did ;
        let blobs = Util.Constants.user_blobs_location did in
        if Sys.file_exists blobs then
          Array.iter
            (fun name -> Sys.remove (Filename.concat blobs name))
            (Sys.readdir blobs) ;
        Lwt.return_unit ) )

let execute db sql =
  Util.Sqlite.use_pool db (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.exec
        Caqti_request.Infix.(Caqti_type.(unit ->. unit) ~oneshot:true sql)
        () )

(* every row of a query, as text *)
let query db sql =
  Util.Sqlite.use_pool db (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.collect_list
        Caqti_request.Infix.(Caqti_type.(unit ->* string) ~oneshot:true sql)
        () )

let value ?(blobs = []) text : Mist.Lex.repo_record =
  let blob cid =
    `Assoc
      [ ("$type", `String "blob")
      ; ("ref", Cid.to_yojson cid)
      ; ("mimeType", `String "text/plain")
      ; ("size", `Int 1) ]
  in
  Mist.Lex.repo_record_of_yojson
    (`Assoc [("text", `String text); ("files", `List (List.map blob blobs))])
  |> Result.get_ok

let split path =
  let i = String.index path '/' in
  (String.sub path 0 i, String.sub path (i + 1) (String.length path - i - 1))

let create ?blobs path text =
  let collection, rkey = split path in
  Store.Create {collection; rkey; value= value ?blobs text}

let update ?blobs path text =
  let collection, rkey = split path in
  Store.Update {collection; rkey; value= value ?blobs text}

let delete path =
  let collection, rkey = split path in
  Store.Delete {collection; rkey}

let write ?(space = other) store writes =
  Store.transact store (fun tx -> Store.apply_writes tx space writes)

let write_ ?space store writes = write ?space store writes >|= ignore

let create_space ?(space = own) store =
  Store.transact store (fun tx -> Store.create_space tx space ~policy)

(* test_blob_files is about files that are uploaded for new records *)
let upload store text =
  let data = Bytes.of_string text in
  User_store.put_blob ~is_new_upload:false store (Cid.create Raw data)
    "text/plain" data

let get_repo ?(space = other) store =
  Store.read store (fun conn -> Store.get_repo conn space)

let list_paths ?collection ?cursor ?reverse ?(limit = 1000) ?(space = other)
    store =
  Store.read store (fun conn ->
      Store.list_records ?collection ?cursor ?reverse conn space ~limit )
  >|= List.map (fun ({path; _} : Store.record) -> path)

(* a failure has to say what went wrong, and change nothing *)
let fails_with ?(space = other) name error store f =
  let state () =
    let%lwt repo = get_repo ~space store in
    let%lwt records =
      query store.User_store.db
        "SELECT space || path || cid || rev FROM space_record ORDER BY 1"
    in
    let%lwt ops =
      query store.db "SELECT space || rev || idx FROM space_op ORDER BY 1"
    in
    let%lwt refs =
      query store.db
        "SELECT space || path || blob_cid FROM space_record_blob ORDER BY 1"
    in
    let%lwt blobs = query store.db "SELECT cid FROM blobs ORDER BY 1" in
    let%lwt spaces =
      query store.db "SELECT uri || coalesce(policy, '') FROM space ORDER BY 1"
    in
    Lwt.return
      ( Option.map
          (fun ({rev; hash} : Store.repo) ->
            (rev, Bytes.to_string (Lthash.digest hash)) )
          repo
      , [records; ops; refs; blobs; spaces] )
  in
  let%lwt before = state () in
  let%lwt () =
    match%lwt f () with
    | _ ->
        failf "%s: should have failed" name
    | exception Errors.InvalidRequestError (actual, _) ->
        check string name error actual ;
        Lwt.return_unit
    | exception Errors.InternalServerError (actual, _) ->
        check string name error actual ;
        Lwt.return_unit
  in
  let%lwt after = state () in
  check bool (name ^ ": nothing changed") true (before = after) ;
  Lwt.return_unit

let hash_of_records records =
  let hash = Lthash.create () in
  List.iter
    (fun (path, cid) ->
      let collection, rkey = split path in
      Lthash.add hash (Lthash.record_element ~collection ~rkey cid) )
    records ;
  hash

(* what a space's repo should be. the log has everything that changed since it was
   last cleared, when there were the records in [log_start] *)
type model =
  { records: (string * Cid.t list) String_map.t
  ; rev: string option
  ; ops: int
  ; log_start: Cid.t String_map.t }

let empty_model =
  {records= String_map.empty; rev= None; ops= 0; log_start= String_map.empty}

let cid_of path (text, blobs) =
  let collection, _ = split path in
  fst
    (Mist.Lex.to_cbor_block
       (`LexMap (Repository.record_with_type collection (value ~blobs text))) )

let check_model name store space model =
  let expected = String_map.mapi cid_of model.records |> String_map.bindings in
  let%lwt repo, records, ops, blobs =
    Store.read store (fun conn ->
        let%lwt repo = Store.get_repo conn space in
        let%lwt records = Store.list_records conn space ~limit:100_000 in
        let%lwt ops = Store.list_ops conn space ~limit:100_000 in
        let%lwt blobs = Store.list_blobs conn space ~limit:100_000 in
        Lwt.return (repo, records, ops, blobs) )
  in
  check (option string) (name ^ ": rev") model.rev
    (Option.map (fun ({rev; _} : Store.repo) -> rev) repo) ;
  check
    (list (pair string string))
    (name ^ ": records")
    (List.map (fun (path, cid) -> (path, Cid.to_string cid)) expected)
    (List.map
       (fun ({path; cid; data; _} : Store.record) ->
         let data = Option.get data in
         check bool
           (name ^ ": data matches cid")
           true
           (Cid.equal cid (Cid.create Dcbor data)) ;
         (path, Cid.to_string cid) )
       records ) ;
  Option.iter
    (fun ({hash; _} : Store.repo) ->
      check bool
        (name ^ ": hash matches a full recount")
        true
        (Lthash.equal hash (hash_of_records expected)) )
    repo ;
  let%lwt writers =
    query store.db
      (Printf.sprintf
         "SELECT did || ' ' || repo_rev || ' ' || hex(data) FROM space_writer \
          WHERE space = '%s'"
         (Space_uri.space_to_string space) )
  in
  check (list string)
    (name ^ ": known to the space")
    ( match repo with
    | Some {rev; hash} when space.authority = store.did ->
        let data =
          Bytes.to_seq (Lthash.digest hash)
          |> Seq.map (fun c -> Printf.sprintf "%02X" (Char.code c))
          |> List.of_seq |> String.concat ""
        in
        [String.concat " " [store.did; rev; data]]
    | _ ->
        [] )
    writers ;
  check int (name ^ ": log length") model.ops (List.length ops) ;
  let replayed =
    List.fold_left
      (fun state ({path; cid; prev; _} : Store.op) ->
        check bool
          (name ^ ": the log's previous cid")
          true
          (String_map.find_opt path state = prev) ;
        match cid with
        | Some cid ->
            String_map.add path cid state
        | None ->
            String_map.remove path state )
      model.log_start ops
  in
  check bool
    (name ^ ": the log leads to the same records")
    true
    (String_map.bindings replayed = expected) ;
  let expected_blobs =
    String_map.bindings model.records
    |> List.concat_map (fun (_, (_, blobs)) -> blobs)
    |> List.sort_uniq (fun a b ->
        String.compare (Cid.to_string a) (Cid.to_string b) )
  in
  check (list string) (name ^ ": blobs")
    (List.map Cid.to_string expected_blobs)
    (List.map Cid.to_string blobs) ;
  Lwt.return_unit

(* random batches, some of which can't work, against a model that's recounted from
   nothing every time *)
let test_random_batches =
  with_store (fun store ->
      let random = Random.State.make [|6|] in
      let random_int = Random.State.int random in
      let pick list = List.nth list (random_int (List.length list)) in
      let spaces = [own; other; {other with skey= "other-2"}] in
      let paths =
        [ "com.example.foo/a"
        ; "com.example.foo/b"
        ; "com.example.foo/~x:y"
        ; "com.example.foo.bar/a"
        ; "com.example.foo-bar.baz/a"
        ; "com.example.foobar/a"
        ; "com.example.Foo/a" ]
      in
      let blob_texts = ["one"; "two"; "three"; "four"] in
      let blob_cid text = Cid.create Raw (Bytes.of_string text) in
      let%lwt () = create_space store in
      let models = Hashtbl.create 3 in
      let model space =
        Option.value (Hashtbl.find_opt models space) ~default:empty_model
      in
      let failures = ref 0 in
      (* those of blobs that are stored *)
      let stored = Hashtbl.create 4 in
      let is_used cid =
        Hashtbl.fold
          (fun _ {records; _} is_used ->
            is_used
            || String_map.exists
                 (fun _ (_, blobs) -> List.mem cid blobs)
                 records )
          models false
      in
      (* what was given up goes away at once, if nothing else uses it *)
      let give_up =
        List.iter (fun cid ->
            if not (is_used cid) then Hashtbl.remove stored cid )
      in
      let blobs_at paths records =
        List.concat_map
          (fun path ->
            Option.fold (String_map.find_opt path records) ~none:[] ~some:snd )
          paths
      in
      let step i =
        let name = Printf.sprintf "step %d" i in
        (* it can't make a difference how many are saved at once *)
        Store.writes_per_batch := pick [1; 2; 5; 250] ;
        let space = pick spaces in
        let before = model space in
        let%lwt () =
          if random_int 12 = 0 then (
            let keep = if random_int 2 = 0 then [] else ["com.example.foo"] in
            let kept =
              String_map.filter
                (fun path _ -> List.mem (fst (split path)) keep)
                before.records
            in
            match%lwt
              Store.transact store (fun tx ->
                  Store.clear_records ~keep tx space )
            with
            | None ->
                check bool
                  (name ^ ": nothing to clear")
                  true
                  (String_map.equal ( = ) kept before.records) ;
                Lwt.return_unit
            | Some {rev; _} ->
                check bool (name ^ ": newer rev") true (Some rev > before.rev) ;
                Hashtbl.replace models space
                  { records= kept
                  ; rev= Some rev
                  ; ops= 0
                  ; log_start= String_map.mapi cid_of kept } ;
                give_up (blobs_at paths before.records) ;
                Lwt.return_unit )
          else
            let writes =
              List.init
                (1 + random_int 6)
                (fun _ ->
                  let path = pick paths in
                  let blobs =
                    List.init (random_int 3) (fun _ -> pick blob_texts)
                    |> List.sort_uniq String.compare
                  in
                  ( pick [`Create; `Update; `Delete]
                  , path
                  , string_of_int (random_int 5)
                  , blobs ) )
            in
            (* a failed batch doesn't leave anything behind, so an update that can't
               work only makes the rest pointless *)
            let writes =
              if random_int 3 = 0 then writes
              else
                List.fold_left
                  (fun (exists, writes) (_, path, text, blobs) ->
                    let action =
                      if not (List.mem path exists) then `Create
                      else pick [`Update; `Delete]
                    in
                    ( ( if action = `Delete then List.filter (( <> ) path) exists
                        else path :: List.filter (( <> ) path) exists )
                    , (action, path, text, blobs) :: writes ) )
                  (List.map fst (String_map.bindings before.records), [])
                  writes
                |> snd |> List.rev
            in
            let%lwt () =
              List.concat_map (fun (_, _, _, blobs) -> blobs) writes
              |> Lwt_list.iter_s (fun text ->
                  let%lwt cid = upload store text in
                  Hashtbl.replace stored cid () ;
                  Lwt.return_unit )
            in
            let expected =
              List.fold_left
                (fun records (action, path, text, blobs) ->
                  Option.bind records (fun records ->
                      match (action, String_map.mem path records) with
                      | `Create, false | `Update, true ->
                          Some
                            (String_map.add path
                               (text, List.map blob_cid blobs)
                               records )
                      | `Delete, true ->
                          Some (String_map.remove path records)
                      | _ ->
                          None ) )
                (Some before.records) writes
            in
            let batch =
              List.map
                (fun (action, path, text, blobs) ->
                  let blobs = List.map blob_cid blobs in
                  match action with
                  | `Create ->
                      create path text ~blobs
                  | `Update ->
                      update path text ~blobs
                  | `Delete ->
                      delete path )
                writes
            in
            match (expected, write ~space store batch) with
            | Some records, result ->
                let%lwt commit = result in
                let {repo; cids} : Store.commit = Option.get commit in
                check bool (name ^ ": newer rev") true
                  (Some repo.rev > before.rev) ;
                check int
                  (name ^ ": a result for each")
                  (List.length writes) (List.length cids) ;
                Hashtbl.replace models space
                  { before with
                    records
                  ; rev= Some repo.rev
                  ; ops= before.ops + List.length writes } ;
                List.iter
                  (fun (action, path, _, blobs) ->
                    give_up (blobs_at [path] before.records) ;
                    if action <> `Delete then give_up (List.map blob_cid blobs) )
                  writes ;
                Lwt.return_unit
            | None, result -> (
                incr failures ;
                match%lwt result with
                | _ ->
                    failf "%s: should have failed" name
                | exception
                    Errors.InvalidRequestError
                      (("RecordNotFound" | "RecordAlreadyExists"), _) ->
                    Lwt.return_unit )
        in
        let%lwt () =
          Lwt_list.iter_s
            (fun space -> check_model name store space (model space))
            spaces
        in
        (* only blobs that something uses, or that were never used, are kept *)
        let%lwt missing =
          query store.db
            "SELECT blob_cid FROM space_record_blob WHERE blob_cid NOT IN \
             (SELECT cid FROM blobs)"
        in
        check (list string) (name ^ ": no blob is missing") [] missing ;
        let%lwt rows = query store.db "SELECT cid FROM blobs" in
        check (list string)
          (name ^ ": blobs that are left")
          ( Hashtbl.to_seq_keys stored |> List.of_seq |> List.map Cid.to_string
          |> List.sort compare )
          (List.sort compare rows) ;
        Lwt.return_unit
      in
      let%lwt () = Lwt_list.iter_s step (List.init 400 Fun.id) in
      check bool "some batches failed" true (!failures > 20) ;
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt rows = query store.db "SELECT cid FROM blobs ORDER BY cid" in
      let files =
        Sys.readdir (Util.Constants.user_blobs_location did) |> Array.to_list
      in
      check (list string) "the files are those of the blobs" rows
        (List.sort String.compare files) ;
      let%lwt problems =
        query store.db "SELECT \"table\" FROM pragma_foreign_key_check"
      in
      check (list string) "foreign keys" [] problems ;
      Store.writes_per_batch := 250 ;
      Lwt.return_unit )

let test_errors =
  with_store (fun store ->
      let%lwt () = create_space store in
      let%lwt blob = upload store "a blob" in
      let%lwt () =
        write_ store
          [ create "com.example.foo/a" "a" ~blobs:[blob]
          ; create "com.example.foo/b" "b" ]
      in
      let missing = Cid.create Raw (Bytes.of_string "never uploaded") in
      let first = create "com.example.foo/new" "new" in
      let last = delete "com.example.foo/a" in
      let%lwt () =
        Lwt_list.iter_s
          (fun (name, error, bad) ->
            let%lwt () =
              fails_with name error store (fun () -> write store [bad])
            in
            fails_with (name ^ ", among others") error store (fun () ->
                write store [first; last; bad] ) )
          [ ( "create one that exists"
            , "RecordAlreadyExists"
            , create "com.example.foo/b" "b" )
          ; ( "update a missing one"
            , "RecordNotFound"
            , update "com.example.foo/c" "c" )
          ; ( "delete a missing one"
            , "RecordNotFound"
            , delete "com.example.foo/c" )
          ; ( "missing blob"
            , "BlobNotFound"
            , create "com.example.foo/c" "c" ~blobs:[blob; missing] )
          ; ("collection", "InvalidRequest", create "nope/c" "c")
          ; ("empty collection", "InvalidRequest", create "/c" "c")
          ; ("rkey", "InvalidRequest", create "com.example.foo/.." "c")
          ; ( "rkey with a slash"
            , "InvalidRequest"
            , create "com.example.foo/a/b" "c" )
          ; ("empty rkey", "InvalidRequest", create "com.example.foo/" "c")
          ; ("delete with a bad path", "InvalidRequest", delete "nope/c") ]
      in
      let%lwt () =
        fails_with "deleted in the same batch" "RecordNotFound" store (fun () ->
            write store [last; update "com.example.foo/a" "a"] )
      in
      let%lwt () =
        fails_with "created twice in a batch" "RecordAlreadyExists" store
          (fun () -> write store [first; first] )
      in
      (* an error that isn't about the request *)
      let%lwt () =
        let%lwt before = get_repo store in
        let%lwt () =
          match%lwt
            Store.transact store (fun tx ->
                let%lwt _ = Store.apply_writes tx other [first] in
                failwith "something else" )
          with
          | _ ->
              fail "should have failed"
          | exception Failure e ->
              check string "the original exception" "something else" e ;
              Lwt.return_unit
        in
        let%lwt after = get_repo store in
        check bool "nothing changed" true (before = after) ;
        Lwt.return_unit
      in
      (* nothing to do is not an error, and doesn't make a repo *)
      let%lwt commit = write store [] in
      check bool "no writes" true (commit = None) ;
      let empty = {other with skey= "empty"} in
      let%lwt commit = write ~space:empty store [] in
      check bool "no writes to a new space" true (commit = None) ;
      let%lwt repo = get_repo ~space:empty store in
      check bool "no repo" true (repo = None) ;
      let%lwt () =
        fails_with ~space:empty "delete from a space without a repo"
          "RecordNotFound" store (fun () ->
            write ~space:empty store [delete "com.example.foo/a"] )
      in
      let%lwt repo = get_repo ~space:empty store in
      check bool "still no repo" true (repo = None) ;
      Lwt.return_unit )

(* archives can't hold larger ones *)
let test_record_size =
  with_store (fun store ->
      let path = "com.example.foo/a" in
      let size text =
        let _, data =
          Mist.Lex.to_cbor_block
            (`LexMap
               (Repository.record_with_type "com.example.foo" (value text)) )
        in
        Bytes.length data
      in
      let limit = Star.max_value_length in
      (* the length of a long text always takes up as many bytes *)
      let text = String.make (limit - 100_000) 'a' in
      let text = String.make (limit - size text + String.length text) 'a' in
      check int "as large as possible" limit (size text) ;
      let%lwt () = write_ store [create path text] in
      let%lwt () =
        fails_with "a byte more" "InvalidRequest" store (fun () ->
            write store [update path (text ^ "a")] )
      in
      let%lwt () = write_ store [delete path] in
      Lwt.return_unit )

let test_spaces =
  with_store (fun store ->
      let path = "com.example.foo/a" in
      let get space =
        Store.read store (fun conn -> Store.get_space conn space)
      in
      let delete_space () =
        Store.transact store (fun tx -> Store.delete_space tx own)
      in
      let new_policy = `Assoc [("$type", `String "x"); ("a", `List [`Int 1])] in
      let set_policy () =
        Store.transact store (fun tx ->
            Store.update_policy tx own ~policy:new_policy )
      in
      let fails name error store f = fails_with ~space:own name error store f in
      let%lwt () =
        fails "write before it exists" "SpaceNotFound" store (fun () ->
            write ~space:own store [create path "a"] )
      in
      let%lwt () = fails "delete before" "SpaceNotFound" store delete_space in
      let%lwt () = fails "update before" "SpaceNotFound" store set_policy in
      let%lwt () = create_space store in
      let%lwt space = get own in
      check bool "active" true
        ( match space with
        | Some (Active {policy= p; _}) ->
            p = policy
        | _ ->
            false ) ;
      let%lwt () =
        fails "create again" "SpaceAlreadyExists" store (fun () ->
            create_space store )
      in
      let%lwt () = set_policy () in
      let%lwt space = get own in
      check bool "new policy" true
        ( match space with
        | Some (Active {policy= p; _}) ->
            p = new_policy
        | _ ->
            false ) ;
      let%lwt blob = upload store "only here" in
      let%lwt shared = upload store "also there" in
      let%lwt () =
        write_ ~space:own store [create path "a" ~blobs:[blob; shared]]
      in
      let%lwt () = write_ store [create path "a" ~blobs:[shared]] in
      let uri = Space_uri.space_to_string own in
      let%lwt () =
        Lwt_list.iter_s (execute store.db)
          [ Printf.sprintf "INSERT INTO space_member VALUES ('%s', 'did', 1, 1)"
              uri
          ; Printf.sprintf
              "INSERT INTO space_writer VALUES ('%s', 'did', '3222222222222', \
               'a', x'00', NULL)"
              uri
          ; Printf.sprintf
              "INSERT INTO space_registration VALUES ('%s', 'e', 't', 1, 0, \
               'c')"
              uri ]
      in
      let%lwt before = get_repo ~space:own store in
      let%lwt deleted = delete_space () in
      check bool "deleted" true deleted ;
      let%lwt deleted = delete_space () in
      check bool "deleted before" false deleted ;
      let%lwt space = get own in
      check bool "it's still known" true
        (match space with Some (Deleted _) -> true | _ -> false) ;
      let%lwt left =
        Lwt_list.map_s
          (fun table ->
            query store.db
              (Printf.sprintf
                 "SELECT count(*) || '%s' FROM %s WHERE space = '%s'" table
                 table uri ) )
          [ "space_member"
          ; "space_registration"
          ; "space_repo"
          ; "space_record"
          ; "space_record_blob"
          ; "space_op" ]
      in
      List.iter
        (List.iter (fun row -> check char ("no rows left: " ^ row) '0' row.[0]))
        left ;
      let%lwt writers =
        Store.read store (fun conn -> Store.list_writers conn own ~limit:10)
      in
      check (list string) "it's still known who wrote to it" ["did"; did]
        (List.map
           (fun ({did; state; _} : Store.writer) ->
             check bool "nobody is a writer" true (state = Removed) ;
             did )
           writers ) ;
      let%lwt has_blob = User_store.get_blob_metadata store blob in
      check bool "its blob is deleted" true (has_blob = None) ;
      let%lwt has_shared = User_store.get_blob store shared in
      check bool "a shared blob isn't" true (has_shared <> None) ;
      let%lwt () =
        fails "write to a deleted one" "SpaceNotFound" store (fun () ->
            write ~space:own store [create path "a"] )
      in
      let%lwt () =
        fails "update a deleted one" "SpaceNotFound" store set_policy
      in
      let%lwt () = create_space store in
      let%lwt repo = get_repo ~space:own store in
      check bool "starts empty" true (repo = None) ;
      let%lwt () = write_ ~space:own store [create path "a"] in
      let%lwt repo = get_repo ~space:own store in
      check bool "a newer rev than before it was deleted" true
        ((Option.get repo).rev > (Option.get before).rev) ;
      (* mistakes in our own code *)
      Lwt_list.iter_s
        (fun (name, f) ->
          match%lwt Store.transact store f with
          | () ->
              failf "%s: should have failed" name
          | exception Invalid_argument _ ->
              Lwt.return_unit )
        [ ("someone else's space", fun tx -> Store.create_space tx other ~policy)
        ; ( "delete someone else's"
          , fun tx -> Store.delete_space tx other >|= ignore )
        ; ( "not a space"
          , fun tx -> Store.create_space tx {own with skey= "a/b"} ~policy )
        ; ( "write to something that's not a space"
          , fun tx ->
              Store.apply_writes tx {other with skey= ""} [create path "a"]
              >|= ignore ) ] )

let test_order_and_pages =
  with_store (fun store ->
      (* sorting by collection and then by rkey would give another order *)
      let paths =
        [ "com.example.foo-bar.baz/a"
        ; "com.example.foo.bar/a"
        ; "com.example.foo.bar/b"
        ; "com.example.foo/-"
        ; "com.example.foo/A"
        ; "com.example.foo/a"
        ; "com.example.foo/~"
        ; "com.example.foo0.bar/a"
        ; "com.example.fooo/a"
        ; "zoo.example.foo/~" ]
      in
      check (list string) "sorted by byte"
        (List.sort String.compare paths)
        paths ;
      let%lwt () =
        write_ store (List.rev_map (fun path -> create path path) paths)
      in
      let%lwt () =
        write_ store
          ~space:{other with skey= "someone-elses2"}
          [create "com.example.foo/other" "other"]
      in
      let rec pages ?collection ~reverse ~limit cursor =
        let%lwt page = list_paths ?collection ?cursor ~reverse ~limit store in
        check bool "no more than the limit" true (List.length page <= limit) ;
        match List.rev page with
        | [] ->
            Lwt.return []
        | last :: _ ->
            pages ?collection ~reverse ~limit (Some last) >|= ( @ ) page
      in
      let in_collection name =
        List.filter (fun path -> fst (split path) = name) paths
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun limit ->
            Lwt_list.iter_s
              (fun collection ->
                let expected =
                  Option.fold collection ~none:paths ~some:in_collection
                in
                let name =
                  Printf.sprintf "%s, %d a page"
                    (Option.value collection ~default:"all")
                    limit
                in
                let%lwt all = pages ?collection ~reverse:false ~limit None in
                check (list string) name expected all ;
                let%lwt all = pages ?collection ~reverse:true ~limit None in
                check (list string) (name ^ ", reversed") (List.rev expected)
                  all ;
                Lwt.return_unit )
              [ None
              ; Some "com.example.foo"
              ; Some "com.example.foo.bar"
              ; Some "com.example.fo"
              ; Some "zoo.example.foo" ] )
          [1; 2; 3; 10; 100]
      in
      (* cursors that aren't from us can't get anything out of the range *)
      let%lwt () =
        Lwt_list.iter_s
          (fun cursor ->
            Lwt_list.iter_s
              (fun reverse ->
                let%lwt page =
                  list_paths ~collection:"com.example.foo" ~cursor ~reverse
                    store
                in
                List.iter
                  (fun path ->
                    check string "in the collection" "com.example.foo"
                      (fst (split path)) )
                  page ;
                Lwt.return_unit )
              [true; false] )
          [""; "a"; "zzz"; "com.example.foo"; "\xff"; "com.example.foo/a\x00"]
      in
      let%lwt collections =
        Store.read store (fun conn -> Store.list_collections conn other)
      in
      check (list string) "collections"
        ( List.map (fun path -> fst (split path)) paths
        |> List.sort_uniq String.compare )
        collections ;
      let%lwt without_data =
        Store.read store (fun conn ->
            Store.list_records conn other ~with_data:false ~limit:100 )
      in
      check bool "no data" true
        (List.for_all
           (fun ({data; _} : Store.record) -> data = None)
           without_data ) ;
      Lwt.return_unit )

let test_log =
  with_store (fun store ->
      let a = "com.example.foo/a" and b = "com.example.foo/b" in
      let rev_of commit = (Option.get commit : Store.commit).repo.rev in
      let%lwt first = write store [create a "1"; create b "1"] >|= rev_of in
      let%lwt second = write store [update a "2"; delete b] >|= rev_of in
      let%lwt third =
        write store [create b "1"; update a "3"; update a "3"] >|= rev_of
      in
      let list ?since ?after ?with_data ?(limit = 100) () =
        Store.read store (fun conn ->
            Store.list_ops ?since ?after ?with_data conn other ~limit )
      in
      let keys = List.map (fun ({rev; idx; _} : Store.op) -> (rev, idx)) in
      let all =
        [ (first, 0)
        ; (first, 1)
        ; (second, 0)
        ; (second, 1)
        ; (third, 0)
        ; (third, 1)
        ; (third, 2) ]
      in
      let check_keys name expected ops =
        check (Alcotest.list (pair string int)) name expected (keys ops)
      in
      let%lwt ops = list () in
      check_keys "all" all ops ;
      check (Alcotest.list bool) "only current values are included"
        [false; true; false; false; true; true; true]
        (List.map (fun ({data; _} : Store.op) -> data <> None) ops) ;
      List.iter
        (fun ({cid; data; _} : Store.op) ->
          Option.iter
            (fun data ->
              check bool "the value of the cid" true
                (Cid.equal (Option.get cid) (Cid.create Dcbor data)) )
            data )
        ops ;
      let%lwt ops = list ~with_data:false () in
      check bool "no values" true
        (List.for_all (fun ({data; _} : Store.op) -> data = None) ops) ;
      let%lwt ops = list ~since:first () in
      check_keys "since the first" (List.filteri (fun i _ -> i > 1) all) ops ;
      let%lwt ops = list ~since:third () in
      check_keys "up to date" [] ops ;
      let%lwt ops = list ~since:"2222222222222" () in
      check_keys "since long ago" all ops ;
      let%lwt ops = list ~since:first ~after:(second, 0) () in
      check_keys "the next page" (List.filteri (fun i _ -> i > 2) all) ops ;
      let%lwt ops = list ~since:second ~after:(first, 0) () in
      check_keys "a page from before since"
        (List.filteri (fun i _ -> i > 3) all)
        ops ;
      let rec pages ~limit after =
        let%lwt page = list ?after ~limit () in
        match List.rev (keys page) with
        | [] ->
            Lwt.return []
        | last :: _ ->
            pages ~limit (Some last) >|= ( @ ) (keys page)
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun limit ->
            let%lwt keys = pages ~limit None in
            check
              (Alcotest.list (pair string int))
              (Printf.sprintf "%d a page" limit)
              all keys ;
            Lwt.return_unit )
          [1; 2; 3; 7; 8]
      in
      (* others can't see it *)
      let%lwt ops =
        Store.read store (fun conn ->
            Store.list_ops conn {other with skey= "x"} ~limit:10 )
      in
      check_keys "of another space" [] ops ;
      Lwt.return_unit )

(* the clock can go backwards, but revs can't *)
let test_rev_after_clock_change =
  with_store (fun store ->
      let%lwt () = write_ store [create "com.example.foo/a" "a"] in
      let future = Mist.Tid.of_timestamp_us ~clockid:7 4_000_000_000_000_000L in
      let%lwt () =
        execute store.db
          (Printf.sprintf "UPDATE space_repo SET rev = '%s'" future)
      in
      let%lwt revs =
        Lwt_list.map_s
          (fun i ->
            let%lwt commit =
              write store [update "com.example.foo/a" (string_of_int i)]
            in
            Lwt.return (Option.get commit).repo.rev )
          (List.init 40 Fun.id)
      in
      let _ =
        List.fold_left
          (fun previous rev ->
            check bool "valid" true (Mist.Tid.is_valid rev) ;
            check bool "strictly newer" true (rev > previous) ;
            rev )
          future revs
      in
      Lwt.return_unit )

(* an app that wasn't told that a space was deleted finds out who isn't a writer anymore *)
let test_former_writers =
  with_store (fun store ->
      let another = {own with skey= "another"} in
      let first = Mist.Tid.of_timestamp_us ~clockid:7 4_000_000_000_000_000L in
      let revs =
        List.init 600 Fun.id
        |> List.fold_left_map
             (fun rev _ -> (Mist.Tid.next (Some rev), rev))
             first
        |> snd
      in
      let last = List.nth revs 599 in
      let%lwt () =
        Lwt_list.iter_s
          (fun space ->
            let%lwt () = create_space ~space store in
            List.mapi
              (fun i rev ->
                Printf.sprintf "('%s', 'did:plc:%d', '%s', 'a', x'00', %s)"
                  (Space_uri.space_to_string space)
                  i rev
                  (* some were removed before *)
                  (if i mod 100 = 50 then "77" else "NULL") )
              revs
            |> String.concat ", "
            |> ( ^ ) "INSERT INTO space_writer VALUES "
            |> execute store.db )
          [own; another]
      in
      let writers_of ?cursor space =
        Store.read store (fun conn ->
            Store.list_writers ?cursor conn space ~limit:1000 )
      in
      let removed () =
        query store.db
          (Printf.sprintf
             "SELECT did || space_rev || removed_at FROM space_writer WHERE \
              space = '%s' AND removed_at IS NOT NULL ORDER BY space_rev"
             (Space_uri.space_to_string own) )
      in
      let is_removed (writer : Store.writer) = writer.state = Removed in
      let%lwt others = writers_of another in
      let%lwt removed_before = removed () in
      check int "a few" 6 (List.length removed_before) ;
      let%lwt deleted =
        Store.transact store (fun tx -> Store.delete_space tx own)
      in
      check bool "deleted" true deleted ;
      let%lwt all = writers_of own in
      check int "everyone" 600 (List.length all) ;
      check bool "is removed" true (List.for_all is_removed all) ;
      let%lwt news = writers_of ~cursor:last own in
      check int "it's news, except for those who were before" 594
        (List.length news) ;
      let news =
        List.map (fun ({space_rev; _} : Store.writer) -> space_rev) news
      in
      check bool "valid" true (List.for_all Mist.Tid.is_valid news) ;
      check (list string) "each has a rev of its own"
        (List.sort_uniq compare news)
        news ;
      let%lwt removed_after = removed () in
      check (list string) "nothing new about those" removed_before
        (List.take 6 removed_after) ;
      let%lwt others_after = writers_of another in
      check bool "the other space is as before" true (others = others_after) ;
      Lwt.return_unit )

let test_list_spaces =
  with_store (fun store ->
      let space authority space_type skey : Space_uri.space =
        {authority; space_type; skey}
      in
      let a = space did "com.example.a" "1" in
      let a_empty = space did "com.example.a" "2" in
      let deleted = space did "com.example.a" "3" in
      let b = space did "com.example.b" "1" in
      let friend = space "did:plc:friend" "com.example.a" "1" in
      (* its did starts with the other one's *)
      let friend2 = space "did:plc:friend2" "com.example.a" "com.example.b" in
      let%lwt () =
        Lwt_list.iter_s
          (fun space -> create_space ~space store)
          [a; a_empty; deleted; b]
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun space -> write_ ~space store [create "com.example.foo/a" "a"])
          [a; deleted; b; friend; friend2]
      in
      let%lwt _ =
        Store.transact store (fun tx -> Store.delete_space tx deleted)
      in
      let%lwt () =
        execute store.db
          (Printf.sprintf
             "INSERT INTO space_writer VALUES ('%s', 'did:plc:x', 'aa', 'zz', \
              x'00', NULL), ('%s', 'did:plc:y', 'zz', 'a', x'00', 5)"
             (Space_uri.space_to_string a)
             (Space_uri.space_to_string a) )
      in
      let list ?authority ?space_type ?cursor ?(limit = 100) () =
        Store.read store (fun conn ->
            Store.list_spaces ?authority ?space_type ?cursor conn ~limit )
      in
      let check_list name expected spaces =
        check (Alcotest.list string) name
          (List.map Space_uri.space_to_string expected)
          (List.map (fun ({uri; _} : Store.listed_space) -> uri) spaces)
      in
      let all = [friend; friend2; a; a_empty; b] in
      let%lwt spaces = list () in
      check_list "all" all spaces ;
      let%lwt () =
        Lwt_list.iter_s
          (fun (space, ({repo; space_rev; _} : Store.listed_space)) ->
            let%lwt actual = get_repo ~space store in
            check bool "its repo" true (repo = actual) ;
            check bool "exists" (space <> a_empty) (repo <> None) ;
            check bool "space rev" true
              ( if space = a then space_rev = Some "zz"
                else if space = b then
                  Option.fold space_rev ~none:false ~some:Mist.Tid.is_valid
                else space_rev = None ) ;
            Lwt.return_unit )
          (List.combine all spaces)
      in
      let%lwt spaces = list ~authority:did () in
      check_list "by authority" [a; a_empty; b] spaces ;
      let%lwt spaces = list ~authority:"did:plc:friend" () in
      check_list "not by the start of a did" [friend] spaces ;
      let%lwt spaces = list ~authority:"did:plc:nobody" () in
      check_list "none" [] spaces ;
      let%lwt spaces = list ~space_type:"com.example.a" () in
      check_list "by type" [friend; friend2; a; a_empty] spaces ;
      let%lwt spaces = list ~space_type:"com.example.b" () in
      check_list "not by key" [b] spaces ;
      let%lwt spaces = list ~authority:did ~space_type:"com.example.b" () in
      check_list "by both" [b] spaces ;
      let rec pages ?authority cursor =
        let%lwt page = list ?authority ?cursor ~limit:2 () in
        match List.rev page with
        | [] ->
            Lwt.return []
        | {uri; _} :: _ ->
            pages ?authority (Some uri) >|= ( @ ) page
      in
      let%lwt spaces = pages None in
      check_list "in pages" all spaces ;
      let%lwt spaces = pages ~authority:did None in
      check_list "in pages by authority" [a; a_empty; b] spaces ;
      let%lwt spaces = list ~authority:did ~cursor:"" () in
      check_list "empty cursor" [a; a_empty; b] spaces ;
      let%lwt spaces =
        list ~authority:did ~cursor:(Space_uri.space_to_string friend) ()
      in
      check_list "cursor from before the authority" [a; a_empty; b] spaces ;
      Lwt.return_unit )

(* every blob is public until this has run *)
let test_not_backfilled =
  with_store ~backfilled:false (fun store ->
      let write () = write store [create "com.example.foo/a" "a"] in
      let%lwt () = fails_with "write" "NotReady" store write in
      let%lwt repo = get_repo store in
      check bool "no repo" true (repo = None) ;
      let%lwt _ = User_store.backfill_blob_refs store.db in
      let%lwt _ = write () in
      let%lwt () =
        execute store.db
          "DELETE FROM schema_migrations WHERE name = 'backfill_blob_refs'"
      in
      let%lwt () =
        fails_with "among others" "NotReady" store (fun () ->
            Store.transact store (fun tx ->
                Store.apply_writes tx other
                  [delete "com.example.foo/a"; create "com.example.foo/b" "b"] ) )
      in
      (* there's always a way to get rid of something *)
      write_ store [delete "com.example.foo/a"] )

(* blobs are shared between spaces and the public repo, but what one of them says
   about a blob isn't true for the others *)
let test_shared_blobs =
  with_store (fun store ->
      let a = "com.example.foo/a" and b = "com.example.foo/b" in
      let second = {other with skey= "second"} in
      let%lwt blob = upload store "shared" in
      let exists name expected =
        let%lwt blob = User_store.get_blob store blob in
        check bool name expected (blob <> None) ;
        Lwt.return_unit
      in
      let in_space name space expected =
        let%lwt has_blob =
          Store.read store (fun conn -> Store.has_blob conn space blob)
        in
        check bool name expected has_blob ;
        Lwt.return_unit
      in
      let is_public name expected =
        let%lwt blob = User_store.get_public_blob_metadata store blob in
        check bool name expected (blob <> None) ;
        Lwt.return_unit
      in
      let%lwt () = in_space "not used yet" other false in
      let%lwt () = write_ store [create a "a" ~blobs:[blob]] in
      let%lwt () = in_space "used" other true in
      let%lwt () = in_space "but not there" second false in
      let%lwt () = is_public "nor in public" false in
      let%lwt public =
        User_store.list_public_blobs store ~limit:10 ~cursor:""
      in
      check int "not listed" 0 (List.length public) ;
      let%lwt () =
        write_ ~space:second store [create a "a" ~blobs:[blob; blob]]
      in
      let%lwt () = write_ store [delete a] in
      let%lwt () = in_space "not anymore" other false in
      let%lwt () = in_space "still used there" second true in
      let%lwt () = exists "still exists" true in
      (* a public record that goes away *)
      let%lwt () =
        Lwt_list.iter_s (execute store.db)
          [ "INSERT INTO records VALUES ('com.example.foo/p', 'c', 'd', 's')"
          ; Printf.sprintf
              "INSERT INTO blobs_records (blob_cid, record_path) VALUES ('%s', \
               'com.example.foo/p')"
              (Cid.to_string blob) ]
      in
      let%lwt () = is_public "public now" true in
      let%lwt () = write_ ~space:second store [delete a] in
      let%lwt () = exists "used in public" true in
      let%lwt () = write_ store [create a "a" ~blobs:[blob]] in
      let%lwt () = execute store.db "DELETE FROM records" in
      let%lwt () =
        User_store.write_transaction store
          (User_store.delete_unused_blobs [blob])
      in
      let%lwt () = is_public "not public anymore" false in
      let%lwt () = exists "used in a space" true in
      (* moving it in one batch *)
      let%lwt () = write_ store [delete a; create b "b" ~blobs:[blob]] in
      let%lwt () = exists "moved" true in
      let%lwt () = write_ store [create a "a" ~blobs:[blob]; delete b] in
      let%lwt () = exists "moved back" true in
      let%lwt () = write_ store [update a "a"; update a "a" ~blobs:[blob]] in
      let%lwt () = exists "dropped and used again" true in
      (* moving it between spaces in one transaction *)
      let%lwt () =
        Store.transact store (fun tx ->
            let%lwt _ = Store.apply_writes tx other [delete a] in
            let%lwt _ =
              Store.apply_writes tx second [create b "b" ~blobs:[blob]]
            in
            Lwt.return_unit )
      in
      let%lwt () = exists "moved to another space" true in
      let%lwt () =
        Store.transact store (fun tx ->
            Store.clear_records tx second >|= ignore )
      in
      let%lwt () = exists "not used anymore" false in
      let%lwt () = User_store.wait_for_tidying store in
      check bool "nor is its file" false
        (Sys.file_exists
           (Blob_store.local_path ~did ~cid:(Cid.to_string blob)) ) ;
      Lwt.return_unit )

(* in this process and in another one *)
let test_simultaneous_writes =
  with_store (fun store ->
      let%lwt path =
        query store.db
          "SELECT file FROM pragma_database_list WHERE name = 'main'"
        >|= List.hd
      in
      let%lwt second_db =
        Util.Sqlite.connect (Uri.of_string ("sqlite3://" ^ path))
      in
      (* another process doesn't have the same locks *)
      let second = {store with db= second_db} in
      let write_from (store : User_store.t) i =
        let writes =
          [ create (Printf.sprintf "com.example.foo/%d" i) "a"
          ; create (Printf.sprintf "com.example.bar/%d" i) "a" ]
        in
        if store == second then
          (* like Store.transact, without its lock *)
          Util.Sqlite.transaction ~immediate:true store.db (fun conn ->
              Store.apply_writes (Store.new_tx store conn) other writes )
        else write store writes
      in
      let%lwt commits =
        Lwt.finalize
          (fun () ->
            Lwt_list.map_p
              (fun i -> write_from (if i mod 4 = 0 then second else store) i)
              (List.init 60 Fun.id) )
          (fun () -> Util.Sqlite.close second_db)
      in
      let revs =
        List.map
          (fun commit -> (Option.get commit : Store.commit).repo.rev)
          commits
      in
      check int "every rev is different" 60
        (List.length (List.sort_uniq String.compare revs)) ;
      let%lwt records =
        Store.read store (fun conn -> Store.list_records conn other ~limit:1000)
      in
      check int "every record" 120 (List.length records) ;
      let%lwt repo = get_repo store in
      let {hash; rev} : Store.repo = Option.get repo in
      check bool "hash" true
        (Lthash.equal hash
           (hash_of_records
              (List.map
                 (fun ({path; cid; _} : Store.record) -> (path, cid))
                 records ) ) ) ;
      check string "the last rev" (List.fold_left max "" revs) rev ;
      let%lwt ops =
        Store.read store (fun conn -> Store.list_ops conn other ~limit:1000)
      in
      check int "every operation" 120 (List.length ops) ;
      Lwt.return_unit )

(* a store that's from before spaces existed *)
(* something can still have the store when the account's files are deleted *)
let test_deleted_store () =
  Lwt_main.run
    (let did = "did:plc:deletedspacestoretest" in
     let file = Util.Constants.user_db_filepath did in
     let%lwt store = User_store.connect ~create:true did in
     let%lwt () = User_store.wait_for_tidying store in
     let%lwt _ = User_store.count_blobs store in
     Hashtbl.remove User_store.pool_cache did ;
     let%lwt () = Util.Sqlite.close store.db in
     List.iter
       (fun suffix -> try Sys.remove (file ^ suffix) with Sys_error _ -> ())
       [""; "-wal"; "-shm"] ;
     let%lwt () =
       match%lwt User_store.count_blobs store with
       | _ ->
           fail "shouldn't have a database"
       | exception _ ->
           Lwt.return_unit
     in
     check bool "the file doesn't come back" false (Sys.file_exists file) ;
     match%lwt User_store.connect did with
     | _ ->
         fail "shouldn't exist"
     | exception _ ->
         check bool "or when it's opened" false (Sys.file_exists file) ;
         Lwt.return_unit )

(* while a database is open, sqlite has a lock on this part of its file *)
let is_locked file =
  match Lwt_unix.fork () with
  | 0 ->
      (* a process doesn't see its own locks *)
      let fd = Unix.openfile file [O_RDWR] 0 in
      ignore (Unix.lseek fd 0x40000002 SEEK_SET) ;
      Unix._exit
        ( match Unix.lockf fd F_TEST 510 with
        | () ->
            0
        | exception Unix.Unix_error _ ->
            1 )
  | pid ->
      let%lwt _, status = Lwt_unix.waitpid [] pid in
      Lwt.return (status = WEXITED 1)

let test_connected_twice () =
  Lwt_main.run
    (let did = "did:plc:connectedtwicetest" in
     let file = Util.Constants.user_db_filepath did in
     let connect () =
       Hashtbl.remove User_store.pool_cache did ;
       let%lwt store = User_store.connect ~create:true did in
       let%lwt () = User_store.wait_for_tidying store in
       Lwt.return store
     in
     let%lwt first = connect () in
     let%lwt before = is_locked file in
     check bool "locked" true before ;
     let%lwt second = connect () in
     let%lwt after = is_locked file in
     check bool "still locked" true after ;
     let%lwt () =
       Lwt_list.iter_s
         (fun (store : User_store.t) -> Util.Sqlite.close store.db)
         [first; second]
     in
     let%lwt closed = is_locked file in
     check bool "until it's closed" false closed ;
     Hashtbl.remove User_store.pool_cache did ;
     List.iter
       (fun suffix -> try Sys.remove (file ^ suffix) with Sys_error _ -> ())
       [""; "-wal"; "-shm"] ;
     Lwt.return_unit )

let test_old_store () =
  Lwt_main.run
    (let did = "did:plc:oldspacestoretest" in
     let file = Util.Constants.user_db_filepath did in
     Util.mkfile_p file ~perm:0o644 ;
     let%lwt db =
       Util.Sqlite.connect ~create:true (Util.Constants.user_db_location did)
     in
     let%lwt () = Migrations.run_migrations User_store db in
     let%lwt () =
       Lwt_list.iter_s (execute db)
         [ "DROP TABLE unused_file"
         ; "DROP INDEX blobs_s3_key_idx"
         ; "ALTER TABLE blobs DROP COLUMN s3_key"
         ; "DROP TABLE space_op"
         ; "DROP TABLE space_record_blob"
         ; "DROP TABLE space_record"
         ; "DROP TABLE space_repo"
         ; "DROP TABLE space_registration"
         ; "DROP TABLE space_writer"
         ; "DROP TABLE space_member"
         ; "DROP TABLE space"
         ; "DELETE FROM schema_migrations WHERE name IN ('spaces', \
            'private_blobs')" ]
     in
     let data = Bytes.of_string "old" in
     let cid = Cid.create Raw data in
     let%lwt () =
       Blob_store.with_new_file ~did (fun file ->
           let%lwt () = Util.Temp_file.write file data in
           Blob_store.put ~did ~cid ~storage:Local (New_file file)
           >|= Result.get_ok )
     in
     let%lwt () =
       execute db
         (Printf.sprintf
            "INSERT INTO blobs (cid, mimetype, storage) VALUES ('%s', \
             'text/plain', 'local'), ('bafkreiold', 'text/plain', 's3')"
            (Cid.to_string cid) )
     in
     let%lwt () = Util.Sqlite.close db in
     Lwt.finalize
       (fun () ->
         (* the first thing that uses an account can be something that only reads *)
         let%lwt readonly = User_store.connect_readonly did in
         let%lwt blob = User_store.get_blob readonly cid in
         check bool "the blob is still there" true
           ( Option.map
               (fun (b : User_store.Types.blob_with_contents) -> b.data)
               blob
           = Some data ) ;
         let%lwt () =
           match%lwt execute readonly.db "DELETE FROM blobs" with
           | () ->
               fail "shouldn't be able to write"
           | exception Caqti_error.Exn _ ->
               Lwt.return_unit
         in
         let%lwt store = User_store.connect did in
         let%lwt storage =
           query store.db
             "SELECT storage || coalesce(s3_key, '-') FROM blobs ORDER BY 1"
         in
         check (list string) "storage" ["local-"; "s3-"] storage ;
         let space = {other with skey= "old"} in
         let%lwt () =
           write_ ~space store [create "com.example.foo/a" "a" ~blobs:[cid]]
         in
         let%lwt () = User_store.wait_for_tidying store in
         let%lwt () = Util.Sqlite.close readonly.db in
         Util.Sqlite.close store.db )
       (fun () ->
         Hashtbl.remove User_store.pool_cache did ;
         Sys.remove (Blob_store.local_path ~did ~cid:(Cid.to_string cid)) ;
         List.iter
           (fun suffix ->
             try Sys.remove (file ^ suffix) with Sys_error _ -> () )
           [""; "-wal"; "-shm"] ;
         Lwt.return_unit ) )

let () =
  run "space store"
    [ ( "store"
      , List.map
          (fun (name, test) -> test_case name `Quick test)
          [ ("random batches", test_random_batches)
          ; ("errors", test_errors)
          ; ("record size", test_record_size)
          ; ("spaces", test_spaces)
          ; ("order and pages", test_order_and_pages)
          ; ("log", test_log)
          ; ("revs after a clock change", test_rev_after_clock_change)
          ; ("former writers", test_former_writers)
          ; ("list spaces", test_list_spaces)
          ; ("not backfilled", test_not_backfilled)
          ; ("shared blobs", test_shared_blobs)
          ; ("simultaneous writes", test_simultaneous_writes)
          ; ("connected twice", test_connected_twice)
          ; ("old store", test_old_store)
          ; ("deleted store", test_deleted_store) ] ) ]
