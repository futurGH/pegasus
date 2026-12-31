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

let () =
  run "space store"
    [ ( "store"
      , List.map
          (fun (name, test) -> test_case name `Quick test)
          [ ("random batches", test_random_batches)
          ; ("order and pages", test_order_and_pages)
          ; ("shared blobs", test_shared_blobs)
          ; ("simultaneous writes", test_simultaneous_writes)
          ] ) ]
