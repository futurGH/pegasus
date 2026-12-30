open Alcotest
open Pegasus
open Pegasus.Util.Syntax

let did = "did:example:repoimporttest"

let collection = "app.example.note"

let kilobyte = 1024

let megabyte = 1024 * kilobyte

(* repositories always use the main database, so these tests do too *)
let with_account f () =
  Lwt_main.run
    (let%lwt db = Data_store.connect ~create:true () in
     let signing_key, _ = Kleidos.K256.generate_keypair () in
     let kem_key, _ = Kleidos.P256.generate_keypair () in
     let%lwt () =
       Data_store.create_actor db ~did ~handle:"repo-import.invalid"
         ~email:"repo-import@example.invalid" ~password:"test-only"
         ~signing_key:(Kleidos.K256.privkey_to_multikey signing_key)
         ~kem_key:(Kleidos.P256.privkey_to_multikey kem_key)
     in
     Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
     Lwt.finalize
       (fun () ->
         let%lwt repo = Repository.load ~create:true did in
         let%lwt _ = Repository.put_initial_commit repo in
         f repo )
       (fun () ->
         let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
         Lwt.return_unit ) )

let with_ref reference value f =
  let previous = !reference in
  reference := value ;
  Lwt.finalize f (fun () ->
      reference := previous ;
      Lwt.return_unit )

(* making repos *)

let block value : Cid.t * bytes =
  let data = Dag_cbor.encode value in
  (Cid.create Dcbor data, data)

let map properties : Dag_cbor.value =
  `Map (Dag_cbor.String_map.of_list properties)

let record ?(fields = []) text =
  block
    (map (("$type", `String collection) :: ("text", `String text) :: fields))

let link = Option.fold ~none:`Null ~some:(fun cid -> `Link cid)

(* each entry is how much of its key is the same as in the last one, the rest of the
   key, its record, and what comes after it *)
let node ?left entries =
  block
    (map
       [ ("l", link left)
       ; ( "e"
         , `Array
             ( List.map
                 (fun (shared, key, record, right) ->
                   map
                     [ ("p", `Integer (Int64.of_int shared))
                     ; ("k", `Bytes (Bytes.of_string key))
                     ; ("v", `Link record)
                     ; ("t", link right) ] )
                 entries
             |> Array.of_list ) ) ] )

let path rkey = collection ^ "/" ^ rkey

let entry ?right ?(shared = 0) key (record, _) = (shared, key, record, right)

(* [blocks] after a commit for the tree at [data] *)
let make_car ?(commit = Fun.id) (repo : Repository.t) data blocks : Car.stream =
  let _, _, commit_bytes = Repository.create_commit repo ~previous:None data in
  let root, commit_bytes =
    match Dag_cbor.decode commit_bytes with
    | `Map properties ->
        block (`Map (commit properties))
    | _ ->
        assert false
  in
  Car.blocks_to_stream root (Lwt_seq.cons (root, commit_bytes) blocks)

let car ?commit repo data blocks =
  make_car ?commit repo data (Lwt_seq.of_list blocks)

let import ?before_replacing (repo : Repository.t) stream =
  let current = Kleidos.derive_pubkey repo.key in
  Repository.import_car ?before_replacing repo stream ~signing_keys:(fun _ ->
      Lwt.return Repository.{current; earlier= (fun () -> Lwt.return_nil)} )

let import_exn ?before_replacing repo stream =
  match%lwt import ?before_replacing repo stream with
  | Ok _ ->
      Lwt.return_unit
  | Error exn ->
      Lwt.reraise exn

(* what's in the database, without the time that each record was saved *)

type saved =
  { commit: string list
  ; nodes: (string * string) list
  ; records: (string * string * string) list
  ; blobs: (string * string) list }

let saved (repo : Repository.t) : saved Lwt.t =
  Util.Sqlite.use_pool repo.db.db (fun conn ->
      let open Lwt_result.Syntax in
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      let list row query =
        C.collect_list
          Caqti_request.Infix.((Caqti_type.unit ->* row) ~oneshot:true query)
          ()
      in
      let open Caqti_type in
      let* commit = list string "SELECT cid FROM repo_commit" in
      let* nodes =
        list (t2 string string) "SELECT cid, hex(data) FROM mst ORDER BY cid"
      in
      let* records =
        list (t3 string string string)
          "SELECT path, cid, typeof(data) || hex(data) FROM records ORDER BY \
           path"
      in
      let* blobs =
        list (t2 string string)
          "SELECT record_path, blob_cid FROM blobs_records ORDER BY 1, 2"
      in
      Lwt.return_ok {commit; nodes; records; blobs} )

let check_same name expected actual =
  check (list string) (name ^ ": commit") expected.commit actual.commit ;
  let short = String.sub in
  let summary (path, cid, data) =
    (path ^ " " ^ cid, short data 0 (Int.min 40 (String.length data)))
  in
  check
    (list (pair string string))
    (name ^ ": records")
    (List.map summary expected.records)
    (List.map summary actual.records) ;
  check
    (list (pair string string))
    (name ^ ": blobs") expected.blobs actual.blobs ;
  check (list string) (name ^ ": nodes")
    (List.map fst expected.nodes)
    (List.map fst actual.nodes) ;
  (* they can be too large to show *)
  check bool (name ^ ": everything") true (expected = actual)

let temporary_files () =
  Sys.readdir Util.Constants.data_dir
  |> Array.to_list
  |> List.filter (String.starts_with ~prefix:"etilqs")

let check_nothing_left () =
  check (list string) "temporary files" [] (temporary_files ()) ;
  check int "reservations" 0 (List.length !Incoming_repo.reservations) ;
  let wal = Util.Constants.user_db_filepath did ^ "-wal" in
  let size = if Sys.file_exists wal then (Unix.stat wal).st_size else 0 in
  if size > megabyte then failf "the wal still has %d bytes" size

(* imports *)

let write repo writes =
  let%lwt _ = Repository.apply_writes repo writes None in
  Lwt.return_unit

let create ?(fields = []) rkey text : Repository.repo_write =
  Create
    { type'= "com.atproto.repo.applyWrites#create"
    ; collection
    ; rkey= Some rkey
    ; value=
        `Assoc
          (("$type", `String collection) :: ("text", `String text) :: fields)
        |> Repository.Lex.repo_record_of_yojson |> Result.get_ok }

let blob_cid name = Cid.create Raw (Bytes.of_string name)

let blob name =
  `Assoc
    [ ("$type", `String "blob")
    ; ("ref", Cid.to_yojson (blob_cid name))
    ; ("mimeType", `String "image/png")
    ; ("size", `Int 1) ]

let shuffle blocks =
  let random = Random.State.make [|20261229|] in
  List.map (fun block -> (Random.State.bits random, block)) blocks
  |> List.sort (fun (a, _) (b, _) -> Int.compare a b)
  |> List.map snd

(* the blocks can be in any order, and the same as before is saved *)
let test_any_order repo =
  let small =
    List.init 1500 (fun i ->
        let fields =
          if i mod 100 = 0 then
            [ ( "images"
              , `List [blob (string_of_int i); blob (string_of_int (i / 200))]
              ) ]
          else []
        in
        create ~fields (Printf.sprintf "small-%04d" i) (string_of_int (i / 2)) )
  in
  let large =
    List.init 6 (fun i ->
        create
          (Printf.sprintf "large-%d" i)
          (String.make (700 * kilobyte) (Char.chr (97 + i))) )
  in
  let%lwt () = Lwt_list.iter_s (write repo) [small; large] in
  let%lwt expected = saved repo in
  check int "records" 1506 (List.length expected.records) ;
  check int "blobs" 29 (List.length expected.blobs) ;
  let%lwt stream = Repository.export_car repo in
  let%lwt roots, blocks = Car.read_car_stream stream in
  let%lwt blocks = Lwt_seq.to_list blocks in
  let root = List.hd roots in
  (* writes leave the nodes that they replace *)
  let is_in_repo (node, _) =
    List.exists (fun (cid, _) -> Cid.to_string cid = node) blocks
  in
  let expected = {expected with nodes= List.filter is_in_repo expected.nodes} in
  let unrelated =
    List.init 2000 (fun i -> block (`Integer (Int64.of_int i)))
    @ [ (Cid.create Raw (Bytes.of_string "raw"), Bytes.of_string "raw")
      ; (Cid.create Raw Bytes.empty, Bytes.empty)
        (* not a record, but nothing says that it is one *)
      ; (let data = Bytes.of_string "\xff" in
         (Cid.create Dcbor data, data) ) ]
  in
  let other = record "something else" in
  let other_root, other_node = node [entry (path "other") other] in
  let check_commit name =
    let%lwt commit = User_store.get_commit repo.db in
    check (option string)
      (name ^ ": commit in memory")
      (Option.map (fun (cid, _) -> Cid.to_string cid) commit)
      (Option.map (fun (cid, _) -> Cid.to_string cid) repo.commit) ;
    Lwt.return_unit
  in
  Lwt_list.iter_s
    (fun (name, blocks) ->
      let%lwt () =
        import_exn repo (car repo other_root [(other_root, other_node); other])
      in
      let%lwt between = saved repo in
      check int (name ^ ": before it") 1 (List.length between.records) ;
      let%lwt () = check_commit (name ^ ": before it") in
      let%lwt () =
        import_exn repo (Car.blocks_to_stream root (Lwt_seq.of_list blocks))
      in
      let%lwt actual = saved repo in
      check_same name expected actual ;
      check_nothing_left () ;
      check_commit name )
    [ ("the same order", blocks)
    ; ("reversed", List.rev blocks)
    ; ("shuffled", shuffle blocks)
    ; ("everything twice", shuffle (blocks @ blocks))
    ; ("with others", shuffle (unrelated @ blocks)) ]

(* a tree that isn't the one with these keys was never refused, and it's signed by its
   owner. the record that comes last is the one that counts *)
let test_unusual_trees repo =
  let a = record "a" and b = record "b" in
  let low = node [entry (path "a") a; entry ~shared:17 "b" b] in
  let check_records name expected blocks root =
    let%lwt () = import_exn repo (car repo root blocks) in
    let%lwt {records; _} = saved repo in
    check
      (list (pair string string))
      name
      (List.map
         (fun (rkey, (cid, _)) -> (path rkey, Cid.to_string cid))
         expected )
      (List.map (fun (path, cid, _) -> (path, cid)) records) ;
    check_nothing_left () ;
    Lwt.return_unit
  in
  (* the second one is relative to the key before it *)
  let after = node [entry ~shared:17 "c" a; entry ~shared:17 "d" b] in
  let both = node ~left:(fst low) [entry ~right:(fst after) (path "bb") a] in
  let%lwt () =
    check_records "keys that continue the one before"
      [("a", a); ("b", b); ("bb", a); ("c", a); ("d", b)]
      [a; b; low; after; both] (fst both)
  in
  let twice = node ~left:(fst low) [entry ~right:(fst low) (path "c") a] in
  let%lwt () =
    check_records "a node that's there twice"
      [("a", a); ("b", b); ("c", a)]
      [a; b; low; twice] (fst twice)
  in
  let nothing = node [] in
  let%lwt () = check_records "nothing" [] [nothing] (fst nothing) in
  let rec chain blocks length =
    if length = 0 then blocks
    else chain (node ~left:(fst (List.hd blocks)) [] :: blocks) (length - 1)
  in
  let deep = chain [low; a; b] Incoming_repo.max_depth in
  check_records "as deep as it can be"
    [("a", a); ("b", b)]
    deep
    (fst (List.hd deep))

let test_refused repo =
  let%lwt () = write repo [create "here" "here"] in
  let%lwt before = saved repo in
  let a = record "a" and b = record "b" in
  let root = node [entry (path "a") a; entry ~shared:17 "b" b] in
  let blocks = [root; a; b] in
  let without block = List.filter (fun other -> other != block) blocks in
  let one_record block = (node [entry (path "a") block], block) in
  let with_record block =
    let root, block = one_record block in
    car repo (fst root) [root; block]
  in
  let raw data =
    let data = Bytes.of_string data in
    (Cid.create Dcbor data, data)
  in
  let rec chain blocks length =
    if length = 0 then blocks
    else chain (node ~left:(fst (List.hd blocks)) [] :: blocks) (length - 1)
  in
  let deep = chain blocks (Incoming_repo.max_depth + 1) in
  let wide =
    node (List.init 25_000 (fun i -> entry (path (string_of_int i)) a))
  in
  let with_key key =
    let root = node [entry key a] in
    car repo (fst root) [root; a]
  in
  let commit change = car ~commit:change repo (fst root) blocks in
  let set name value = Dag_cbor.String_map.add name value in
  let roots roots =
    let header =
      Dag_cbor.encode
        (map
           [ ("version", `Integer 1L)
           ; ("roots", `Array (Array.map (fun cid -> `Link cid) roots)) ] )
    in
    Lwt_seq.of_list (Car.Varint.encode (Bytes.length header) :: [header])
  in
  let cases =
    [ ( "without a node"
      , (fun () -> car repo (fst root) (without root))
      , "missing mst node block: " ^ Cid.to_string (fst root) )
    ; ( "without a record"
      , (fun () -> car repo (fst root) (without b))
      , "missing record block: " ^ Cid.to_string (fst b) )
    ; ( "a block that doesn't match its cid"
      , (fun () -> car repo (fst root) [root; (fst a, snd b); b])
      , "CAR block does not match cid " ^ Cid.to_string (fst a) )
    ; ( "without the commit"
      , (fun () -> Car.blocks_to_stream (fst a) (Lwt_seq.of_list [b]))
      , "commit block not found in CAR" )
    ; ("no roots", (fun () -> roots [||]), "invalid number of roots")
    ; ( "two roots"
      , (fun () -> roots [|fst a; fst b|])
      , "invalid number of roots" )
    ; ( "a commit of someone else"
      , (fun () -> commit (set "did" (`String "did:example:other")))
      , "did does not match commit did" )
    ; ( "another signature"
      , (fun () -> commit (set "sig" (`Bytes (Bytes.make 64 'a'))))
      , "repository commit signature is invalid" )
    ; ( "a commit that's too large"
      , (fun () ->
          commit (set "more" (`String (String.make (64 * kilobyte) 'a'))) )
      , "invalid commit: it's too large" )
    ; ( "a record instead of a node"
      , (fun () -> car repo (fst a) [a])
      , "mst node" )
    ; ( "an empty block instead of a node"
      , (fun () -> car repo (fst (raw "")) [raw ""])
      , "no more bytes" )
    ; ( "a record that isn't a map"
      , (fun () -> with_record (block (`Array [||])))
      , path "a" ^ ": Decoded non-record value" )
    ; ( "a record that ends too early"
      , (fun () -> with_record (raw "\xa1\x61a"))
      , path "a" ^ ": " )
    ; ( "a record that's nested too deep"
      , (fun () ->
          with_record (raw ("\xa1\x61a" ^ String.make 100_000 '\x81' ^ "\x00")) )
      , path "a" ^ ": nested more than" )
    ; ( "a tree that's too deep"
      , (fun () -> car repo (fst (List.hd deep)) deep)
      , "the mst is too deep" )
    ; ( "a node that's too large"
      , (fun () -> car repo (fst wide) [wide; a])
      , "an mst node is too large" )
    ; ( "a path without a collection"
      , (fun () -> with_key "a")
      , {|invalid mst key: "a"|} )
    ; ( "a path with a space"
      , (fun () -> with_key (path "a b"))
      , Printf.sprintf {|invalid mst key: "%s"|} (path "a b") )
    ; ( "a path that's too long"
      , (fun () -> with_key (path (String.make 1024 'a')))
      , {|aaaa..."|} )
    ; ( "a record that's too large"
      , (fun () ->
          with_record
            (record (String.make (Incoming_repo.max_block_size + 1) 'a')) )
      , "CAR section exceeds" )
    ; ( "the end is missing"
      , (fun () () ->
          let%lwt data = Car.collect_stream (car repo (fst root) blocks) in
          let data = Bytes.sub data 0 (Bytes.length data - 1) in
          Lwt.return (Lwt_seq.Cons (data, Lwt_seq.empty)) )
      , "unexpected end of car stream" )
    ; ( "a sender that fails"
      , (fun () ->
          Lwt_seq.append
            (car repo (fst root) blocks)
            (fun () -> Lwt.fail_with "gone") )
      , "gone" ) ]
  in
  let contains text part =
    match Str.search_forward (Str.regexp_string part) text 0 with
    | _ ->
        true
    | exception Not_found ->
        false
  in
  let refuses ?before_replacing name stream expected =
    let%lwt () =
      match%lwt import ?before_replacing repo stream with
      | Ok _ ->
          fail (name ^ ": was imported")
      | Error (Failure reason | Invalid_argument reason) ->
          if not (contains reason expected) then
            failf "%s: %S instead of %S" name reason expected ;
          Lwt.return_unit
      | Error exn ->
          Lwt.reraise exn
    in
    let%lwt after = saved repo in
    check_same name before after ;
    check_nothing_left () ;
    Lwt.return_unit
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, stream, expected) -> refuses name (stream ()) expected)
      cases
  in
  let%lwt () =
    refuses "refused in the end"
      (car repo (fst root) blocks)
      "not this one: 2"
      ~before_replacing:(fun ~record_count _ ->
        failwith (Printf.sprintf "not this one: %d" record_count) )
  in
  (* all of it, or what would be saved *)
  let large = record (String.make (100 * kilobyte) 'a') in
  let shared =
    node (List.init 30 (fun i -> entry (path (string_of_int i)) large))
  in
  let%lwt () =
    with_ref Incoming_repo.max_size megabyte (fun () ->
        let%lwt () =
          refuses "larger than the limit"
            (make_car repo (fst root)
               (Lwt_seq.append (Lwt_seq.of_list blocks)
                  ( Lwt_seq.unfold (fun i -> Some (i, i + 1)) 0
                  |> Lwt_seq.map (fun i ->
                      record (String.make (10 * kilobyte) 'a' ^ string_of_int i) )
                  ) ) )
            "larger than the 1 MB that"
        in
        refuses "many records that are the same"
          (car repo (fst shared) [shared; large])
          "larger than the 1 MB that" )
  in
  (* what's saved about the blobs of a record has its path, too *)
  let blobs =
    record "blobs"
      ~fields:
        [ ( "images"
          , `Array
              (Array.init 100 (fun i ->
                   map
                     [ ("$type", `String "blob")
                     ; ("ref", `Link (blob_cid (string_of_int i))) ] ) ) ) ]
  in
  let long i = path (String.make 900 'a' ^ Printf.sprintf "%03d" i) in
  let with_blobs count =
    let root = node (List.init count (fun i -> entry (long i) blobs)) in
    car repo (fst root) [root; blobs]
  in
  let%lwt () =
    with_ref Incoming_repo.max_size megabyte (fun () ->
        let%lwt () =
          refuses "many blobs" (with_blobs 11) "larger than the 1 MB that"
        in
        import_exn repo (with_blobs 10) )
  in
  (* it's fine otherwise *)
  let%lwt () = import_exn repo (car repo (fst shared) [shared; large]) in
  let%lwt {records; _} = saved repo in
  check int "records" 30 (List.length records) ;
  check_nothing_left () ;
  Lwt.return_unit

let test_disk_space repo =
  let%lwt () = write repo [create "here" "here"] in
  let%lwt before = saved repo in
  (* what's written is in the memory first, up to 2 MB of it. apple's sqlite would keep
     80 MB there *)
  let%lwt () =
    Lwt_list.iter_s
      (fun query ->
        Util.Sqlite.use_pool repo.db.db (fun conn ->
            let module C = (val conn : Caqti_lwt.CONNECTION) in
            C.exec
              Caqti_request.Infix.(
                Caqti_type.(unit ->. unit) ~oneshot:true query )
              () ) )
      ["PRAGMA cache_size=-2000"; "PRAGMA cache_spill=1"]
  in
  let records =
    List.init 5 (fun i ->
        ( path (string_of_int i)
        , record (String.make megabyte 'a' ^ string_of_int i) ) )
  in
  let root =
    node (List.map (fun (path, record) -> entry path record) records)
  in
  let stream () = car repo (fst root) (root :: List.map snd records) in
  (* others can write and delete files meanwhile *)
  let free () = Util.free_space Util.Constants.data_dir in
  let refuses name needed =
    let%lwt () =
      with_ref Incoming_repo.reservations [needed] (fun () ->
          match%lwt import repo (stream ()) with
          | Error (Incoming_repo.Not_enough_space as exn) ->
              check string "for people"
                "this server doesn't have enough disk space for the repository \
                 right now"
                (Incoming_repo.explain_error exn) ;
              Lwt.return_unit
          | Ok _ ->
              fail (name ^ ": was imported")
          | Error exn ->
              Lwt.reraise exn )
    in
    let%lwt after = saved repo in
    check_same name before after ;
    check_nothing_left () ;
    Lwt.return_unit
  in
  let%lwt () = refuses "no space" free in
  let wal_size () =
    Incoming_repo.file_size (Util.Constants.user_db_filepath did ^ "-wal")
  in
  (* there was enough at first *)
  let%lwt () =
    refuses "while it's saved" (fun () ->
        if wal_size () > megabyte then free () else 0 )
  in
  let%lwt () = import_exn repo (stream ()) in
  check_nothing_left () ; Lwt.return_unit

(* what's still needed for a repo gets less while it's saved, so that others can be
   imported *)
let test_reservations () =
  Lwt_main.run
  @@
  let db = Filename.concat Util.Constants.data_dir "reservations.db" in
  let write path size =
    Out_channel.with_open_bin path (fun file ->
        Out_channel.output_string file (String.make size 'a') )
  in
  let reserved () =
    List.fold_left (fun sum size -> sum + size ()) 0 !Incoming_repo.reservations
  in
  Util.mkfile_p db ~perm:0o644 ;
  write db 1000 ;
  Incoming_repo.with_new (fun incoming ->
      incoming.saved_size <- 5000 ;
      let%lwt () =
        Incoming_repo.with_space incoming ~db (fun () ->
            check int "all of it, twice" 10_000 (reserved ()) ;
            write (db ^ "-wal") 2000 ;
            check int "a part is written" 8000 (reserved ()) ;
            write (db ^ "-wal") 6000 ;
            check int "it's larger than expected" 6000 (reserved ()) ;
            write db 4000 ;
            check int "a part is in the database" 3000 (reserved ()) ;
            write db 9000 ;
            check int "all of it is" 0 (reserved ()) ;
            Incoming_repo.with_space incoming ~db:(db ^ "2") (fun () ->
                check int "two at once" 10_000 (reserved ()) ;
                Lwt.return_unit ) )
      in
      check int "none is left" 0 (reserved ()) ;
      incoming.saved_size <- Util.free_space Util.Constants.data_dir / 2 ;
      match%lwt
        Incoming_repo.with_space incoming ~db (fun () ->
            fail "there isn't enough" )
      with
      | exception Incoming_repo.Not_enough_space ->
          check int "nothing is reserved" 0 (reserved ()) ;
          List.iter Sys.remove [db; db ^ "-wal"] ;
          Lwt.return_unit
      | () ->
          Lwt.return_unit )

(* what a repo needs is known before it's saved, whatever its shape is *)
let test_saved_size repo =
  let blobs count =
    [ ( "images"
      , `Array
          (Array.init count (fun i ->
               map
                 [ ("$type", `String "blob")
                 ; ("ref", `Link (blob_cid (string_of_int i))) ] ) ) ) ]
  in
  let db = Util.Constants.user_db_filepath did in
  (* how much larger the database gets *)
  let import_new root blocks =
    let empty = node [] in
    let%lwt () = import_exn repo (car repo (fst empty) [empty]) in
    let%lwt () =
      Util.Sqlite.use_pool repo.db.db (fun conn ->
          let module C = (val conn : Caqti_lwt.CONNECTION) in
          C.exec
            Caqti_request.Infix.(
              Caqti_type.(unit ->. unit) ~oneshot:true "VACUUM" )
            () )
    in
    let%lwt () = Util.Sqlite.truncate_wal repo.db.db in
    let before = Incoming_repo.file_size db in
    let%lwt () = import_exn repo (car repo (fst root) blocks) in
    Lwt.return (Incoming_repo.file_size db - before)
  in
  let estimate root blocks =
    Incoming_repo.with_new (fun incoming ->
        let%lwt () = Incoming_repo.receive incoming (Lwt_seq.of_list blocks) in
        let%lwt () = Incoming_repo.read_tree incoming (fst root) in
        Lwt.return incoming.saved_size )
  in
  Lwt_list.iter_s
    (fun (name, count, key_length, blob_count, size) ->
      let records =
        List.init count (fun i ->
            ( path (Printf.sprintf "%0*d" key_length i)
            , record
                (String.make size 'a' ^ string_of_int i)
                ~fields:(blobs blob_count) ) )
      in
      let root =
        node (List.map (fun (key, record) -> entry key record) records)
      in
      let blocks = root :: List.map snd records in
      let%lwt estimated = estimate root blocks in
      let%lwt actual = import_new root blocks in
      let ratio = float_of_int estimated /. float_of_int actual in
      Printf.printf "%s: %d instead of %d, %.2f\n" name estimated actual ratio ;
      if ratio < 0.8 || ratio > 1.25 then
        failf "%s: %d instead of %d" name estimated actual ;
      Lwt.return_unit )
    [ ("small", 2000, 13, 0, 100)
    ; ("two for each page", 500, 13, 0, 1900)
    ; ("one for each page", 500, 13, 0, 2100)
    ; ("more than a page", 500, 13, 0, 4100)
    ; ("large", 20, 13, 0, 300_000)
    ; ("blobs", 200, 13, 50, 10)
    ; ("long paths", 200, 700, 0, 100)
    ; ("the longest paths", 200, 1000, 0, 100)
    ; ("long paths with blobs", 20, 700, 100, 100)
    ; ("the longest paths with blobs", 20, 1000, 100, 100) ]

(* looking up a block doesn't take longer if there are many copies of it, or of others
   whose cids start in the same way *)
let test_copies repo =
  let data = Dag_cbor.encode (map []) in
  let cid codec = Cid.create codec data in
  let copies =
    Seq.repeat (cid Raw, data) |> Seq.take 100_000 |> Lwt_seq.of_seq
  in
  let record = (cid Dcbor, data) in
  let root =
    node
      (List.init 2000 (fun i -> entry (path (Printf.sprintf "%04d" i)) record))
  in
  let started = Unix.gettimeofday () in
  let%lwt () =
    Lwt_seq.append copies (Lwt_seq.of_list [root; record; record])
    |> make_car repo (fst root)
    |> import_exn repo
  in
  let duration = Unix.gettimeofday () -. started in
  if duration > 10. then failf "it took %f seconds" duration ;
  let%lwt {records; _} = saved repo in
  check int "records" 2000 (List.length records) ;
  check_nothing_left () ;
  Lwt.return_unit

(* a blob's cid can also be one without a digest *)
let test_short_cid repo =
  let cid = Cid.create_empty Raw in
  let with_blobs =
    record "short"
      ~fields:
        [ ("image", map [("$type", `String "blob"); ("ref", `Link cid)])
        ; ( "old"
          , map
              [ ("cid", `String (Cid.to_string (blob_cid "old")))
              ; ("mimeType", `String "image/png") ] ) ]
  in
  let root = node [entry (path "a") with_blobs] in
  let%lwt () = import_exn repo (car repo (fst root) [root; with_blobs]) in
  let%lwt {blobs; _} = saved repo in
  check
    (list (pair string string))
    "blobs"
    (List.sort compare
       [ (path "a", Cid.to_string cid)
       ; (path "a", Cid.to_string (blob_cid "old")) ] )
    blobs ;
  Lwt.return_unit

(* nothing is half done if the database fails *)
let test_failing_database repo =
  let%lwt () = write repo [create "here" "here"] in
  let%lwt before = saved repo in
  let execute query =
    Util.Sqlite.use_pool repo.db.db (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        C.exec
          Caqti_request.Infix.(Caqti_type.(unit ->. unit) ~oneshot:true query)
          () )
  in
  let records =
    List.init 2000 (fun i ->
        (path (Printf.sprintf "%04d" i), record (string_of_int i)) )
  in
  let root =
    node (List.map (fun (path, record) -> entry path record) records)
  in
  let blocks = root :: List.map snd records in
  let%lwt () =
    execute
      {sql| CREATE TRIGGER fail_import BEFORE INSERT ON records
            WHEN new.path LIKE '%/1900'
            BEGIN SELECT RAISE(ABORT, 'broken'); END |sql}
  in
  let%lwt () =
    match%lwt import repo (car repo (fst root) blocks) with
    | Ok _ ->
        fail "was imported"
    | Error exn ->
        check string "for people" "the database can't be used: broken"
          (Incoming_repo.explain_error exn) ;
        Lwt.return_unit
  in
  let%lwt after = saved repo in
  check_same "unchanged" before after ;
  check_nothing_left () ;
  let%lwt () = execute "DROP TRIGGER fail_import" in
  let%lwt () = import_exn repo (car repo (fst root) blocks) in
  let%lwt {records; _} = saved repo in
  check int "records" 2000 (List.length records) ;
  Lwt.return_unit

(* a large repo is never in the memory as a whole, and everything else goes on *)
let test_large repo =
  let count = 48 in
  let make i = record (String.make megabyte (Char.chr (65 + i))) in
  let root =
    node
      (List.init count (fun i ->
           entry (path (Printf.sprintf "%02d" i)) (make i) ) )
  in
  let stream =
    Lwt_seq.unfold (fun i -> if i = count then None else Some (i, i + 1)) 0
    |> Lwt_seq.map make |> Lwt_seq.cons root
    |> make_car repo (fst root)
  in
  let is_done = ref false and longest = ref 0. in
  let rec measure last =
    let%lwt () = Lwt_unix.sleep 0.001 in
    let now = Unix.gettimeofday () in
    longest := Float.max !longest (now -. last) ;
    if !is_done then Lwt.return_unit else measure now
  in
  Gc.compact () ;
  let words = (Gc.quick_stat ()).top_heap_words in
  let measured = measure (Unix.gettimeofday ()) in
  let%lwt () = import_exn repo stream in
  is_done := true ;
  let%lwt () = measured in
  let grown =
    ((Gc.quick_stat ()).top_heap_words - words) * (Sys.word_size / 8) / megabyte
  in
  if grown > 40 then failf "%d MB of memory for %d MB of records" grown count ;
  if !longest > 0.5 then failf "nothing else ran for %f seconds" !longest ;
  let%lwt records = User_store.count_records repo.db in
  check int "records" count records ;
  check_nothing_left () ;
  Lwt.return_unit

(* what the import is kept in *)
let test_temporary_database () =
  Lwt_main.run
  @@
  let run conn query =
    let module C = (val conn : Caqti_lwt.CONNECTION) in
    let$! () =
      C.exec
        Caqti_request.Infix.(Caqti_type.(unit ->. unit) ~oneshot:true query)
        ()
    in
    Lwt.return_unit
  in
  Util.mkfile_p (Filename.concat Util.Constants.data_dir "x") ~perm:0o644 ;
  let%lwt result =
    Util.Sqlite.with_temporary (fun conn ->
        check (list string) "has no name" [] (temporary_files ()) ;
        let%lwt () = run conn "CREATE TABLE test (data BLOB)" in
        let%lwt () =
          run conn "INSERT INTO test VALUES (randomblob(30000000))"
        in
        check (list string) "nor when it's large" [] (temporary_files ()) ;
        Lwt.return "result" )
  in
  check string "result" "result" result ;
  let%lwt () =
    match%lwt Util.Sqlite.with_temporary (fun _ -> failwith "mine") with
    | exception Failure reason ->
        check string "raises the same" "mine" reason ;
        Lwt.return_unit
    | _ ->
        fail "didn't fail"
  in
  let%lwt () =
    match%lwt
      Util.Sqlite.with_temporary (fun conn -> run conn "SELECT * FROM missing")
    with
    | exception Caqti_error.Exn _ ->
        Lwt.return_unit
    | _ ->
        fail "didn't fail"
  in
  check (list string) "nothing left" [] (temporary_files ()) ;
  Lwt.return_unit

(* pages of records with blobs are limited in bytes, but nothing is left out *)
let test_records_with_blobs repo =
  let sizes = [10; 700; 700; 1500; 10; 3000; 10; 10; 1000; 100; 10] in
  let%lwt () =
    List.mapi
      (fun i size ->
        create
          ~fields:[("image", blob (string_of_int i))]
          (Printf.sprintf "%02d" i)
          (String.make (size * kilobyte) 'a') )
      sizes
    |> Lwt_list.iteri_s (fun i record ->
        write repo [record; create (Printf.sprintf "%02d-none" i) "none"] )
  in
  let pages = ref [] in
  let%lwt () =
    Util.Sqlite.use_pool repo.db.db (fun conn ->
        let%lwt () =
          User_store.iter_records_with_blobs conn ~f:(fun records ->
              pages := List.map fst records :: !pages ;
              Lwt.return_unit )
        in
        Lwt.return_ok () )
  in
  check
    (list (list string))
    "pages"
    [ ["00"; "01"]
    ; ["02"]
    ; ["03"]
    ; ["04"]
    ; ["05"]
    ; ["06"; "07"]
    ; ["08"]
    ; ["09"; "10"] ]
    (List.rev_map (List.map Filename.basename) !pages) ;
  Lwt.return_unit

let test_links_to_blobs () =
  let cids = List.init 40 (fun i -> blob_cid (string_of_int i)) in
  let wanted = List.filteri (fun i _ -> i mod 2 = 0) cids in
  let find = User_store.find_links_to wanted in
  let random = Random.State.make [|1|] in
  let texts = Hashtbl.create 16 in
  for _ = 1 to 2000 do
    let pieces =
      List.init (Random.State.int random 6) (fun _ ->
          let cid = List.nth cids (Random.State.int random 40) in
          let link = Bytes.to_string (Cid.to_bytes cid) in
          let text = Cid.to_string cid in
          match Random.State.int random 8 with
          | 0 | 1 ->
              link
          | 2 ->
              text
          | 3 ->
              String.sub text 0 58
              ^ String.make 1 (Char.chr (97 + Random.State.int random 26))
          | 4 ->
              String.sub text 0 (Random.State.int random 59)
          | 5 ->
              String.sub link 0 (Random.State.int random 37)
          | 6 ->
              "bafkrei"
          | _ ->
              "\x00\x01\x55\x12\x20" )
    in
    let data = Bytes.of_string (String.concat "" pieces) in
    let to_strings cids =
      List.map Cid.to_string cids |> List.sort String.compare
    in
    let expected =
      User_store.find_raw_cids data
      |> Cid.Set.elements
      |> List.filter (fun cid -> List.exists (Cid.equal cid) wanted)
    in
    List.iter (fun cid -> Hashtbl.replace texts cid ()) (to_strings expected) ;
    check (list string) "found" (to_strings expected) (to_strings (find data))
  done ;
  check int "all of them at least once" 20 (Hashtbl.length texts)

let () =
  run "repo imports"
    [ ( "import"
      , [ ("blocks in any order", `Quick, with_account test_any_order)
        ; ("unusual trees", `Quick, with_account test_unusual_trees)
        ; ("refused", `Quick, with_account test_refused)
        ; ("many copies", `Quick, with_account test_copies)
        ; ("a blob's cid without a digest", `Quick, with_account test_short_cid)
        ; ("disk space", `Quick, with_account test_disk_space)
        ; ("reservations", `Quick, test_reservations)
        ; ("saved size", `Quick, with_account test_saved_size)
        ; ("a database that fails", `Quick, with_account test_failing_database)
        ; ("large", `Quick, with_account test_large)
        ; ("temporary database", `Quick, test_temporary_database) ] )
    ; ( "blobs"
      , [ ("pages of records", `Quick, with_account test_records_with_blobs)
        ; ("links", `Quick, test_links_to_blobs) ] ) ]
