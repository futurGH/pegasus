open Alcotest
open Pegasus

let did = "did:plc:publicblobstest"

let temp_db store =
  let path = Filename.temp_file "pegasus-public-blobs-test" ".db" in
  let%lwt db =
    Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
  in
  let%lwt () = Migrations.run_migrations store db in
  let cleanup () =
    let%lwt () = Util.Sqlite.close db in
    List.iter
      (fun suffix -> try Sys.remove (path ^ suffix) with Sys_error _ -> ())
      [""; "-wal"; "-shm"] ;
    Lwt.return_unit
  in
  Lwt.return (db, cleanup)

let backfill store =
  let%lwt backfilled = User_store.backfill_blob_refs store.User_store.db in
  check bool "backfilled" true backfilled ;
  Lwt.return_unit

(* handlers look their databases up themselves, so put ours where they look.
   connecting normally runs the backfill, unless it fails *)
let with_repo ?(backfilled = true) f () =
  Lwt_main.run
    (let%lwt db, remove_db = temp_db Data_store in
     let%lwt user_db, remove_user_db = temp_db User_store in
     let store = User_store.{did; db= user_db} in
     Lwt.finalize
       (fun () ->
         Data_store.pool := Some db ;
         Hashtbl.replace User_store.pool_cache did store ;
         let%lwt () =
           Data_store.create_actor db ~did ~handle:"blobs-test.invalid"
             ~email:"test@example.invalid" ~password:"test-only"
             ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
             ~kem_key:
               Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
         in
         let%lwt repo = Repository.load did in
         let%lwt _ = Repository.put_initial_commit repo in
         let%lwt () = if backfilled then backfill store else Lwt.return_unit in
         f db store )
       (fun () ->
         let%lwt cids = User_store.list_blobs store ~limit:1000 ~cursor:"" in
         let%lwt () = Lwt_list.iter_s (User_store.delete_blob store) cids in
         Data_store.pool := None ;
         Hashtbl.remove User_store.pool_cache did ;
         let%lwt () = remove_db () in
         remove_user_db () ) )

let call db path handler =
  let req = Dream.request ~target:("/xrpc/" ^ path) "" in
  let%lwt response = handler ({req; db} : Xrpc.init) in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), body)

let get_blob db cid =
  call db
    (Printf.sprintf "com.atproto.sync.getBlob?did=%s&cid=%s" did
       (Cid.to_string cid) )
    Api.Sync.GetBlob.handler

let list_blobs ?(params = "") db =
  let%lwt status, body =
    call db
      (Printf.sprintf "com.atproto.sync.listBlobs?did=%s%s" did params)
      Api.Sync.ListBlobs.handler
  in
  check int "listBlobs succeeds" 200 status ;
  Lwt.return
    Yojson.Safe.Util.(
      Yojson.Safe.from_string body
      |> member "cids" |> to_list |> List.map to_string )

let upload store data =
  User_store.put_blob store
    (Cid.create Raw (Bytes.of_string data))
    "text/plain" (Bytes.of_string data)

let collection = "app.test.file"

let record blobs =
  let blob cid =
    `Assoc
      [ ("$type", `String "blob")
      ; ("ref", Cid.to_yojson cid)
      ; ("mimeType", `String "text/plain")
      ; ("size", `Int 1) ]
  in
  Repository.Lex.repo_record_of_yojson
    (`Assoc
       [("$type", `String collection); ("files", `List (List.map blob blobs))]
    )
  |> Result.get_ok

let write (op : Repository.repo_write) =
  let%lwt repo = Repository.load did in
  let%lwt _ = Repository.apply_writes repo [op] None in
  Lwt.return_unit

let create rkey blobs =
  write
    (Repository.Create
       { type'= "com.atproto.repo.applyWrites#create"
       ; collection
       ; rkey= Some rkey
       ; value= record blobs } )

let update rkey blobs =
  write
    (Repository.Update
       { type'= "com.atproto.repo.applyWrites#update"
       ; collection
       ; rkey
       ; value= record blobs
       ; swap_record= None } )

let delete rkey =
  write
    (Repository.Delete
       { type'= "com.atproto.repo.applyWrites#delete"
       ; collection
       ; rkey
       ; swap_record= None } )

let check_served db cid data =
  let%lwt status, body = get_blob db cid in
  check (pair int string) "blob is served" (200, data) (status, body) ;
  Lwt.return_unit

let check_not_found db cid =
  let%lwt status, body = get_blob db cid in
  check int "blob is refused" 400 status ;
  check string "with the lexicon's error" "BlobNotFound"
    Yojson.Safe.Util.(
      Yojson.Safe.from_string body |> member "error" |> to_string ) ;
  Lwt.return_unit

let test_unused_blob_is_private =
  with_repo (fun db store ->
      let%lwt cid = upload store "unused" in
      let%lwt () = check_not_found db cid in
      let%lwt cids = list_blobs db in
      check (list string) "not listed" [] cids ;
      let%lwt all = User_store.list_blobs store ~limit:10 ~cursor:"" in
      check int "but still stored" 1 (List.length all) ;
      Lwt.return_unit )

let test_used_blob_is_served =
  with_repo (fun db store ->
      let%lwt cid = upload store "used" in
      let%lwt () = create "one" [cid] in
      let%lwt () = check_served db cid "used" in
      let%lwt cids = list_blobs db in
      check (list string) "listed" [Cid.to_string cid] cids ;
      Lwt.return_unit )

let test_unknown_blob =
  with_repo (fun db _ ->
      check_not_found db (Cid.create Raw (Bytes.of_string "never uploaded")) )

let test_malformed_cid =
  with_repo (fun db _ ->
      Lwt_list.iter_s
        (fun cid ->
          let%lwt status, _ =
            call db
              (Printf.sprintf "com.atproto.sync.getBlob?did=%s&cid=%s" did cid)
              Api.Sync.GetBlob.handler
          in
          check int ("bad cid: " ^ cid) 400 status ;
          Lwt.return_unit )
        [""; "nope"; String.make 59 'b'; String.make 59 '!'; "b%27%20OR%201=1"] )

let test_response_headers =
  with_repo (fun db store ->
      let data = Bytes.of_string "<p>hello</p>" in
      let%lwt cid =
        User_store.put_blob store (Cid.create Raw data) "text/html" data
      in
      let%lwt () = create "one" [cid] in
      let req =
        Dream.request
          ~target:
            (Printf.sprintf "/xrpc/com.atproto.sync.getBlob?did=%s&cid=%s" did
               (Cid.to_string cid) )
          ""
      in
      let%lwt response = Api.Sync.GetBlob.handler {req; db} in
      List.iter
        (fun (name, value) ->
          check (option string) name (Some value) (Dream.header response name) )
        [ ("Content-Type", "text/html")
        ; ("X-Content-Type-Options", "nosniff")
        ; ("Content-Security-Policy", "default-src 'none'; sandbox")
        ; ( "Content-Disposition"
          , Printf.sprintf {|attachment; filename="%s"|} (Cid.to_string cid) )
        ] ;
      Lwt.return_unit )

let test_empty_type =
  with_repo (fun db store ->
      let data = Bytes.of_string "no type" in
      let%lwt cid = User_store.put_blob store (Cid.create Raw data) "" data in
      let%lwt () = create "one" [cid] in
      let req =
        Dream.request
          ~target:
            (Printf.sprintf "/xrpc/com.atproto.sync.getBlob?did=%s&cid=%s" did
               (Cid.to_string cid) )
          ""
      in
      let%lwt response = Api.Sync.GetBlob.handler {req; db} in
      check (option string) "has a type" (Some "application/octet-stream")
        (Dream.header response "Content-Type") ;
      Lwt.return_unit )

let test_admin_viewer =
  with_repo (fun db store ->
      let%lwt cid = upload store "unused" in
      let view req =
        let%lwt () = Session.set_admin_authenticated req true in
        Api.Admin_.Blobs.view_handler {req; db}
      in
      let request cid =
        Dream.memory_sessions view
          (Dream.request
             ~target:
               (Printf.sprintf "/admin/blobs/view?did=%s&cid=%s" did
                  (Cid.to_string cid) )
             "" )
      in
      let%lwt response = request cid in
      check int "shown to admins" 200
        (Dream.status_to_int (Dream.status response)) ;
      let policy =
        Dream.header response "Content-Security-Policy"
        |> Option.value ~default:"" |> String.split_on_char ';'
        |> List.map String.trim
      in
      (* videos need the page's origin to load, and scripts must never run *)
      check bool "sandboxed" true (List.mem "sandbox allow-same-origin" policy) ;
      check bool "nothing else is allowed" true
        (List.mem "default-src 'none'" policy) ;
      check bool "no scripts" false
        (List.exists (String.starts_with ~prefix:"script-src") policy) ;
      let caching response = Dream.header response "Cache-Control" in
      check (option string) "not kept, since it isn't public" (Some "no-store")
        (caching response) ;
      let%lwt () = create "one" [cid] in
      let%lwt response = request cid in
      check (option string) "not cached by proxies"
        (Some "private, max-age=31536000") (caching response) ;
      Lwt.return_unit )

(* the did is used in a file name *)
let test_malformed_did =
  with_repo (fun db store ->
      let%lwt cid = upload store "used" in
      let%lwt () =
        Lwt_list.iter_s
          (fun did ->
            let refused connect =
              match%lwt connect did with
              | _ ->
                  Lwt.return_false
              | exception Errors.InvalidRequestError _ ->
                  Lwt.return_true
              | exception _ ->
                  Lwt.return_false
            in
            let%lwt connect = refused (User_store.connect ?create:None) in
            check bool ("connect " ^ did) true connect ;
            let%lwt readonly =
              refused (User_store.connect_readonly ?create:None)
            in
            check bool ("connect_readonly " ^ did) true readonly ;
            let%lwt status, _ =
              call db
                (Printf.sprintf "com.atproto.sync.getBlob?did=%s&cid=%s"
                   (Dream.to_percent_encoded did)
                   (Cid.to_string cid) )
                Api.Sync.GetBlob.handler
            in
            check int ("getBlob " ^ did) 400 status ;
            Lwt.return_unit )
          [ ""
          ; "../pegasus"
          ; "did:plc:../../pegasus"
          ; "did:plc:abc/def"
          ; "did:plc:abc?mode=memory"
          ; "did:plc:abc\000" ]
      in
      Lwt.return_unit )

let test_update_and_delete =
  with_repo (fun db store ->
      let%lwt kept = upload store "kept" in
      let%lwt dropped = upload store "dropped" in
      let%lwt added = upload store "added" in
      let%lwt () = create "one" [kept; dropped] in
      let%lwt () = update "one" [kept; added] in
      let%lwt () = check_served db kept "kept" in
      let%lwt () = check_served db added "added" in
      let%lwt () = check_not_found db dropped in
      let%lwt () = delete "one" in
      let%lwt () = check_not_found db kept in
      let%lwt cids = list_blobs db in
      check (list string) "nothing left to list" [] cids ;
      Lwt.return_unit )

let test_shared_blob_outlives_one_record =
  with_repo (fun db store ->
      let%lwt cid = upload store "shared" in
      let%lwt () = create "one" [cid] in
      let%lwt () = create "two" [cid] in
      let%lwt () = delete "one" in
      let%lwt () = check_served db cid "shared" in
      let%lwt cids = list_blobs db in
      check (list string) "listed once" [Cid.to_string cid] cids ;
      Lwt.return_unit )

let test_pages_skip_unused_blobs =
  with_repo (fun db store ->
      let%lwt cids =
        Lwt_list.map_s
          (fun i -> upload store (string_of_int i))
          (List.init 9 Fun.id)
      in
      let used = List.filteri (fun i _ -> i mod 2 = 0) cids in
      let%lwt () = create "one" used in
      let rec pages cursor acc =
        let params =
          "&limit=2"
          ^ Option.fold ~none:"" ~some:(fun c -> "&cursor=" ^ c) cursor
        in
        match%lwt list_blobs ~params db with
        | [] ->
            Lwt.return acc
        | page ->
            pages (Mist.Util.last page) (acc @ page)
      in
      let%lwt listed = pages None [] in
      check (list string) "every used blob, once"
        (List.map Cid.to_string used |> List.sort String.compare)
        listed ;
      let%lwt since = list_blobs ~params:"&since=2222222222222" db in
      check (list string) "same with since" listed since ;
      Lwt.return_unit )

let import store =
  let%lwt repo = Repository.load did in
  let%lwt car = Lwt_seq.to_list (Repository.export_car repo) in
  let signing_keys _ =
    Lwt.return
      { Repository.current= Kleidos.derive_pubkey repo.key
      ; earlier= (fun () -> Lwt.return []) }
  in
  match%lwt Repository.import_car ~signing_keys repo (Lwt_seq.of_list car) with
  | Ok _ ->
      User_store.wait_for_tidying store
  | Error exn ->
      Lwt.reraise exn

(* the server's clock is fast at first, and is set back while it runs. commits have to
   go on from the last one then, and what's in them has to come after it as well *)
let test_since_after_clock_change ahead =
  with_repo (fun db store ->
      let clock = !Mist.Tid.clock in
      let set_ahead seconds = Mist.Tid.clock := fun () -> clock () +. seconds in
      let write name =
        let%lwt blob = upload store name in
        let%lwt () = create name [blob] in
        let%lwt commit = User_store.get_commit store in
        let _, {User_store.Types.rev; _} = Option.get commit in
        let%lwt record =
          User_store.get_record store (collection ^ "/" ^ name)
        in
        let {User_store.Types.since; _} = Option.get record in
        check bool "not later than its commit" true (since <= rev) ;
        Lwt.return (Cid.to_string blob, rev)
      in
      let check_since name (_, rev) expected =
        let%lwt listed = list_blobs ~params:("&since=" ^ rev) db in
        check (list string) name
          (List.map fst expected |> List.sort String.compare)
          listed ;
        Lwt.return_unit
      in
      Lwt.finalize
        (fun () ->
          let%lwt earlier = write "earlier" in
          set_ahead ahead ;
          let%lwt before = write "before" in
          set_ahead 0. ;
          let%lwt after = write "after" in
          let%lwt last = write "last" in
          let check_all () =
            let%lwt () =
              check_since "since the first" earlier [before; after; last]
            in
            let%lwt () =
              check_since "since the clock was set back" before [after; last]
            in
            let%lwt () = check_since "since the one after" after [last] in
            check_since "since the last" last []
          in
          let%lwt () = check_all () in
          (* all of an imported repo is new, unless someone has its commit already *)
          let%lwt () = import store in
          let%lwt () =
            check_since "imported" before [earlier; before; after; last]
          in
          let%lwt () =
            check_since "imported, same commit" last
              (if ahead > 0. then [] else [earlier; before; after; last])
          in
          let%lwt next = write "next" in
          let%lwt () =
            check_since "written after the import" last
              ( if ahead > 0. then [next]
                else [earlier; before; after; last; next] )
          in
          check_since "up to date" next [] )
        (fun () ->
          Mist.Tid.clock := clock ;
          Lwt.return_unit ) )

let put_data store path data =
  (* the importer's own insert, which doesn't store data as a blob *)
  Util.Sqlite.use_pool store.User_store.db
    (User_store.Bulk.put_records
       [(path, Cid.create Dcbor data, data, Mist.Tid.now ())] )

let put_raw store path value =
  put_data store path (Dag_cbor.encode_yojson value)

let typed cid = Repository.Lex.repo_record_to_yojson (record [cid])

let execute store sql =
  Util.Sqlite.use_pool store.User_store.db (fun conn ->
      Migrations.execute_raw conn sql )

(* how a repo imported by an old version looks: records, but no refs *)
let test_backfill =
  with_repo ~backfilled:false (fun db store ->
      let put_raw = put_raw store in
      (* more records than fit on one page *)
      let%lwt cids =
        Lwt_list.map_s
          (fun i ->
            let%lwt cid = upload store (Printf.sprintf "old %d" i) in
            let%lwt () =
              put_raw (Printf.sprintf "app.test.old/%03d" i) (typed cid)
            in
            Lwt.return cid )
          (List.init 450 Fun.id)
      in
      let%lwt untyped = upload store "untyped" in
      let%lwt () =
        put_raw "app.test.untyped/a"
          (`Assoc
             [ ( "image"
               , `Assoc
                   [ ("cid", `String (Cid.to_string untyped))
                   ; ("mimeType", `String "text/plain") ] ) ] )
      in
      let%lwt () =
        put_raw "app.test.malformed/a"
          (`Assoc
             [ ( "image"
               , `Assoc [("cid", `Int 1); ("mimeType", `String "text/plain")] )
             ] )
      in
      let%lwt unused = upload store "unused" in
      let%lwt () = backfill store in
      let%lwt () =
        Lwt_list.iteri_s
          (fun i cid -> check_served db cid (Printf.sprintf "old %d" i))
          cids
      in
      let%lwt () = check_served db untyped "untyped" in
      let%lwt () = check_not_found db unused in
      (* it only ever runs once *)
      let%lwt () = put_raw "app.test.later/a" (typed unused) in
      let%lwt () = backfill store in
      let%lwt () = check_not_found db unused in
      Lwt.return_unit )

(* older versions didn't look for blobs inside arrays, so some records have refs
   for only a part of their blobs *)
let test_backfill_partial_refs =
  with_repo ~backfilled:false (fun db store ->
      let%lwt video = upload store "video" in
      let%lwt captions = upload store "captions" in
      let blob cid =
        `Assoc
          [ ("$type", `String "blob")
          ; ("ref", Cid.to_yojson cid)
          ; ("mimeType", `String "text/plain")
          ; ("size", `Int 1) ]
      in
      let path = "app.bsky.feed.post/a" in
      let%lwt () =
        put_raw store path
          (`Assoc
             [ ( "embed"
               , `Assoc
                   [ ("$type", `String "app.bsky.embed.video")
                   ; ("video", blob video)
                   ; ( "captions"
                     , `List
                         [ `Assoc
                             [("lang", `String "en"); ("file", blob captions)]
                         ] ) ] ) ] )
      in
      let%lwt _ = User_store.put_blob_refs store path [video] in
      let%lwt () = backfill store in
      let%lwt () = check_served db video "video" in
      check_served db captions "captions" )

(* one odd record can't stop the others from being backfilled, or hide the blobs
   that are fine *)
let test_backfill_odd_records =
  with_repo ~backfilled:false (fun db store ->
      let%lwt before = upload store "before" in
      let%lwt beside = upload store "beside" in
      let%lwt inside = upload store "inside" in
      let%lwt stored_as_blob = upload store "stored as blob" in
      let%lwt after = upload store "after" in
      let%lwt () = put_raw store "app.test.odd/a" (typed before) in
      let malformed fields =
        `Assoc
          ( [("cid", Cid.to_yojson before); ("mimeType", `String "image/png")]
          @ fields )
      in
      let%lwt () =
        put_raw store "app.test.odd/b"
          (`Assoc
             [ ("good", typed beside)
             ; ("other", malformed [])
             ; ("another", malformed [("inner", typed inside)])
             ; ("type", `Assoc [("$type", `String "blob"); ("mimeType", `Null)])
             ] )
      in
      let%lwt () = put_raw store "app.test.odd/c" (typed stored_as_blob) in
      let%lwt () =
        execute store
          "UPDATE records SET data = CAST(data AS BLOB) WHERE path = \
           'app.test.odd/c'"
      in
      let%lwt () =
        execute store
          "INSERT INTO records (path, cid, since, data) VALUES \
           ('app.test.odd/d', 'x', 'x', 'mimeType, but not cbor'), \
           ('app.test.odd/e', 'x', 'x', '')"
      in
      let%lwt () = put_raw store "app.test.odd/f" (typed after) in
      let%lwt () = backfill store in
      let%lwt () = check_served db before "before" in
      let%lwt () = check_served db beside "beside" in
      let%lwt () = check_served db inside "inside" in
      let%lwt () = check_served db stored_as_blob "stored as blob" in
      check_served db after "after" )

(* these were all served before refs mattered, so they have to stay that way *)
let test_backfill_unreadable_records =
  with_repo ~backfilled:false (fun db store ->
      let map fields : Dag_cbor.value =
        `Map (Dag_cbor.String_map.of_list fields)
      in
      let blob ?(without = []) ?(fields = []) cid =
        [ ("$type", `String "blob")
        ; ("ref", `Link cid)
        ; ("mimeType", `String "text/plain")
        ; ("size", `Integer 1L) ]
        |> List.filter (fun (key, _) ->
            not (List.mem key without || List.mem_assoc key fields) )
        |> List.append fields |> map
      in
      let string cid = `String (Cid.to_string cid) in
      let record value = Dag_cbor.encode (map [("file", value)]) in
      let beside other cid =
        Bytes.concat Bytes.empty
          [ Bytes.of_string "\xa2\x64file"
          ; Dag_cbor.encode (blob cid)
          ; Bytes.of_string "\x65other"
          ; Bytes.of_string other ]
      in
      let digest = String.make 32 'a' in
      let shapes =
        [ ( "size is a float"
          , fun cid -> record (blob ~fields:[("size", `Float 1.)] cid) )
        ; ( "size is null"
          , fun cid -> record (blob ~fields:[("size", `Null)] cid) )
        ; ("no size", fun cid -> record (blob ~without:["size"] cid))
        ; ("no type", fun cid -> record (blob ~without:["mimeType"] cid))
        ; ( "ref is a string"
          , fun cid -> record (blob ~fields:[("ref", string cid)] cid) )
        ; ( "ref is a map"
          , fun cid ->
              record (blob ~fields:[("ref", map [("$link", string cid)])] cid)
          )
        ; ( "untyped, with a link"
          , fun cid ->
              record (map [("cid", `Link cid); ("mimeType", `String "a/b")]) )
        ; ("only a link", fun cid -> record (`Link cid))
        ; ("only a string", fun cid -> record (string cid))
        ; ("beside a half float", beside "\xf9\x3e\x00")
        ; ("beside a single float", beside "\xfa\x3f\xc0\x00\x00")
        ; ("beside undefined", beside "\xf7")
        ; ("beside an indefinite array", beside "\x9f\x01\xff")
        ; ( "beside a large integer"
          , beside "\x1b\x00\x20\x00\x00\x00\x00\x00\x01" )
        ; ( "beside a version 0 link"
          , beside ("\xd8\x2a\x58\x23\x00\x12\x20" ^ digest) )
        ; ( "beside a dag-pb link"
          , beside ("\xd8\x2a\x58\x25\x00\x01\x70\x12\x20" ^ digest) )
        ; ( "beside a blake3 link"
          , beside ("\xd8\x2a\x58\x25\x00\x01\x55\x1e\x20" ^ digest) )
        ; ("before the end is cut off", beside "\x82")
        ; ( "after text that looks like a cid"
          , fun cid ->
              record
                (`Array
                   [| `String ("bafkrei" ^ String.make 60 '1')
                    ; `String ("bafkrei" ^ Cid.to_string cid)
                    ; `String "bafkrei" |] ) )
        ; ( "among bytes that look like a link"
          , fun cid ->
              let almost = Bytes.of_string "\x00\x01\x55\x12\x20" in
              Bytes.concat almost [almost; record (`Link cid); Bytes.empty] )
        ; ( "a repeated key"
          , fun cid ->
              Bytes.concat Bytes.empty
                [ Bytes.of_string "\xa2\x64file\x01\x64file"
                ; Dag_cbor.encode (blob cid) ] ) ]
      in
      let%lwt () =
        Lwt_list.iteri_s
          (fun i (name, shape) ->
            let%lwt cid = upload store name in
            put_data store (Printf.sprintf "app.test.odd/%02d" i) (shape cid) )
          shapes
      in
      let%lwt unused = upload store "unused" in
      let%lwt () = backfill store in
      let%lwt () =
        Lwt_list.iter_s
          (fun (name, _) ->
            check_served db (Cid.create Raw (Bytes.of_string name)) name )
          shapes
      in
      check_not_found db unused )

(* a migration waits for the blobs that are missing, so ones that never were blobs
   can't be listed, but ones that might be have to *)
let test_backfill_missing_blobs =
  with_repo ~backfilled:false (fun _ store ->
      let cid name = Cid.create Raw (Bytes.of_string name) in
      let%lwt () =
        put_raw store "app.test.mention/a"
          (`Assoc
             [ ( "text"
               , `String
                   ( "https://cdn.example/img/did:plc:someoneelse/"
                   ^ Cid.to_string (cid "mentioned")
                   ^ "@jpeg" ) )
             ; ("used", typed (cid "used")) ] )
      in
      let%lwt () =
        put_data store "app.test.unreadable/a"
          (Bytes.cat
             (Dag_cbor.encode_yojson (typed (cid "unreadable")))
             (Bytes.of_string "\xf7") )
      in
      let%lwt () = backfill store in
      let%lwt missing = User_store.list_missing_blobs store in
      check
        (list (pair string string))
        "missing"
        (List.sort compare
           [ ("app.test.mention/a", Cid.to_string (cid "used"))
           ; ("app.test.unreadable/a", Cid.to_string (cid "unreadable")) ] )
        ( List.map (fun (path, cid) -> (path, Cid.to_string cid)) missing
        |> List.sort compare ) ;
      Lwt.return_unit )

(* a blob that's only linked to stays for as long as the link does *)
let test_editing_linked_blobs =
  with_repo ~backfilled:false (fun db store ->
      let path = collection ^ "/old" in
      let%lwt text = upload store "in text" in
      let%lwt link = upload store "as a link" in
      let%lwt typed_blob = upload store "blob" in
      let value ?(title = "a") blobs =
        `Assoc
          [ ("$type", `String collection)
          ; ("title", `String title)
          ; ( "text"
            , `String
                (String.concat " "
                   (List.map
                      (fun cid -> "![](/getBlob?cid=" ^ Cid.to_string cid ^ ")")
                      blobs ) ) )
          ; ("links", `List (List.map Cid.to_yojson blobs)) ]
      in
      let edit value =
        write
          (Repository.Update
             { type'= "com.atproto.repo.applyWrites#update"
             ; collection
             ; rkey= "old"
             ; value=
                 Repository.Lex.repo_record_of_yojson value |> Result.get_ok
             ; swap_record= None } )
      in
      let%lwt () =
        put_raw store path
          (`Assoc
             [ ("text", `String ("see " ^ Cid.to_string text))
             ; ("link", Cid.to_yojson link)
             ; ("blob", typed typed_blob) ] )
      in
      let%lwt () = backfill store in
      let%lwt () = edit (value [text; link; typed_blob]) in
      let%lwt () = check_served db text "in text" in
      let%lwt () = check_served db link "as a link" in
      let%lwt () = check_served db typed_blob "blob" in
      let%lwt () = edit (value ~title:"b" [text; link]) in
      let%lwt () = check_served db text "in text" in
      let%lwt () = check_served db link "as a link" in
      let%lwt () = check_not_found db typed_blob in
      let%lwt () = edit (value [link]) in
      let%lwt () = check_not_found db text in
      let%lwt () = check_served db link "as a link" in
      let%lwt () = delete "old" in
      check_not_found db link )

(* repos where a server would look for them, for tests that connect to them *)
let with_files dids f () =
  let remove did =
    Hashtbl.remove User_store.pool_cache did ;
    List.iter
      (fun suffix ->
        try Sys.remove (Util.Constants.user_db_filepath did ^ suffix)
        with Sys_error _ -> () )
      [""; "-wal"; "-shm"]
  in
  List.iter remove dids ;
  List.iter
    (fun did -> Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644)
    dids ;
  Lwt_main.run
    (Lwt.finalize f (fun () -> List.iter remove dids ; Lwt.return_unit))

let with_file f =
  let did = "did:plc:publicblobsfiletest" in
  with_files [did] (fun () -> f did)

let wait_until condition =
  let rec go tries =
    if%lwt condition () then Lwt.return_true
    else if tries = 0 then Lwt.return_false
    else
      let%lwt () = Lwt_unix.sleep 0.01 in
      go (tries - 1)
  in
  go 500

let is_backfilled (store : User_store.t) =
  Util.Sqlite.use_pool store.db Migrations.Queries.get_applied_migrations
  |> Lwt.map
       (List.exists (fun (m : Migrations.migration) ->
            m.id = Migrations.first_code_migration ) )

let forget_backfill store =
  execute store
    (Printf.sprintf "DELETE FROM schema_migrations WHERE id = %d"
       Migrations.first_code_migration )

(* the first thing to open a repo after an update can be something that only reads
   it, like getRepo *)
let test_read_only_after_update =
  with_file (fun did ->
      let%lwt store = User_store.connect ~create:true did in
      let%lwt () = execute store "DROP TABLE pending_events" in
      let%lwt () =
        execute store
          "DELETE FROM schema_migrations WHERE name = 'pending_events'"
      in
      let%lwt () = Util.Sqlite.close store.db in
      Hashtbl.remove User_store.pool_cache did ;
      let%lwt store = User_store.connect_readonly did in
      let%lwt events = User_store.list_pending_events store in
      check int "is up to date" 0 (List.length events) ;
      let%lwt () =
        match%lwt User_store.delete_pending_event store "a" with
        | () ->
            fail "can write"
        | exception Caqti_error.Exn _ ->
            Lwt.return_unit
      in
      Util.Sqlite.close store.db )

(* each download has its own connection, which it shouldn't leave open *)
let test_getrepo_closes_its_connection =
  with_repo (fun db store ->
      let file = Util.Constants.user_db_filepath did in
      let remove () =
        List.iter
          (fun suffix -> try Sys.remove (file ^ suffix) with Sys_error _ -> ())
          [""; "-wal"; "-shm"]
      in
      let open_files () = Array.length (Sys.readdir "/dev/fd") in
      let get_repo () =
        call db ("com.atproto.sync.getRepo?did=" ^ did) Api.Sync.GetRepo.handler
      in
      let%lwt blob = upload store "blob" in
      let%lwt () = create "one" [blob] in
      Util.mkfile_p file ~perm:0o644 ;
      remove () ;
      Lwt.finalize
        (fun () ->
          let%lwt () = execute store (Printf.sprintf "VACUUM INTO '%s'" file) in
          (* opening it normally puts it in wal mode. apple's sqlite can only open
             it read-only once something was read, too *)
          let%lwt copy =
            Util.Sqlite.connect (Util.Constants.user_db_location did)
          in
          let%lwt () =
            execute {store with db= copy} "SELECT count(*) FROM records"
          in
          let%lwt () = Util.Sqlite.close copy in
          let%lwt status, first = get_repo () in
          check int "status" 200 status ;
          let before = open_files () in
          let%lwt () =
            Lwt_list.iter_s
              (fun _ ->
                let%lwt _, body = get_repo () in
                check bool "same repo" true (body = first) ;
                Lwt.return_unit )
              (List.init 10 Fun.id)
          in
          check int "open files" before (open_files ()) ;
          let%lwt () = Data_store.deactivate_actor did db in
          let%lwt status, _ = get_repo () in
          check int "deactivated" 400 status ;
          check int "open files afterwards" before (open_files ()) ;
          Lwt.return_unit )
        (fun () -> remove () ; Lwt.return_unit) )

(* another process, like a backup, can be writing when the server starts *)
let test_backfill_waits_for_lock =
  with_file (fun did ->
      let%lwt store = User_store.connect ~create:true did in
      let%lwt () = forget_backfill store in
      let cid = Cid.create Raw (Bytes.of_string "old") in
      let%lwt () = put_raw store "app.test.old/a" (typed cid) in
      let locked, set_locked = Lwt.wait () in
      (* a pool only ever has one connection to an sqlite database *)
      let%lwt other =
        Util.Sqlite.connect (Util.Constants.user_db_location did)
      in
      let hold_lock =
        Util.Sqlite.use_pool other (fun conn ->
            Util.Sqlite.transact ~immediate:true conn (fun () ->
                Lwt.wakeup_later set_locked () ;
                let%lwt () = Lwt_unix.sleep 0.5 in
                Lwt.return_ok () ) )
      in
      let%lwt () = locked in
      let%lwt () = backfill store in
      let%lwt () = hold_lock in
      let%lwt () = Util.Sqlite.close other in
      let%lwt refs = User_store.list_missing_blobs store in
      check int "has the ref" 1 (List.length refs) ;
      Lwt.return_unit )

(* old blobs have to keep loading even if it never works *)
let test_backfill_is_retried =
  with_repo ~backfilled:false (fun db store ->
      let%lwt old = upload store "old" in
      let%lwt () = put_raw store "app.test.old/a" (typed old) in
      let%lwt used = upload store "used" in
      let%lwt () = create "one" [used] in
      let%lwt unused = upload store "unused" in
      let list_blobs () = list_blobs db |> Lwt.map (List.sort String.compare) in
      let sorted cids =
        List.map Cid.to_string cids |> List.sort String.compare
      in
      let%lwt () =
        execute store
          "CREATE TRIGGER fail BEFORE INSERT ON blobs_records BEGIN SELECT \
           RAISE(ABORT, 'disk full'); END"
      in
      let%lwt backfilled = User_store.backfill_blob_refs store.db in
      check bool "failed" false backfilled ;
      let retries = User_store.retry_backfill ~delay:0.05 store in
      let%lwt () = Lwt_unix.sleep 0.1 in
      let%lwt () = check_served db old "old" in
      let%lwt () = check_served db used "used" in
      let%lwt () = check_served db unused "unused" in
      let%lwt cids = list_blobs () in
      check (list string) "all listed" (sorted [old; used; unused]) cids ;
      let%lwt () =
        check_not_found db (Cid.create Raw (Bytes.of_string "never uploaded"))
      in
      check bool "still trying" true (Lwt.is_sleeping retries) ;
      let%lwt () = execute store "DROP TRIGGER fail" in
      let%lwt () = Lwt_unix.with_timeout 5. (fun () -> retries) in
      let%lwt () = check_served db old "old" in
      let%lwt () = check_served db used "used" in
      let%lwt () = check_not_found db unused in
      let%lwt cids = list_blobs () in
      check (list string) "used ones listed" (sorted [old; used]) cids ;
      Lwt.return_unit )

(* a full disk makes sqlite roll back before we do *)
let test_transaction_errors =
  with_repo (fun _ store ->
      let%lwt () =
        execute store
          "CREATE TRIGGER fail BEFORE INSERT ON records BEGIN SELECT \
           RAISE(ROLLBACK, 'disk full'); END"
      in
      let insert conn =
        Migrations.execute_raw conn
          "INSERT INTO records (path, cid, since, data) VALUES ('a', 'b', 'c', \
           'd')"
      in
      let fails name write =
        match%lwt
          Util.Sqlite.use_pool store.db (fun conn ->
              Util.Sqlite.transact conn (fun () -> write conn) )
        with
        | () ->
            failf "%s: committed" name
        | exception exn ->
            let error = Printexc.to_string exn in
            check bool
              (Printf.sprintf "%s says what went wrong: %s" name error)
              true
              (Util.str_contains ~affix:"disk full" error) ;
            Lwt.return_unit
      in
      let%lwt () = fails "error" insert in
      let%lwt () =
        fails "exception" (fun conn ->
            insert conn
            |> Lwt_result.map_error (fun e -> raise (Caqti_error.Exn e)) )
      in
      let%lwt () = execute store "DROP TRIGGER fail" in
      Util.Sqlite.use_pool store.db (fun conn ->
          Util.Sqlite.transact conn (fun () -> insert conn) ) )

(* the same, starting from the connection that a server makes *)
let test_connect_retries_backfill =
  with_file (fun did ->
      let%lwt store = User_store.connect ~create:true did in
      let%lwt done_ = is_backfilled store in
      check bool "done on the first connection" true done_ ;
      let%lwt () = forget_backfill store in
      let%lwt () =
        execute store
          "CREATE TRIGGER fail BEFORE INSERT ON schema_migrations BEGIN SELECT \
           RAISE(ABORT, 'disk full'); END"
      in
      Hashtbl.remove User_store.pool_cache did ;
      User_store.backfill_retry_delay := 0.05 ;
      let%lwt store = User_store.connect did in
      let%lwt done_ = is_backfilled store in
      check bool "connected without it" false done_ ;
      let%lwt () = execute store "DROP TRIGGER fail" in
      let%lwt healed = wait_until (fun () -> is_backfilled store) in
      check bool "done later, without reconnecting" true healed ;
      Lwt.return_unit )

(* the space it needed might be the last of the disk *)
let test_failed_backfill_frees_space =
  with_file (fun did ->
      let%lwt store = User_store.connect ~create:true did in
      let%lwt () = forget_backfill store in
      let%lwt () =
        Lwt_list.iter_s
          (fun i ->
            put_raw store
              (Printf.sprintf "app.test.old/%04d" i)
              (typed (Cid.create Raw (Bytes.of_string (string_of_int i)))) )
          (List.init 1000 Fun.id)
      in
      (* write to the disk before the transaction ends, like large ones do *)
      let%lwt () = execute store "PRAGMA cache_size = 10" in
      (* on macos, that only takes effect with this *)
      let%lwt () = execute store "PRAGMA cache_spill = 10" in
      let wal_size () =
        (Unix.stat (Util.Constants.user_db_filepath did ^ "-wal")).st_size
      in
      (* the sizes that it had. looking every time that something happens can't miss any,
         however fast that is *)
      let sizes = ref [] in
      let rec watch backfill =
        sizes := wal_size () :: !sizes ;
        if Lwt.is_sleeping backfill then
          let%lwt () = Lwt.pause () in
          watch backfill
        else backfill
      in
      let%lwt () =
        execute store
          "CREATE TRIGGER fail BEFORE INSERT ON schema_migrations BEGIN SELECT \
           RAISE(ABORT, 'disk full'); END"
      in
      let%lwt () = Util.Sqlite.truncate_wal store.db in
      check int "empty before" 0 (wal_size ()) ;
      let%lwt backfilled = watch (User_store.backfill_blob_refs store.db) in
      check bool "failed" false backfilled ;
      check bool "needed space" true (List.exists (( < ) 0) !sizes) ;
      check int "empty after" 0 (wal_size ()) ;
      Lwt.return_unit )

(* a large repo can take a while *)
let test_backfill_holds_up_one_account =
  let large = "did:plc:publicblobslargetest" in
  let small = "did:plc:publicblobssmalltest" in
  with_files [large; small] (fun () ->
      let%lwt store = User_store.connect ~create:true large in
      let%lwt () = forget_backfill store in
      let old = Cid.create Raw (Bytes.of_string "old") in
      let%lwt () = put_raw store "app.test.old/a" (typed old) in
      Hashtbl.remove User_store.pool_cache large ;
      let%lwt () = Util.Sqlite.close store.db in
      let locked, set_locked = Lwt.wait () in
      let release, set_release = Lwt.wait () in
      let%lwt other =
        Util.Sqlite.connect (Util.Constants.user_db_location large)
      in
      let hold_lock =
        Util.Sqlite.use_pool other (fun conn ->
            Util.Sqlite.transact ~immediate:true conn (fun () ->
                Lwt.wakeup_later set_locked () ;
                Lwt.map Result.ok release ) )
      in
      let%lwt () = locked in
      let first = User_store.connect large in
      let second = User_store.connect large in
      let%lwt _ =
        Lwt_unix.with_timeout 2. (fun () ->
            User_store.connect ~create:true small )
      in
      check bool "first is still waiting" true (Lwt.is_sleeping first) ;
      check bool "second is still waiting" true (Lwt.is_sleeping second) ;
      Lwt.wakeup_later set_release () ;
      let%lwt () = hold_lock in
      let%lwt () = Util.Sqlite.close other in
      let%lwt first = first in
      let%lwt second = second in
      let%lwt third = User_store.connect large in
      check bool "opened once" true (first == second && second == third) ;
      let%lwt done_ = is_backfilled first in
      check bool "backfilled" true done_ ;
      (* also for accounts that don't exist *)
      let%lwt () =
        match%lwt User_store.connect "did:plc:publicblobsmissingtest" with
        | _ ->
            fail "connected to a repo that doesn't exist"
        | exception _ ->
            Lwt.return_unit
      in
      check int "no locks are left" 0 (Hashtbl.length User_store.connecting) ;
      Lwt.return_unit )

(* a new sql file has to run even though this ran first *)
let test_migration_ids =
  with_repo ~backfilled:false (fun _ store ->
      let applied () =
        Util.Sqlite.use_pool store.db Migrations.Queries.get_applied_migrations
        |> Lwt.map (List.map (fun (m : Migrations.migration) -> m.id))
      in
      let%lwt sql = applied () in
      let%lwt () = backfill store in
      let%lwt all = applied () in
      check (list int) "separate from sql files"
        (sql @ [Migrations.first_code_migration])
        all ;
      check bool "sql ids are lower" true
        (List.for_all (fun id -> id < Migrations.first_code_migration) sql) ;
      match%lwt
        Migrations.run_code_migration store.db ~id:5 ~name:"test" (fun _ ->
            Lwt.return_ok () )
      with
      | () ->
          fail "used the id of an sql file"
      | exception Invalid_argument _ ->
          Lwt.return_unit )

let () =
  run "public blobs"
    [ ( "sync"
      , [ test_case "an unused blob is private" `Quick
            test_unused_blob_is_private
        ; test_case "a used blob is served" `Quick test_used_blob_is_served
        ; test_case "an unknown blob" `Quick test_unknown_blob
        ; test_case "malformed cids" `Quick test_malformed_cid
        ; test_case "response headers" `Quick test_response_headers
        ; test_case "a blob without a type" `Quick test_empty_type
        ; test_case "malformed dids" `Quick test_malformed_did
        ; test_case "updating and deleting a record" `Quick
            test_update_and_delete
        ; test_case "a blob used by two records" `Quick
            test_shared_blob_outlives_one_record
        ; test_case "paging" `Quick test_pages_skip_unused_blobs
        ; test_case "since" `Quick (test_since_after_clock_change 0.)
        ; test_case "since, clock set back" `Quick
            (test_since_after_clock_change 120.)
        ; test_case "since, clock set back by a year" `Quick
            (test_since_after_clock_change 31_536_000.) ] )
    ; ("admin", [test_case "viewer" `Quick test_admin_viewer])
    ; ( "backfill"
      , [ test_case "records from old imports" `Quick test_backfill
        ; test_case "partial refs" `Quick test_backfill_partial_refs
        ; test_case "odd records" `Quick test_backfill_odd_records
        ; test_case "unreadable records" `Quick test_backfill_unreadable_records
        ; test_case "missing blobs" `Quick test_backfill_missing_blobs
        ; test_case "editing linked blobs" `Quick test_editing_linked_blobs
        ; test_case "opening read-only after an update" `Quick
            test_read_only_after_update
        ; test_case "a download closes its connection" `Quick
            test_getrepo_closes_its_connection
        ; test_case "waits for a lock" `Quick test_backfill_waits_for_lock
        ; test_case "is retried" `Quick test_backfill_is_retried
        ; test_case "is retried after connecting" `Quick
            test_connect_retries_backfill
        ; test_case "frees space when it fails" `Quick
            test_failed_backfill_frees_space
        ; test_case "holds up one account" `Quick
            test_backfill_holds_up_one_account
        ; test_case "migration ids" `Quick test_migration_ids
        ; test_case "transaction errors" `Quick test_transaction_errors ] ) ]
