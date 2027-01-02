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

let put_data store path data =
  (* the importer's own insert, which doesn't store data as a blob *)
  Util.Sqlite.use_pool store.User_store.db
    (User_store.Bulk.put_records
       [(path, Cid.create Dcbor data, data, Mist.Tid.now ())] )

let put_raw store path value =
  put_data store path (Dag_cbor.encode_yojson value)

let typed cid = Repository.Lex.repo_record_to_yojson (record [cid])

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

let () =
  run "public blobs"
    [ ( "sync"
      , [ test_case "an unused blob is private" `Quick
            test_unused_blob_is_private
        ; test_case "a used blob is served" `Quick test_used_blob_is_served
        ; test_case "an unknown blob" `Quick test_unknown_blob
        ; test_case "response headers" `Quick test_response_headers
        ; test_case "updating and deleting a record" `Quick
            test_update_and_delete
        ; test_case "a blob used by two records" `Quick
            test_shared_blob_outlives_one_record ] )
    ; ( "backfill"
      , [ test_case "records from old imports" `Quick test_backfill
        ; test_case "editing linked blobs" `Quick test_editing_linked_blobs ] )
    ]
