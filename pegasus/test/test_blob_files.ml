open Alcotest
open Pegasus
open Lwt.Infix
module Store = Space.Store

let did = "did:plc:blobfilestest"

let space : Util.Space_uri.space =
  {authority= "did:plc:someone"; space_type= "com.example.group"; skey= "a"}

(* stands in for s3 *)

type moment = Before | After

let objects : (string, string) Hashtbl.t = Hashtbl.create 16

(* what goes wrong with a request, if anything *)
type problem =
  | Is_refused of moment  (** After: it was done anyway *)
  | Fails of moment

let problem : (string -> string -> problem option) ref = ref (fun _ _ -> None)

let delay : (string -> unit Lwt.t) ref = ref (fun _ -> Lwt.return_unit)

let requests = ref []

(* what requests that never return wait for, until the server is gone *)

(* requests that took too long, which can still do something later *)
let late : (unit -> unit) Queue.t = Queue.create ()

let request name key f =
  requests := (name, key) :: !requests ;
  let problem = !problem name key in
  let%lwt () = !delay name in
  let result =
    match problem with
    | None | Some (Is_refused After) | Some (Fails After) ->
        Some (f ())
    | Some _ ->
        None
  in
  let%lwt () = !delay name in
  match (problem, result) with
  | Some (Is_refused _), _ ->
      Lwt.return_error (Blob_store.Refused "s3 is busy")
  | Some (Fails _), _ | None, None ->
      Lwt.return_error (Blob_store.No_answer "s3 is down")
  | None, Some result ->
      Lwt.return_ok result

(* how many files haven't been closed yet *)
let open_files = ref 0

(* s3 starts to answer, and then the connection ends *)
let is_cut_off = ref false

(* in several parts *)
let contents_of data : Util.Contents.t =
  incr open_files ;
  let size = String.length data and offset = ref 0 in
  { size
  ; read=
      (fun () ->
        if !is_cut_off then Lwt.fail_with "cut off"
        else
          let length = min (1 + (size / 3)) (size - !offset) in
          let part = String.sub data !offset length in
          offset := !offset + length ;
          Lwt.return (if part = "" then None else Some part) )
  ; close= (fun () -> decr open_files ; Lwt.return_unit) }

let fake_s3 : Blob_store.s3 =
  { put=
      (fun ~key ~sha256 contents ->
        let%lwt data = Util.Contents.to_bytes contents in
        let%lwt () = contents.close () in
        let hash = Digestif.SHA256.(to_raw_string (digest_bytes data)) in
        check bool "has the right hash" true (hash = sha256) ;
        request "put" key (fun () ->
            Hashtbl.replace objects key (Bytes.to_string data) ) )
  ; get=
      (fun ~key ->
        request "get" key (fun () -> Hashtbl.find_opt objects key)
        |> Lwt_result.map (Option.map contents_of) )
  ; size=
      (fun ~key ->
        request "size" key (fun () ->
            Hashtbl.find_opt objects key |> Option.map String.length ) )
  ; delete=
      (fun ~key -> request "delete" key (fun () -> Hashtbl.remove objects key))
  ; exists=
      (fun ~key -> request "exists" key (fun () -> Hashtbl.mem objects key))
  ; list=
      (fun ~prefix ->
        request "list" prefix (fun () ->
            Hashtbl.to_seq_keys objects
            |> Seq.filter (String.starts_with ~prefix)
            |> List.of_seq ) ) }

let use_s3 ?(upload = true) ?(cdn = true) () =
  Blob_store.config :=
    { s3= Some fake_s3
    ; upload_to_s3= upload
    ; cdn_url= (if cdn then Some "https://cdn.invalid" else None) }

let execute db sql =
  Util.Sqlite.use_pool db (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.exec
        Caqti_request.Infix.(Caqti_type.(unit ->. unit) ~oneshot:true sql)
        () )

let query db sql =
  Util.Sqlite.use_pool db (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.collect_list
        Caqti_request.Infix.(Caqti_type.(unit ->* string) ~oneshot:true sql)
        () )

let temp_db store =
  let path = Filename.temp_file "pegasus-blob-files-test" ".db" in
  let%lwt db =
    Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
  in
  let%lwt () = Migrations.run_migrations store db in
  Lwt.return (path, db)

let remove_db_file path =
  List.iter
    (fun suffix -> try Sys.remove (path ^ suffix) with Sys_error _ -> ())
    [""; "-wal"; "-shm"]

let remove_db (path, db) =
  let%lwt () = Util.Sqlite.close db in
  remove_db_file path ; Lwt.return_unit

let blobs_dir = Util.Constants.user_blobs_location did

let put_local cid data =
  Blob_store.with_new_file ~did (fun file ->
      let%lwt () = Util.Temp_file.write file (Bytes.of_string data) in
      Blob_store.put ~did ~cid ~storage:Local (New_file file) >|= Result.get_ok )

let local_files () =
  if Sys.file_exists blobs_dir then Array.to_list (Sys.readdir blobs_dir)
  else []

let start_using store =
  Hashtbl.reset User_store.tidying ;
  Hashtbl.reset User_store.blob_locks ;
  Hashtbl.reset User_store.write_locks ;
  Hashtbl.reset User_store.places ;
  Hashtbl.replace User_store.pool_cache did store

(* [f] gets the main database, the store, and a function that restarts the server,
   with [backup] as the account's database if there is one *)
let with_store f () =
  Hashtbl.reset objects ;
  open_files := 0 ;
  is_cut_off := false ;
  Queue.clear late ;
  requests := [] ;
  (problem := fun _ _ -> None) ;
  (delay := fun _ -> Lwt.return_unit) ;
  User_store.tidy_retry_delay := 0.01 ;
  List.iter
    (fun name ->
      Rate_limiter.Shared.register ~name ~duration_ms:Util.Time.day
        ~points:1_000_000 )
    ["repo-write-hour"; "repo-write-day"] ;
  let config = !Blob_store.config in
  Lwt_main.run
    (let%lwt data_store = temp_db Data_store in
     let%lwt user_store = temp_db User_store in
     let restarted = ref [] and backups = ref [] in
     let restart ?backup () =
       Option.iter (fun file -> backups := file :: !backups) backup ;
       let file = Option.value backup ~default:(fst user_store) in
       let%lwt db = Util.Sqlite.connect (Uri.of_string ("sqlite3://" ^ file)) in
       restarted := db :: !restarted ;
       let store = User_store.{did; db} in
       start_using store ;
       User_store.tidy_blobs ~all:true store ;
       Lwt.return store
     in
     Lwt.finalize
       (fun () ->
         let store = User_store.{did; db= snd user_store} in
         Data_store.pool := Some (snd data_store) ;
         start_using store ;
         let%lwt () =
           Data_store.create_actor (snd data_store) ~did
             ~handle:"blob-files-test.invalid" ~email:"test@example.invalid"
             ~password:"test-only"
             ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
             ~kem_key:""
         in
         let%lwt _ = User_store.backfill_blob_refs store.db in
         let%lwt repo = Repository.load did in
         let%lwt _ = Repository.put_initial_commit repo in
         let%lwt () = f (snd data_store) store restart in
         check int "files left open" 0 !open_files ;
         Lwt.return_unit )
       (fun () ->
         Blob_store.config := config ;
         List.iter
           (fun name -> Sys.remove (Filename.concat blobs_dir name))
           (local_files ()) ;
         Data_store.pool := None ;
         Hashtbl.remove User_store.pool_cache did ;
         let%lwt () = Lwt_list.iter_s Util.Sqlite.close !restarted in
         List.iter remove_db_file !backups ;
         let%lwt () = remove_db data_store in
         remove_db user_store ) )

let cid_of data = Cid.create Raw (Bytes.of_string data)

let upload ?is_new_upload store data =
  User_store.put_blob ?is_new_upload store (cid_of data) "text/plain"
    (Bytes.of_string data)

let collection = "com.example.file"

let value blobs : Mist.Lex.repo_record =
  let blob cid =
    `Assoc
      [ ("$type", `String "blob")
      ; ("ref", Cid.to_yojson cid)
      ; ("mimeType", `String "text/plain")
      ; ("size", `Int 1) ]
  in
  Mist.Lex.repo_record_of_yojson
    (`Assoc [("files", `List (List.map blob blobs))])
  |> Result.get_ok

let public_write (op : Repository.repo_write) =
  let%lwt repo = Repository.load did in
  Repository.apply_writes repo [op] None >|= ignore

let public_create rkey blobs =
  public_write
    (Create
       { type'= Repository.Write_op.create
       ; collection
       ; rkey= Some rkey
       ; value= value blobs } )

let public_delete rkey =
  public_write
    (Delete
       {type'= Repository.Write_op.delete; collection; rkey; swap_record= None}
    )

let space_write store write =
  Store.transact store (fun tx -> Store.apply_writes tx space [write])
  >|= ignore

let space_create store rkey blobs =
  space_write store (Create {collection; rkey; value= value blobs})

let space_delete store rkey = space_write store (Delete {collection; rkey})

let storage_of store cid =
  User_store.get_blob_metadata store cid
  >|= Option.map (fun (blob : User_store.Types.blob) -> blob.storage)

let storage =
  testable
    (fun ppf -> function
      | None ->
          Fmt.string ppf "none"
      | Some storage ->
          let kind, key = Blob_store.storage_to_row storage in
          Fmt.pf ppf "%s %a" kind Fmt.(option string) key )
    ( = )

let is_private = function Some (Blob_store.S3_private _) -> true | _ -> false

let public_key cid = Blob_store.s3_public_key ~did ~cid

let get_blob db cid =
  let req =
    Dream.request
      ~target:
        (Printf.sprintf "/xrpc/com.atproto.sync.getBlob?did=%s&cid=%s" did
           (Cid.to_string cid) )
      ""
  in
  let%lwt response = Api.Sync.GetBlob.handler ({req; db} : Xrpc.init) in
  let%lwt body = Dream.body response in
  Lwt.return
    ( Dream.status_to_int (Dream.status response)
    , Dream.header response "Location"
    , body )

(* as if enough time went by for everything that has to wait *)
let pass_time (store : User_store.t) =
  let%lwt () =
    execute store.db
      "UPDATE unused_file SET delete_after = min(delete_after, 0), \
       claimed_until = min(claimed_until, 1)"
  in
  let%lwt () = execute store.db "UPDATE new_upload SET uploaded_at = 0" in
  Hashtbl.reset User_store.places ;
  User_store.tidy_blobs store ;
  User_store.wait_for_tidying store

(* waits until nothing has to be tried again either *)
let rec settle ?(attempts = 200) (store : User_store.t) =
  let%lwt () = pass_time store in
  if attempts > 0 && Hashtbl.mem User_store.tidying did then
    let%lwt () = Lwt_unix.sleep 0.005 in
    settle ~attempts:(attempts - 1) store
  else Lwt.return_unit

let read_file (file : Util.Contents.t option) : bytes option Lwt.t =
  match file with
  | Some contents ->
      Lwt.finalize
        (fun () -> Util.Contents.to_bytes contents >|= Option.some)
        contents.close
  | None ->
      Lwt.return_none

(* every blob has its file, and there are no others *)
let check_files name (store : User_store.t) =
  let%lwt cids = User_store.list_blobs store ~limit:10_000 ~cursor:"" in
  let%lwt blobs =
    Lwt_list.map_s
      (fun cid ->
        let%lwt usage = User_store.get_blob_usage store cid in
        let blob = Option.get usage.blob in
        let name = name ^ ": " ^ Cid.to_string cid in
        let%lwt data =
          Blob_store.fetch ~did ~cid ~storage:blob.storage
          >|= Result.get_ok >>= read_file
        in
        check bool (name ^ " has its file") true
          (Option.map (Cid.create Raw) data = Some cid) ;
        if Blob_store.has_cdn () && blob.storage <> Local then
          if usage.is_public then
            check storage (name ^ " is public") (Some S3) (Some blob.storage)
          else if usage.is_in_space then
            check bool (name ^ " is private") true
              (is_private (Some blob.storage)) ;
        Lwt.return blob )
      cids
  in
  let s3_keys =
    List.filter_map
      (fun ({cid; storage; _} : User_store.Types.blob) ->
        match storage with
        | Local ->
            None
        | S3 ->
            Some (public_key cid)
        | S3_private key ->
            Some key )
      blobs
  in
  check (list string) (name ^ ": objects in s3")
    (List.sort String.compare s3_keys)
    (Hashtbl.to_seq_keys objects |> List.of_seq |> List.sort String.compare) ;
  check (list string) (name ^ ": local files")
    (List.filter_map
       (fun ({cid; storage; _} : User_store.Types.blob) ->
         if storage = Local then Some (Cid.to_string cid) else None )
       blobs )
    (List.sort String.compare (local_files ())) ;
  let%lwt unused = query store.db "SELECT cid || s3_key FROM unused_file" in
  check (list string) (name ^ ": nothing left to delete") [] unused ;
  check bool
    (name ^ ": nothing left to do")
    false
    (Hashtbl.mem User_store.tidying did) ;
  Lwt.return_unit

(* where a blob is at every point of its life *)
let test_life_with_cdn =
  with_store (fun db store _ ->
      use_s3 () ;
      let%lwt cid = upload store "hello" in
      let%lwt first = storage_of store cid in
      check bool "uploads are private" true (is_private first) ;
      let key =
        match first with Some (S3_private key) -> key | _ -> assert false
      in
      check bool "in its own folder" true
        (String.starts_with
           ~prefix:
             (Printf.sprintf "blobs/private/%s/%s/" did (Cid.to_string cid))
           key ) ;
      check int "with a long random name" 32
        (String.length (Filename.basename key)) ;
      let%lwt status, _, _ = get_blob db cid in
      check int "can't be fetched before it's used" 400 status ;
      let%lwt () = space_create store "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt current = storage_of store cid in
      check storage "used in a space" first current ;
      let%lwt status, _, _ = get_blob db cid in
      check int "that's not public" 400 status ;
      (* a slow s3 can't make it unavailable *)
      let go, start = Lwt.wait () in
      (delay := fun name -> if name = "put" then go else Lwt.return_unit) ;
      let%lwt () = public_create "a" [cid] in
      let%lwt status, location, body = get_blob db cid in
      check int "it's public right away" 200 status ;
      check (option string) "but not on the cdn" None location ;
      check string "contents" "hello" body ;
      Lwt.wakeup_later start () ;
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt current = storage_of store cid in
      check storage "used in public" (Some S3) current ;
      check bool "not at the old key" false (Hashtbl.mem objects key) ;
      let%lwt status, location, _ = get_blob db cid in
      check int "redirects" 302 status ;
      check (option string) "to the cdn"
        (Some
           (Printf.sprintf "https://cdn.invalid/blobs/%s/%s" did
              (Cid.to_string cid) ) )
        location ;
      let%lwt () = check_files "public" store in
      let%lwt () = public_delete "a" in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt last = storage_of store cid in
      check bool "private again" true (is_private last) ;
      check bool "at a new key" true (last <> first) ;
      check bool "the public one is gone" false
        (Hashtbl.mem objects (public_key cid)) ;
      let%lwt blob = User_store.get_blob store cid in
      check bool "still there" true (blob <> None) ;
      let%lwt () = check_files "private again" store in
      let%lwt () = space_delete store "a" in
      let%lwt () = User_store.wait_for_tidying store in
      check int "gone" 0 (Hashtbl.length objects) ;
      let%lwt () = check_files "deleted" store in
      (* large ones are hashed in parts *)
      Lwt_list.iter_s
        (fun size ->
          let%lwt large =
            upload store (String.init size Char.(fun i -> chr (i mod 251)))
          in
          let%lwt () = public_create "large" [large] in
          let%lwt () = User_store.wait_for_tidying store in
          let%lwt current = storage_of store large in
          check storage (Printf.sprintf "%d bytes" size) (Some S3) current ;
          let%lwt () = check_files (Printf.sprintf "%d bytes" size) store in
          let%lwt () = public_delete "large" in
          User_store.wait_for_tidying store )
        [0; 999_999; 1_000_000; 1_000_001; 2_500_000] )

(* without a cdn, everyone gets blobs from us, wherever they are *)
let test_life_without_cdn =
  with_store (fun db store _ ->
      use_s3 ~cdn:false () ;
      let%lwt cid = upload store "hello" in
      let%lwt () = public_create "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt current = storage_of store cid in
      check bool "stays where it is" true (is_private current) ;
      let%lwt status, location, body = get_blob db cid in
      check int "served" 200 status ;
      check (option string) "by us" None location ;
      check string "contents" "hello" body ;
      check int "one request to upload and one to read" 2
        (List.length !requests) ;
      let%lwt () = space_create store "a" [cid] in
      let%lwt () = public_delete "a" in
      let%lwt () = check_files "in a space" store in
      let%lwt () = public_create "b" [cid] in
      (* somebody sets up a cdn *)
      use_s3 () ;
      User_store.tidy_blobs ~all:true store ;
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt current = storage_of store cid in
      check storage "moves after a restart" (Some S3) current ;
      let%lwt () = check_files "with a cdn" store in
      (* and turns s3 off for new blobs *)
      use_s3 ~upload:false ~cdn:false () ;
      let%lwt local = upload store "local" in
      let%lwt current = storage_of store local in
      check storage "new ones are local" (Some Local) current ;
      let%lwt blob = User_store.get_blob store cid in
      check bool "old ones are still there" true (blob <> None) ;
      let%lwt () = public_delete "b" in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt current = storage_of store cid in
      check storage "can't stay public" (Some Local) current ;
      let%lwt () = space_delete store "a" in
      let%lwt () = User_store.wait_for_tidying store in
      check int "deleted from s3" 0 (Hashtbl.length objects) ;
      check_files "at the end" store )

let test_uploaded_again =
  with_store (fun _ store _ ->
      let%lwt cid = upload store "hello" in
      let%lwt current = storage_of store cid in
      check storage "local without s3" (Some Local) current ;
      use_s3 () ;
      let%lwt _ = upload store "hello" in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt first = storage_of store cid in
      check bool "in s3 now" true (is_private first) ;
      let%lwt () = check_files "no longer local" store in
      let%lwt _ = upload store "hello" in
      let%lwt again = storage_of store cid in
      check storage "same place" first again ;
      (* a file that got lost comes back *)
      Hashtbl.reset objects ;
      let%lwt _ = upload store "hello" in
      let%lwt () = check_files "uploaded again" store in
      let%lwt () = public_create "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt _ = upload store "hello" in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt current = storage_of store cid in
      check storage "public ones stay public" (Some S3) current ;
      let%lwt () = check_files "public" store in
      (* like when an account moves here, where records come first *)
      let late = cid_of "late" in
      let%lwt () = public_create "late" [late] in
      requests := [] ;
      let%lwt _ = upload store "late" in
      check
        (list (pair string string))
        "doesn't have to move"
        [("put", public_key late)]
        !requests ;
      let%lwt () = User_store.wait_for_tidying store in
      (* from before there were private keys *)
      let old = cid_of "old" in
      Hashtbl.replace objects (public_key old) "old" ;
      let%lwt () =
        execute store.db
          (Printf.sprintf
             "INSERT INTO blobs (cid, mimetype, storage) VALUES ('%s', \
              'text/plain', 's3')"
             (Cid.to_string old) )
      in
      let%lwt () = check_files "an old one" store in
      let%lwt () = space_create store "old" [old] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt current = storage_of store old in
      check bool "private once a space uses it" true (is_private current) ;
      check_files "at the end" store )

let with_each_storage f () =
  List.iter
    (fun (name, set_up) ->
      with_store
        (fun db store restart -> set_up () ; f name db store restart)
        () )
    [ ("local", fun () -> ())
    ; ("s3", fun () -> use_s3 ~cdn:false ())
    ; ("cdn", fun () -> use_s3 ()) ]

let has_blob name store text expected =
  let%lwt blob = User_store.get_blob store (cid_of text) in
  check (option string) name
    (if expected then Some text else None)
    (Option.map
       (fun (blob : User_store.Types.blob_with_contents) ->
         Bytes.to_string blob.data )
       blob ) ;
  Lwt.return_unit

(* nobody can get it anymore, or see that it's there *)
let is_hidden name db store cid =
  let%lwt status, _, _ = get_blob db cid in
  check int (name ^ ": can't be fetched") 400 status ;
  let%lwt cids = User_store.list_public_blobs store ~limit:1000 ~cursor:"" in
  check bool (name ^ ": isn't listed") false (List.exists (Cid.equal cid) cids) ;
  if Blob_store.has_cdn () then
    check bool
      (name ^ ": isn't on the cdn")
      false
      (Hashtbl.mem objects (public_key cid)) ;
  Lwt.return_unit

(* somebody deletes a post to post it again. the app uploads its picture once more, and it
   doesn't matter what's done first *)
let test_posted_again =
  with_each_storage (fun storage db store _ ->
      let public = (public_create, public_delete)
      and in_space = (space_create store, space_delete store) in
      let text = "picture" in
      let cid = cid_of text in
      let post_again name (create_old, delete_old) (create_new, delete_new) =
        let name = Printf.sprintf "%s, %s" storage name in
        let%lwt _ = upload store text in
        let%lwt () = create_old "old" [cid] in
        let%lwt () = User_store.wait_for_tidying store in
        let%lwt _ = upload store text in
        let%lwt () = delete_old "old" in
        let%lwt () = User_store.wait_for_tidying store in
        let%lwt () = has_blob (name ^ ": still here") store text true in
        let%lwt () = is_hidden name db store cid in
        let%lwt () = create_new "new" [cid] in
        let%lwt () = User_store.wait_for_tidying store in
        let%lwt () = has_blob (name ^ ": in the new one") store text true in
        let%lwt () = check_files (name ^ ": used") store in
        let%lwt () = delete_new "new" in
        let%lwt () = User_store.wait_for_tidying store in
        let%lwt () = has_blob (name ^ ": deleted") store text false in
        let%lwt uploads = query store.db "SELECT cid FROM new_upload" in
        check (list string) (name ^ ": nothing is left") [] uploads ;
        check_files (name ^ ": deleted") store
      in
      let%lwt () = post_again "public" public public in
      let%lwt () = post_again "from a space to public" in_space public in
      let%lwt () = post_again "from public to a space" public in_space in
      let%lwt () = post_again "in a space" in_space in_space in
      (* what everyone sees *)
      let%lwt _ = upload store text in
      let%lwt () = public_create "old" [cid] in
      let%lwt _ = upload store text in
      let%lwt () = public_delete "old" in
      let%lwt () = public_create "new" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt status, location, body = get_blob db cid in
      if Blob_store.has_cdn () then (
        check int "redirects" 302 status ;
        check bool "to a file" true
          (location <> None && Hashtbl.mem objects (public_key cid)) )
      else check (pair int string) "is served" (200, text) (status, body) ;
      Lwt.return_unit )

(* every upload is for one record *)
let test_several_uploads =
  with_each_storage (fun storage db store _ ->
      let text = "picture" in
      let cid = cid_of text in
      let tidied name expected =
        let%lwt () = User_store.wait_for_tidying store in
        has_blob (storage ^ ": " ^ name) store text expected
      in
      let upload () = upload store text >|= ignore in
      (* two apps upload the same file before either of them posts it *)
      let%lwt () = upload () in
      let%lwt () = upload () in
      let%lwt () = public_create "one" [cid] in
      let%lwt () = public_delete "one" in
      let%lwt () = tidied "for the other one" true in
      let%lwt () = is_hidden "for the other one" db store cid in
      let%lwt () = space_create store "two" [cid] in
      let%lwt () = space_delete store "two" in
      let%lwt () = tidied "both were used" false in
      (* a record can also use a file that's here already *)
      let%lwt () = upload () in
      let%lwt () = public_create "one" [cid] in
      let%lwt () = public_create "two" [cid] in
      let%lwt () = space_create store "three" [cid] in
      let%lwt () = public_delete "one" in
      let%lwt () = space_delete store "three" in
      let%lwt () = tidied "used by another" true in
      let%lwt () = public_delete "two" in
      let%lwt () = tidied "none left" false in
      (* one that's created and deleted at once has used it too *)
      let%lwt () = upload () in
      let%lwt () =
        Store.transact store (fun tx ->
            let%lwt _ =
              Store.apply_writes tx space
                [Create {collection; rkey= "one"; value= value [cid]}]
            in
            Store.apply_writes tx space [Delete {collection; rkey= "one"}] )
        >|= ignore
      in
      let%lwt () = tidied "created and deleted at once" true in
      let%lwt () = is_hidden "created and deleted at once" db store cid in
      let%lwt () = public_create "one" [cid] in
      let%lwt () = public_delete "one" in
      let%lwt () = tidied "used later" false in
      (* old records can link to a blob in their text, see backfill_blob_refs. that counts
         like a use too *)
      let linker = "linker" in
      let text_record text =
        Mist.Lex.repo_record_of_yojson (`Assoc [("text", `String text)])
        |> Result.get_ok
      in
      let%lwt _ =
        User_store.put_blob ~is_new_upload:false store cid "text/plain"
          (Bytes.of_string text)
      in
      let%lwt () =
        public_write
          (Create
             { type'= Repository.Write_op.create
             ; collection
             ; rkey= Some linker
             ; value= text_record (Cid.to_string cid) } )
      in
      let%lwt () =
        execute store.db
          (Printf.sprintf
             "INSERT INTO blobs_records (record_path, blob_cid) VALUES \
              ('%s/%s', '%s')"
             collection linker (Cid.to_string cid) )
      in
      let%lwt () = upload () in
      let%lwt repo = Repository.load did in
      let%lwt _ =
        Repository.apply_writes repo
          [ Update
              { type'= Repository.Write_op.update
              ; collection
              ; rkey= linker
              ; value= text_record ("still " ^ Cid.to_string cid)
              ; swap_record= None }
          ; Create
              { type'= Repository.Write_op.create
              ; collection
              ; rkey= Some "user"
              ; value= value [cid] } ]
          None
      in
      let%lwt () = public_delete "user" in
      let%lwt () = tidied "still linked" true in
      let%lwt () =
        public_write
          (Update
             { type'= Repository.Write_op.update
             ; collection
             ; rkey= linker
             ; value= text_record "nothing"
             ; swap_record= None } )
      in
      let%lwt () = tidied "not linked anymore" false in
      let%lwt () = public_delete linker in
      (* a record that moves to another path doesn't use up an upload for a new one *)
      let move_tests =
        [ ( "public"
          , public_create
          , public_delete
          , fun ~from ~to_ ->
              let%lwt repo = Repository.load did in
              Repository.apply_writes repo
                [ Delete
                    { type'= Repository.Write_op.delete
                    ; collection
                    ; rkey= from
                    ; swap_record= None }
                ; Create
                    { type'= Repository.Write_op.create
                    ; collection
                    ; rkey= Some to_
                    ; value= value [cid] } ]
                None
              >|= ignore )
        ; ( "space"
          , space_create store
          , space_delete store
          , fun ~from ~to_ ->
              Store.transact store (fun tx ->
                  Store.apply_writes tx space
                    [ Delete {collection; rkey= from}
                    ; Create {collection; rkey= to_; value= value [cid]} ] )
              >|= ignore ) ]
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun (place, create, delete, move) ->
            let name what = Printf.sprintf "%s, %s" place what in
            let%lwt () = upload () in
            let%lwt () = create "one" [cid] in
            let%lwt () = upload () in
            let%lwt () = move ~from:"one" ~to_:"moved" in
            let%lwt () = delete "moved" in
            let%lwt () = tidied (name "moved") true in
            let%lwt () = create "new" [cid] in
            let%lwt () = tidied (name "posted again") true in
            let%lwt () = delete "new" in
            tidied (name "deleted") false )
          move_tests
      in
      (* a record that has it twice uses up two uploads *)
      let%lwt () =
        Lwt_list.iter_s
          (fun (place, create, delete, _) ->
            let name what = Printf.sprintf "%s, %s" place what in
            let%lwt () = upload () in
            let%lwt () = upload () in
            let%lwt () = create "one" [cid; cid] in
            let%lwt () = delete "one" in
            let%lwt () = tidied (name "twice") false in
            (* and an edit that has it once more, one *)
            let%lwt () = upload () in
            let%lwt () = create "one" [cid] in
            let%lwt () = upload () in
            let%lwt () =
              if place = "public" then
                public_write
                  (Update
                     { type'= Repository.Write_op.update
                     ; collection
                     ; rkey= "one"
                     ; value= value [cid; cid]
                     ; swap_record= None } )
              else
                space_write store
                  (Update {collection; rkey= "one"; value= value [cid; cid]})
            in
            let%lwt () = delete "one" in
            tidied (name "once more") false )
          move_tests
      in
      (* changing a record that has it isn't a new use *)
      let%lwt () = upload () in
      let%lwt () = public_create "one" [cid] in
      let%lwt () = space_create store "one" [cid] in
      let%lwt () = upload () in
      let other = cid_of "other" in
      let%lwt _ =
        User_store.put_blob store other "a/b" (Bytes.of_string "other")
      in
      let public_update blobs =
        public_write
          (Update
             { type'= Repository.Write_op.update
             ; collection
             ; rkey= "one"
             ; value= value blobs
             ; swap_record= None } )
      in
      let space_update blobs =
        space_write store (Update {collection; rkey= "one"; value= value blobs})
      in
      let%lwt () = public_update [cid; other] in
      let%lwt () = space_update [cid; other] in
      let%lwt () = public_update [other] in
      let%lwt () = space_update [] in
      let%lwt () = tidied "changed records" true in
      let%lwt () = is_hidden "changed records" db store cid in
      let%lwt () = public_update [other; cid; cid] in
      let%lwt () = public_update [] in
      let%lwt () = tidied "used and removed again" false in
      check_files (storage ^ ": at the end") store )

let day = Util.Time.day

(* as if everything had been uploaded [ago] milliseconds earlier *)
let make_older (store : User_store.t) ago =
  let%lwt () =
    execute store.db
      (Printf.sprintf "UPDATE new_upload SET uploaded_at = uploaded_at - %d" ago)
  in
  User_store.tidy_blobs store ;
  User_store.wait_for_tidying store

(* an app can also upload a file again and then not use it *)
let test_not_posted_again =
  with_each_storage (fun storage db store restart ->
      let text = "picture" in
      let cid = cid_of text in
      let name step = storage ^ ": " ^ step in
      let upload ?(store = store) () = upload store text >|= ignore in
      let post_and_delete () =
        let%lwt () = upload () in
        let%lwt () = public_create "one" [cid] in
        let%lwt () = upload () in
        let%lwt () = public_delete "one" in
        User_store.wait_for_tidying store
      in
      let%lwt () = post_and_delete () in
      let%lwt () = make_older store ((7 * day) - Util.Time.hour) in
      let%lwt () = has_blob (name "kept for a week") store text true in
      let%lwt () = is_hidden (name "kept for a week") db store cid in
      let%lwt () = make_older store Util.Time.hour in
      let%lwt () = has_blob (name "not longer") store text false in
      let%lwt () = check_files (name "not longer") store in
      (* another upload starts over *)
      let%lwt () = post_and_delete () in
      let%lwt () = make_older store (6 * day) in
      let%lwt () = upload () in
      let%lwt () = make_older store (6 * day) in
      let%lwt () = has_blob (name "uploaded once more") store text true in
      let%lwt () = make_older store day in
      let%lwt () = has_blob (name "a week after that") store text false in
      let%lwt () = check_files (name "a week after that") store in
      (* a new record keeps it *)
      let%lwt () = post_and_delete () in
      let%lwt () = make_older store (6 * day) in
      let%lwt () = public_create "two" [cid] in
      let%lwt () = make_older store (6 * day) in
      let%lwt () = has_blob (name "in use") store text true in
      let%lwt () = check_files (name "in use") store in
      let%lwt () = public_delete "two" in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt () = has_blob (name "deleted") store text false in
      (* also if there are more uploads than records *)
      let%lwt () = upload () in
      let%lwt () = post_and_delete () in
      let%lwt () = public_create "two" [cid] in
      let%lwt () = make_older store (8 * day) in
      let%lwt () = has_blob (name "still in use") store text true in
      let%lwt () = check_files (name "still in use") store in
      let%lwt () = public_delete "two" in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt () =
        has_blob (name "an old upload doesn't count") store text false
      in
      let%lwt () = check_files (name "an old upload doesn't count") store in
      (* also when it was kept for one, and hasn't been deleted yet *)
      let%lwt () = post_and_delete () in
      let%lwt () =
        execute store.db
          (Printf.sprintf "UPDATE new_upload SET uploaded_at = uploaded_at - %d"
             (8 * day) )
      in
      let%lwt () = upload () in
      let%lwt () = public_create "one" [cid] in
      let%lwt () = public_delete "one" in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt () =
        has_blob
          (name "an old upload of a hidden one doesn't count")
          store text false
      in
      (* files that no record has ever used stay, like before *)
      let%lwt () = upload () in
      let%lwt () = make_older store (100 * day) in
      let%lwt () = has_blob (name "never used") store text true in
      let%lwt () = upload () in
      let%lwt () = public_create "one" [cid] in
      let%lwt () = public_delete "one" in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt () = has_blob (name "used and deleted") store text false in
      (* the clock was wrong for a while *)
      let%lwt () = upload () in
      let%lwt () = upload () in
      let%lwt () = make_older store (-10_000 * day) in
      let%lwt () = public_create "one" [cid] in
      let%lwt () = public_delete "one" in
      let%lwt () = make_older store 0 in
      let%lwt () = has_blob (name "uploaded in the future") store text true in
      let%lwt () = make_older store (7 * day) in
      let%lwt () = has_blob (name "for a week") store text false in
      let%lwt () = post_and_delete () in
      let%lwt () = make_older store (-10_000 * day) in
      let%lwt () = has_blob (name "deleted in the future") store text true in
      let%lwt () = make_older store (7 * day) in
      let%lwt () = has_blob (name "for a week too") store text false in
      let%lwt () = check_files (name "after the clock was wrong") store in
      (* an admin deletes it *)
      let%lwt () = post_and_delete () in
      let%lwt () = User_store.delete_blob store cid in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt () = check_files (name "deleted by an admin") store in
      let%lwt uploads = query store.db "SELECT cid FROM new_upload" in
      check (list string) (name "nothing is left") [] uploads ;
      (* it's deleted without anything else happening *)
      let%lwt () = post_and_delete () in
      let%lwt () = make_older store ((7 * day) - 1000) in
      let rec wait attempts =
        match%lwt query store.db "SELECT cid FROM new_upload" with
        | _ :: _ when attempts > 0 ->
            let%lwt () = Lwt_unix.sleep 0.1 in
            wait (attempts - 1)
        | _ ->
            User_store.wait_for_tidying store
      in
      let%lwt () = wait 200 in
      let%lwt () = has_blob (name "on its own") store text false in
      (* that time is only known while the database is open. after a restart, a check
         finds the accounts where it has passed *)
      let%lwt () = post_and_delete () in
      let%lwt () =
        execute store.db
          (Printf.sprintf "UPDATE new_upload SET uploaded_at = uploaded_at - %d"
             (7 * day) )
      in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt () = has_blob (name "before the check") store text true in
      let%lwt () = User_store.delete_old_uploads_everywhere db in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt () = has_blob (name "after the check") store text false in
      let%lwt () = User_store.delete_old_uploads_of "did:plc:nodatabase" in
      check bool
        (name "no database for an account without one")
        false
        (User_store.has_file "did:plc:nodatabase") ;
      let%lwt () = check_files (name "after the check") store in
      (* with a cdn, it has to move away from where everybody can see it *)
      let%lwt () =
        if not (Blob_store.has_cdn ()) then Lwt.return_unit
        else
          let gone_from_cdn what =
            let rec wait attempts =
              if attempts > 0 && Hashtbl.mem objects (public_key cid) then
                let%lwt () = Lwt_unix.sleep 0.01 in
                wait (attempts - 1)
              else User_store.wait_for_tidying store
            in
            let%lwt () = wait 500 in
            check bool (name what) false (Hashtbl.mem objects (public_key cid)) ;
            Lwt.return_unit
          in
          (* s3 doesn't take it at first *)
          let%lwt () = upload () in
          let%lwt () = public_create "one" [cid] in
          let%lwt () = upload () in
          let failures = ref 2 in
          (problem :=
             fun request _ ->
               if request = "put" && !failures > 0 then (
                 decr failures ; Some (Fails Before) )
               else None ) ;
          let%lwt () = public_delete "one" in
          let%lwt () = gone_from_cdn "moved after failures" in
          (problem := fun _ _ -> None) ;
          let%lwt () = has_blob (name "moved after failures") store text true in
          let%lwt () = is_hidden (name "moved after failures") db store cid in
          let%lwt () = public_create "one" [cid] in
          let%lwt () = public_delete "one" in
          let%lwt () = User_store.wait_for_tidying store in
          let%lwt () = has_blob (name "used after failures") store text false in
          (* s3 is slow for a moment, while the app uploads more for the new record.
             that's another try each time *)
          let%lwt () = upload () in
          let%lwt () = public_create "one" [cid] in
          let%lwt () = upload () in
          let%lwt () = User_store.wait_for_tidying store in
          (problem :=
             fun request _ ->
               if request = "get" then Some (Is_refused Before) else None ) ;
          let%lwt () = public_delete "one" in
          let%lwt () =
            Lwt_list.iter_s
              (fun i ->
                let other = Printf.sprintf "other %d" i in
                let%lwt _ =
                  User_store.put_blob store (cid_of other) "text/plain"
                    (Bytes.of_string other)
                in
                User_store.wait_for_tidying store )
              (List.init 5 Fun.id)
          in
          (problem := fun _ _ -> None) ;
          let%lwt () = public_create "two" [cid] in
          let%lwt () = User_store.wait_for_tidying store in
          let%lwt () = has_blob (name "s3 was slow") store text true in
          let%lwt () = public_delete "two" in
          let%lwt () = User_store.wait_for_tidying store in
          let%lwt () =
            has_blob (name "s3 was slow, deleted") store text false
          in
          (* or doesn't take it for a while. then it's deleted *)
          let max_time = !User_store.max_failed_move_time in
          User_store.max_failed_move_time := 0 ;
          let%lwt () = upload () in
          let%lwt () = public_create "one" [cid] in
          let%lwt () = upload () in
          (problem :=
             fun request _ ->
               if request = "put" then Some (Is_refused Before) else None ) ;
          let%lwt () = public_delete "one" in
          let%lwt () = gone_from_cdn "can't be moved" in
          (problem := fun _ _ -> None) ;
          let%lwt () = has_blob (name "can't be moved") store text false in
          let%lwt () = settle store in
          let%lwt () = check_files (name "can't be moved") store in
          (* unless a record uses it meanwhile *)
          let%lwt () = upload () in
          let%lwt () = public_create "one" [cid] in
          let%lwt () = upload () in
          let%lwt () = upload () in
          let calls = ref 0 in
          (problem :=
             fun request _ ->
               if request = "put" then Some (Is_refused Before) else None ) ;
          (* before and after each request *)
          (delay :=
             fun request ->
               if request <> "put" then Lwt.return_unit
               else (
                 incr calls ;
                 if !calls = 5 then public_create "two" [cid]
                 else Lwt.return_unit ) ) ;
          let%lwt () = public_delete "one" in
          let rec wait attempts =
            if attempts > 0 && !calls < 6 then
              let%lwt () = Lwt_unix.sleep 0.01 in
              wait (attempts - 1)
            else User_store.wait_for_tidying store
          in
          let%lwt () = wait 500 in
          (problem := fun _ _ -> None) ;
          (delay := fun _ -> Lwt.return_unit) ;
          let%lwt () = has_blob (name "used meanwhile") store text true in
          let%lwt () = public_delete "two" in
          let%lwt () = User_store.wait_for_tidying store in
          let%lwt () =
            has_blob (name "an upload is still left") store text true
          in
          let%lwt () =
            is_hidden (name "an upload is still left") db store cid
          in
          (* or if it has moved meanwhile *)
          let%lwt () = User_store.forget_dropped_upload store cid in
          let%lwt () = has_blob (name "moved meanwhile") store text true in
          (* uploads that were never used stay, also if their file is somewhere it
             shouldn't be *)
          let never_used = "never used" in
          let never_used_cid = cid_of never_used in
          let%lwt _ =
            User_store.put_blob store never_used_cid "text/plain"
              (Bytes.of_string never_used)
          in
          let%lwt () = User_store.wait_for_tidying store in
          let where = "WHERE cid = '" ^ Cid.to_string never_used_cid ^ "'" in
          let%lwt keys = query store.db ("SELECT s3_key FROM blobs " ^ where) in
          List.iter (Hashtbl.remove objects) keys ;
          Hashtbl.replace objects (public_key never_used_cid) never_used ;
          let%lwt () =
            execute store.db
              ("UPDATE blobs SET storage = 's3', s3_key = NULL " ^ where)
          in
          (problem :=
             fun request _ ->
               if request = "put" then Some (Is_refused Before) else None ) ;
          User_store.tidy_blobs ~all:true store ;
          let%lwt () = Lwt_unix.sleep 0.1 in
          let%lwt () = User_store.wait_for_tidying store in
          (problem := fun _ _ -> None) ;
          let%lwt () = has_blob (name never_used) store never_used true in
          let%lwt () = User_store.delete_blob store never_used_cid in
          User_store.max_failed_move_time := max_time ;
          let%lwt () = User_store.delete_blob store cid in
          let%lwt () = settle store in
          check_files (name "deleted by an admin again") store
      in
      (* the server is restarted *)
      let%lwt () = post_and_delete () in
      let%lwt store = restart () in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt () = has_blob (name "after a restart") store text true in
      let%lwt () = is_hidden (name "after a restart") db store cid in
      (* and before that, s3 didn't answer when the file had to be hidden *)
      let%lwt () = public_create "one" [cid] in
      let%lwt () = upload ~store () in
      let%lwt () = User_store.wait_for_tidying store in
      (* only once *)
      User_store.tidy_retry_delay := 1000. ;
      (problem :=
         fun name _ -> if name = "put" then Some (Fails Before) else None ) ;
      let%lwt () = public_delete "one" in
      let%lwt () = User_store.wait_for_tidying store in
      (problem := fun _ _ -> None) ;
      let%lwt store = restart () in
      User_store.tidy_retry_delay := 0.01 ;
      let rec wait attempts =
        if attempts > 0 && Hashtbl.mem objects (public_key cid) then
          let%lwt () = Lwt_unix.sleep 0.01 in
          wait (attempts - 1)
        else User_store.wait_for_tidying store
      in
      let%lwt () = wait 500 in
      let%lwt () = has_blob (name "s3 is back") store text true in
      let%lwt () = is_hidden (name "s3 is back") db store cid in
      let%lwt () =
        execute store.db
          (Printf.sprintf "UPDATE new_upload SET uploaded_at = uploaded_at - %d"
             (7 * day) )
      in
      let%lwt store = restart () in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt () = has_blob (name "a week later") store text false in
      (* what s3 didn't answer for has to wait *)
      let%lwt () = settle store in
      check_files (name "at the end") store )

(* many at once. with a cdn, the first ones are hidden before all of them are *)
let test_many_dropped =
  with_each_storage (fun storage _ store _ ->
      let texts = List.init 9 (Printf.sprintf "picture %d") in
      let rkey text = "r" ^ Str.last_chars text 1 in
      let%lwt () =
        Lwt_list.iter_s
          (fun text ->
            let%lwt _ = upload store text in
            let%lwt () = public_create (rkey text) [cid_of text] in
            upload store text >|= ignore )
          texts
      in
      let%lwt () = User_store.wait_for_tidying store in
      let still_public () =
        List.filter
          (fun text -> Hashtbl.mem objects (public_key (cid_of text)))
          texts
        |> List.length
      in
      let seen = ref [] in
      (problem :=
         fun request _ ->
           if request = "put" then seen := still_public () :: !seen ;
           None ) ;
      let%lwt repo = Repository.load did in
      let%lwt _ =
        Repository.apply_writes repo
          (List.map
             (fun text : Repository.repo_write ->
               Delete
                 { type'= Repository.Write_op.delete
                 ; collection
                 ; rkey= rkey text
                 ; swap_record= None } )
             texts )
          None
      in
      let%lwt () = User_store.wait_for_tidying store in
      (problem := fun _ _ -> None) ;
      let name what = storage ^ ": " ^ what in
      if Blob_store.has_cdn () then (
        check int (name "moved") 9 (List.length !seen) ;
        check int (name "public while the first ones move") 9 (List.nth !seen 8) ;
        check bool
          (name "the first ones are hidden while the next ones move")
          true
          (List.nth !seen 4 <= 5) ) ;
      check int (name "none are public") 0 (still_public ()) ;
      let%lwt () =
        Lwt_list.iter_s (fun text -> has_blob (name text) store text true) texts
      in
      (* and deleted a few at a time *)
      User_store.upload_batch := 2 ;
      let%lwt () = make_older store (7 * day) in
      User_store.upload_batch := 1000 ;
      let%lwt () =
        Lwt_list.iter_s
          (fun text ->
            has_blob (name (text ^ ", a week later")) store text false )
          texts
      in
      let%lwt () = settle store in
      check_files (name "at the end") store )

(* while an account is moving here, its files are for the records that it had already *)
let test_uploaded_for_move =
  with_each_storage (fun storage db store _ ->
      let text = "picture" in
      let cid = cid_of text in
      let bytes = Bytes.of_string text in
      let%lwt () = public_create "one" [cid] in
      let%lwt () = Data_store.deactivate_actor did db in
      let%lwt _ = upload store text in
      let%lwt () = Data_store.activate_actor did db in
      let%lwt _ =
        User_store.put_blob ~is_new_upload:false store cid "text/plain" bytes
      in
      let%lwt () = public_delete "one" in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt () = has_blob (storage ^ ": deleted") store text false in
      check_files (storage ^ ": deleted") store )

(* compares what's kept with a much simpler model *)
let test_random_posts =
  with_each_storage (fun storage _ store restart ->
      let random = Random.State.make [|23|] in
      let int = Random.State.int random in
      let store = ref store in
      let texts = ["a"; "b"; "c"; "d"] in
      (* for each text whether it's here, the uploads that weren't used yet, and whether
         it's only here because of them *)
      let here = Hashtbl.create 4
      and uploads = Hashtbl.create 4
      and dropped = Hashtbl.create 4 in
      let count text =
        Option.value (Hashtbl.find_opt uploads text) ~default:0
      in
      (* what each record uses *)
      let records : (string * string, string list) Hashtbl.t =
        Hashtbl.create 16
      in
      let is_used text =
        Hashtbl.fold
          (fun _ texts used -> used || List.mem text texts)
          records false
      in
      let expire () =
        List.iter
          (fun text ->
            if Hashtbl.mem dropped text then Hashtbl.remove here text ;
            Hashtbl.remove dropped text ;
            Hashtbl.remove uploads text )
          texts
      in
      let get path = Option.value (Hashtbl.find_opt records path) ~default:[] in
      (* uploads are used up by how many more times the records use a text afterwards *)
      let change place changes =
        let paths = List.map (fun (rkey, _) -> (place, rkey)) changes in
        let before = List.concat_map get paths in
        List.iter
          (fun (rkey, texts) ->
            match texts with
            | Some texts ->
                Hashtbl.replace records (place, rkey) texts
            | None ->
                Hashtbl.remove records (place, rkey) )
          changes ;
        let after = List.concat_map get paths in
        let times text texts = List.length (List.filter (( = ) text) texts) in
        List.iter
          (fun text ->
            let more = times text after - times text before in
            if more > 0 then (
              Hashtbl.replace uploads text (max 0 (count text - more)) ;
              Hashtbl.remove dropped text ) )
          texts ;
        before
      in
      let release texts =
        List.iter
          (fun text ->
            if not (is_used text) then
              if count text > 0 then Hashtbl.replace dropped text ()
              else Hashtbl.remove here text )
          texts
      in
      let write place changes =
        let cids = List.map cid_of in
        let exists rkey = Hashtbl.mem records (place, rkey) in
        if place = "public" then
          let writes =
            List.map
              (fun (rkey, texts) : Repository.repo_write ->
                match texts with
                | Some texts when exists rkey ->
                    Update
                      { type'= Repository.Write_op.update
                      ; collection
                      ; rkey
                      ; value= value (cids texts)
                      ; swap_record= None }
                | Some texts ->
                    Create
                      { type'= Repository.Write_op.create
                      ; collection
                      ; rkey= Some rkey
                      ; value= value (cids texts) }
                | None ->
                    Delete
                      { type'= Repository.Write_op.delete
                      ; collection
                      ; rkey
                      ; swap_record= None } )
              changes
          in
          let%lwt repo = Repository.load did in
          Repository.apply_writes repo writes None >|= ignore
        else
          let writes =
            List.map
              (fun (rkey, texts) : Store.write ->
                match texts with
                | Some texts when exists rkey ->
                    Update {collection; rkey; value= value (cids texts)}
                | Some texts ->
                    Create {collection; rkey; value= value (cids texts)}
                | None ->
                    Delete {collection; rkey} )
              changes
          in
          Store.transact !store (fun tx -> Store.apply_writes tx space writes)
          >|= ignore
      in
      let kept_for_upload = ref 0 in
      let step n =
        let name = Printf.sprintf "%s, step %d" storage n in
        let%lwt () =
          match int 20 with
          | 0 ->
              expire () ;
              make_older !store (8 * day)
          | 1 ->
              let%lwt restarted = restart () in
              store := restarted ;
              Lwt.return_unit
          | k when k < 9 ->
              let text = List.nth texts (int 4) in
              Hashtbl.replace here text () ;
              Hashtbl.replace uploads text (count text + 1) ;
              upload !store text >|= ignore
          | _ -> (
              let place = if int 2 = 0 then "public" else "space" in
              let available = List.filter (Hashtbl.mem here) texts in
              let changes =
                List.filter_map
                  (fun rkey ->
                    let exists = Hashtbl.mem records (place, rkey) in
                    match int 5 with
                    | (0 | 1) when exists ->
                        Some (rkey, None)
                    | 2 | 3 ->
                        (* some twice *)
                        Some
                          ( rkey
                          , Some
                              (List.concat_map
                                 (fun text ->
                                   match int 6 with
                                   | 0 ->
                                       [text]
                                   | 1 ->
                                       [text; text]
                                   | _ ->
                                       [] )
                                 available ) )
                    | _ ->
                        None )
                  ["1"; "2"; "3"]
              in
              match changes with
              | [] ->
                  Lwt.return_unit
              | _ ->
                  let%lwt () = write place changes in
                  release (change place changes) ;
                  Lwt.return_unit )
        in
        let%lwt () = User_store.wait_for_tidying !store in
        kept_for_upload := !kept_for_upload + Hashtbl.length dropped ;
        let%lwt () =
          Lwt_list.iter_s
            (fun text -> has_blob name !store text (Hashtbl.mem here text))
            texts
        in
        if Hashtbl.length dropped = 0 then check_files name !store
        else Lwt.return_unit
      in
      let%lwt () = Lwt_list.iter_s step (List.init 300 Fun.id) in
      check bool "some were only kept for an upload" true (!kept_for_upload > 20) ;
      Lwt.return_unit )

(* another process that's deleting something can't be stopped by our locks *)
let test_claimed_files =
  with_store (fun _ store _ ->
      use_s3 () ;
      let%lwt cid = upload store "hello" in
      let now = Util.Time.now_ms () in
      let claim ?(cid = cid) storage claimed_until =
        execute store.db
          (Printf.sprintf
             "INSERT INTO unused_file (cid, storage, s3_key, delete_after, \
              claimed_until, attempts) VALUES ('%s', '%s', '', %d, %d, 1)"
             (Cid.to_string cid) storage (claimed_until + 1000) claimed_until )
      in
      let%lwt () = claim "s3" (now + 60_000) in
      let%lwt () = public_create "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt first = storage_of store cid in
      check bool "can't move there yet" true (is_private first) ;
      check bool "nothing was written there" false
        (Hashtbl.mem objects (public_key cid)) ;
      let%lwt _ = upload store "hello" in
      let%lwt current = storage_of store cid in
      check bool "uploads don't have to wait" true (is_private current) ;
      (* the other process stopped before it was done *)
      let%lwt () =
        execute store.db
          "UPDATE unused_file SET claimed_until = 1 WHERE claimed_until > 0"
      in
      let%lwt () = settle store in
      let%lwt current = storage_of store cid in
      check storage "moved" (Some S3) current ;
      let%lwt () = check_files "moved" store in
      (* the clock was wrong when it was claimed. anything signed back then is
         refused by s3 *)
      let%lwt () = space_create store "a" [cid] in
      let%lwt () = public_delete "a" in
      let%lwt () = settle store in
      let%lwt () = claim "s3" (now + (2 * User_store.claim_duration)) in
      let%lwt () = public_create "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt current = storage_of store cid in
      check storage "moved despite the claim" (Some S3) current ;
      let%lwt () = space_delete store "a" in
      let%lwt () = settle store in
      let%lwt () = check_files "moved despite the claim" store in
      let old = cid_of "old" in
      Hashtbl.replace objects (public_key old) "old" ;
      let%lwt () = claim ~cid:old "s3" (now + (365 * Util.Time.day)) in
      let%lwt () = claim "s3" (now + (365 * Util.Time.day)) in
      User_store.tidy_blobs store ;
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt late =
        query store.db
          (Printf.sprintf "SELECT cid FROM unused_file WHERE delete_after > %d"
             (now + (2 * Util.Time.hour)) )
      in
      check (list string) "doesn't wait for a year" [] late ;
      let%lwt () = settle store in
      let%lwt () = check_files "after the clock was wrong" store in
      (* a file that's deleted between writing it and saving its row *)
      let other = cid_of "other" in
      let attempts = ref 0 in
      (problem :=
         fun name _ ->
           if name = "put" then incr attempts ;
           None ) ;
      (delay :=
         fun _ ->
           if !attempts = 1 then
             execute store.db
               (Printf.sprintf
                  "UPDATE unused_file SET claimed_until = 5 WHERE cid = '%s'"
                  (Cid.to_string other) )
           else Lwt.return_unit ) ;
      let%lwt _ = upload store "other" in
      check int "written again" 2 !attempts ;
      (* also if s3 said that it didn't delete it *)
      attempts := 0 ;
      let slow = cid_of "slow upload" in
      (problem :=
         fun name _ ->
           if name = "put" then incr attempts ;
           if name = "delete" then Some (Is_refused After) else None ) ;
      (delay :=
         fun name ->
           if name = "put" && !attempts = 1 && Hashtbl.length objects > 0 then
             let%lwt () =
               execute store.db
                 (Printf.sprintf
                    "UPDATE unused_file SET delete_after = 0 WHERE cid = '%s'"
                    (Cid.to_string slow) )
             in
             User_store.delete_unused_files store ~is_backup:false >|= ignore
           else Lwt.return_unit ) ;
      let%lwt _ = upload store "slow upload" in
      check int "written again after a refusal" 2 !attempts ;
      (delay := fun _ -> Lwt.return_unit) ;
      (problem := fun _ _ -> None) ;
      let%lwt () = settle store in
      let%lwt () = check_files "written again" store in
      (* local files are deleted all at once *)
      use_s3 ~upload:false ~cdn:false () ;
      let local = cid_of "local" in
      let%lwt () = claim ~cid:local "local" (now + 60_000) in
      let%lwt _ = upload store "local" in
      let%lwt () =
        User_store.delete_claimed_file store ~is_backup:false
          ~claimed_until:(now + 60_000) (local, "local", "")
      in
      let%lwt () = check_files "a claim that isn't valid anymore" store in
      (* it took so long that another process is deleting the file now *)
      let slow = cid_of "slow" in
      let has_file () = List.mem (Cid.to_string slow) (local_files ()) in
      let%lwt () = put_local slow "slow" in
      let%lwt () = claim ~cid:slow "local" (now + 60_000) in
      let delete claimed_until =
        User_store.delete_claimed_file store ~is_backup:false ~claimed_until
          (slow, "local", "")
      in
      let%lwt () = delete (now + 30_000) in
      check bool "someone else's claim" true (has_file ()) ;
      let%lwt () = delete (now + 60_000) in
      check bool "its own claim" false (has_file ()) ;
      use_s3 () ;
      (problem :=
         fun name _ ->
           if name = "delete" then Some (Is_refused Before) else None ) ;
      let theirs = now + User_store.claim_duration in
      let%lwt () = claim ~cid:slow "s3" theirs in
      let refused claimed_until =
        let%lwt () =
          User_store.delete_claimed_file store ~is_backup:false ~claimed_until
            (slow, "s3", "")
        in
        query store.db
          (Printf.sprintf
             "SELECT CAST(claimed_until > %d AS TEXT) FROM unused_file WHERE \
              cid = '%s'"
             now (Cid.to_string slow) )
      in
      let%lwt claims = refused (theirs - 1000) in
      check (list string) "someone else's claim stays" ["1"] claims ;
      let%lwt claims = refused theirs in
      check (list string) "its own claim ends" ["0"] claims ;
      (problem := fun _ _ -> None) ;
      let%lwt () = settle store in
      use_s3 ~upload:false ~cdn:false () ;
      check_files "deleted once" store )

let test_temp_files =
  with_store (fun _ store _ ->
      use_s3 ~upload:false ~cdn:false () ;
      let%lwt _ = upload store "hello" in
      let add name =
        Out_channel.with_open_bin (Filename.concat blobs_dir name) (fun oc ->
            Out_channel.output_string oc "hel" )
      in
      add ".blob-old.tmp" ;
      add "something-else" ;
      User_store.tidy_blobs ~all:true store ;
      let%lwt () = User_store.wait_for_tidying store in
      check (list string) "only the unfinished file is deleted"
        (List.sort String.compare
           ["something-else"; Cid.to_string (cid_of "hello")] )
        (List.sort String.compare (local_files ())) ;
      Lwt.return_unit )

let test_always_readable =
  with_store (fun _ store _ ->
      use_s3 () ;
      (delay := fun _ -> Lwt_unix.sleep (Random.float 0.001)) ;
      let%lwt cid = upload store "hello" in
      let%lwt () = space_create store "a" [cid] in
      let is_done = ref false in
      let reads = ref 0 in
      let rec read () =
        if !is_done then Lwt.return_unit
        else
          let%lwt blob = User_store.get_blob store cid in
          check bool "readable" true (blob <> None) ;
          incr reads ;
          read ()
      in
      let write () =
        let%lwt () =
          Lwt_list.iter_s
            (fun i ->
              let rkey = string_of_int i in
              let%lwt () = public_create rkey [cid] in
              let%lwt () = User_store.wait_for_tidying store in
              let%lwt () = public_delete rkey in
              User_store.wait_for_tidying store )
            (List.init 30 Fun.id)
        in
        is_done := true ;
        Lwt.return_unit
      in
      let%lwt () = Lwt.join [read (); read (); read (); write ()] in
      check bool "while moving" true (!reads > 30) ;
      let%lwt () = check_files "at the end" store in
      (* it moves between looking up where the file is and reading it *)
      let has_moved = ref false in
      (delay :=
         function
         | "get" when not !has_moved ->
             has_moved := true ;
             let%lwt () = public_create "last" [cid] in
             User_store.wait_for_tidying store
         | _ ->
             Lwt.return_unit ) ;
      let%lwt blob = User_store.get_blob store cid in
      check storage "found where it is now" (Some S3)
        (Option.map
           (fun (blob : User_store.Types.blob_with_contents) -> blob.storage)
           blob ) ;
      Lwt.return_unit )

(* an account can be deleted while a file of it is being written *)
let test_deleted_account =
  let delete_during request db f =
    let deleted = ref false in
    (delay :=
       fun name ->
         if name = request && not !deleted then (
           deleted := true ;
           Api.Server.DeleteAccount.delete_account ~did db >|= ignore )
         else Lwt.return_unit ) ;
    let%lwt result = Lwt_result.catch f in
    (delay := fun _ -> Lwt.return_unit) ;
    check bool "was deleted" true !deleted ;
    Lwt.return result
  in
  let refused = function
    | Error (Errors.InvalidRequestError ("RepoNotFound", _)) ->
        ()
    | Error exn ->
        raise exn
    | Ok _ ->
        fail "should have been refused"
  in
  fun () ->
    List.iter
      (fun cdn ->
        with_store
          (fun db store _ ->
            use_s3 ~cdn () ;
            let%lwt result =
              delete_during "put" db (fun () -> upload store "new")
            in
            refused result ;
            check int "nothing is left in s3" 0 (Hashtbl.length objects) ;
            let%lwt result = Lwt_result.catch (fun () -> upload store "x") in
            refused result ;
            check int "nor is a later one" 0 (Hashtbl.length objects) ;
            Lwt.return_unit )
          () ;
        (* if it can't be deleted, the answer is still the same *)
        with_store
          (fun db store _ ->
            use_s3 ~cdn () ;
            (problem :=
               fun name _ ->
                 if name = "delete" then Some (Fails Before) else None ) ;
            let%lwt result =
              delete_during "put" db (fun () -> upload store "new")
            in
            refused result ;
            check int "if deleting it fails" 1 (Hashtbl.length objects) ;
            Lwt.return_unit )
          () )
      [true; false] ;
    with_store
      (fun db store _ ->
        let%lwt cid = upload store "moves" in
        check int "local file" 1 (List.length (local_files ())) ;
        use_s3 () ;
        let%lwt result =
          delete_during "put" db (fun () ->
              User_store.move_blob_to_s3 store cid )
        in
        check bool "wasn't moved" true (result = Ok `Not_needed) ;
        check int "nothing is left in s3" 0 (Hashtbl.length objects) ;
        check bool "or here" false (Sys.file_exists blobs_dir) ;
        Lwt.return_unit )
      ()

(* a minute after the last time *)
let read store cid =
  Hashtbl.reset User_store.places ;
  User_store.get_blob store cid
  >|= Option.map (fun (blob : User_store.Types.blob_with_contents) ->
      Bytes.to_string blob.data )

let migration =
  testable
    (Fmt.of_to_string S3.Blob_migration.to_string)
    (( = ) : S3.Blob_migration.result -> _)

let migrate store =
  Hashtbl.reset User_store.places ;
  let%lwt result = S3.Blob_migration.migrate_user ~did in
  let%lwt () = User_store.wait_for_tidying store in
  Lwt.return result

(* it used to skip some if there were more than 100, and deactivated ones *)
let test_migrate_every_account =
  with_store (fun db _ _ ->
      let count = 130 in
      let%lwt () =
        execute db
          (Printf.sprintf
             "WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
              WHERE i < %d) INSERT INTO actors (did, handle, email, \
              password_hash, signing_key, preferences, created_at, \
              deactivated_at) SELECT 'did:plc:' || i, i || '.invalid', i || \
              '@example.invalid', '', '', '{}', (i * 77) %% 131, iif(i %% 10 = \
              0, 1, NULL) FROM n"
             count )
      in
      let%lwt dids = Data_store.list_dids db in
      let dids = List.filter (( <> ) did) dids in
      check int "accounts" count (List.length dids) ;
      Lwt.finalize
        (fun () ->
          let%lwt () =
            Lwt_list.iter_s
              (fun did ->
                let%lwt store = User_store.connect ~create:true did in
                User_store.put_blob store (cid_of did) "text/plain"
                  (Bytes.of_string did)
                >|= ignore )
              dids
          in
          use_s3 () ;
          let%lwt result = S3.Blob_migration.migrate_all () in
          check migration "all of them"
            {S3.Blob_migration.nothing with migrated= count}
            result ;
          check int "their files" count (Hashtbl.length objects) ;
          Lwt.return_unit )
        (fun () ->
          Lwt_list.iter_s
            (fun did ->
              let%lwt {db; _} = User_store.connect did in
              Hashtbl.remove User_store.pool_cache did ;
              let%lwt () = Util.Sqlite.close db in
              remove_db_file (Util.Constants.user_db_filepath did) ;
              let blobs = Util.Constants.user_blobs_location did in
              if Sys.file_exists blobs then (
                Array.iter
                  (fun file -> Sys.remove (Filename.concat blobs file))
                  (Sys.readdir blobs) ;
                Sys.rmdir blobs ) ;
              Lwt.return_unit )
            dids ) )

let test_move_to_s3 =
  with_store (fun _ store _ ->
      let%lwt cids =
        Lwt_list.map_s
          (fun i -> upload store (string_of_int i))
          (List.init 120 Fun.id)
      in
      let nth = List.nth cids in
      let%lwt () = public_create "a" [nth 0; nth 1] in
      let%lwt () = space_create store "a" [nth 1; nth 2] in
      let lost = Blob_store.local_path ~did ~cid:(Cid.to_string (nth 3)) in
      Sys.remove lost ;
      use_s3 () ;
      (problem :=
         fun name _ ->
           if name = "put" && List.length !requests = 10 then Some (Fails Before)
           else None ) ;
      let%lwt result = migrate store in
      check migration "one failed and one is missing"
        {S3.Blob_migration.nothing with migrated= 118; missing= 1; errors= 1}
        result ;
      let%lwt result = migrate store in
      check migration "tried again"
        {S3.Blob_migration.nothing with migrated= 1; missing= 1}
        result ;
      let%lwt storages = Lwt_list.map_s (storage_of store) cids in
      List.iteri
        (fun i current ->
          let name = Printf.sprintf "blob %d" i in
          match i with
          | 0 | 1 ->
              check storage name (Some S3) current
          | 3 ->
              check storage name (Some Local) current
          | _ ->
              check bool name true (is_private current) )
        storages ;
      let%lwt () = User_store.delete_blob store (nth 3) in
      let%lwt () = settle store in
      check_files "at the end" store )

(* ones that aren't kept in the memory *)
let test_large_files =
  with_store (fun _ store _ ->
      let large =
        String.init 2_000_000 (fun i -> Char.chr (i * i / 7 mod 256))
      in
      let check_large name cid expected =
        let%lwt () = settle store in
        let%lwt storage = storage_of store cid in
        check string (name ^ ": where it is") expected
          ( match storage with
          | None ->
              "nowhere"
          | Some Local ->
              "local"
          | Some S3 ->
              "public"
          | Some (S3_private _) ->
              "private" ) ;
        let%lwt contents = read store cid in
        check bool (name ^ ": the same file") true (contents = Some large) ;
        let temporary dir =
          Sys.readdir dir |> Array.to_list
          |> List.filter (String.starts_with ~prefix:Blob_store.temp_prefix)
        in
        check (list string)
          (name ^ ": no temporary files")
          []
          ( temporary Util.Constants.data_dir
          @ if Sys.file_exists blobs_dir then temporary blobs_dir else [] ) ;
        check_files name store
      in
      let check_move name expected actual =
        check bool name true (actual = expected) ;
        Lwt.return_unit
      in
      let without_space f =
        Util.Temp_file.spare_space := 1 lsl 60 ;
        Lwt.finalize f (fun () ->
            Util.Temp_file.spare_space := 100 * 1024 * 1024 ;
            Lwt.return_unit )
      in
      use_s3 ~upload:false ~cdn:false () ;
      let%lwt cid = upload store large in
      let%lwt () = check_large "uploaded" cid "local" in
      let%lwt _ = upload store large in
      let%lwt () = check_large "uploaded again" cid "local" in
      use_s3 () ;
      (* that's what someone could do about it *)
      let%lwt result =
        without_space (fun () -> User_store.move_blob_to_s3 store cid)
      in
      let%lwt () = check_move "moved without space" `Moved result in
      let%lwt () = check_large "to s3" cid "private" in
      let%lwt () = public_create "a" [cid] in
      let%lwt () = check_large "made public" cid "public" in
      let%lwt () = public_delete "a" in
      let%lwt cid = upload store large in
      let%lwt () = space_create store "a" [cid] in
      let%lwt () = check_large "made private" cid "private" in
      let%lwt _ = upload store large in
      let%lwt () = check_large "uploaded again to s3" cid "private" in
      use_s3 ~upload:false ~cdn:false () ;
      let%lwt result =
        without_space (fun () -> User_store.restore_file store cid)
      in
      let%lwt () = check_move "no space" `Try_again result in
      let%lwt () = check_large "still there" cid "private" in
      let%lwt result = User_store.restore_file store cid in
      let%lwt () = check_move "enough space" `Moved result in
      let%lwt () = check_large "back" cid "local" in
      (* there's something wrong with the file *)
      use_s3 () ;
      let write_local data =
        Out_channel.with_open_bin
          (Filename.concat blobs_dir (Cid.to_string cid))
          (fun oc -> Out_channel.output_string oc data)
      in
      let count = Hashtbl.length objects in
      write_local (String.sub large 0 1_999_999) ;
      let%lwt result = User_store.move_blob_to_s3 store cid in
      let%lwt () = check_move "damaged" `Missing result in
      check int "not sent" count (Hashtbl.length objects) ;
      write_local large ;
      (* or with the copy in s3 *)
      let%lwt _ = User_store.move_blob_to_s3 store cid in
      let%lwt () = settle store in
      let key = List.hd (List.of_seq (Hashtbl.to_seq_keys objects)) in
      Hashtbl.replace objects key (String.sub large 0 1_999_999) ;
      use_s3 ~upload:false ~cdn:false () ;
      let%lwt result = User_store.restore_file store cid in
      let%lwt () = check_move "damaged" `Missing result in
      check (list string) "not copied" [] (local_files ()) ;
      Hashtbl.replace objects key large ;
      Lwt.return_unit )

let () =
  run "blob files"
    [ ( "files"
      , List.map
          (fun (name, test) -> test_case name `Quick test)
          [ ("from upload to deletion, with a cdn", test_life_with_cdn)
          ; ("from upload to deletion, without one", test_life_without_cdn)
          ; ("uploaded again", test_uploaded_again)
          ; ("posted again", test_posted_again)
          ; ("several uploads", test_several_uploads)
          ; ("not posted again", test_not_posted_again)
          ; ("many at once", test_many_dropped)
          ; ("uploaded for a move", test_uploaded_for_move)
          ; ("random posts", test_random_posts)
          ; ("files that are being deleted", test_claimed_files)
          ; ("unfinished files", test_temp_files)
          ; ("always readable", test_always_readable)
          ; ("account is deleted meanwhile", test_deleted_account)
          ; ("migrate every account", test_migrate_every_account)
          ; ("move to s3", test_move_to_s3)
          ; ("large files", test_large_files) ] ) ]
