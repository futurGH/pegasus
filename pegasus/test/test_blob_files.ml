open Alcotest
open Pegasus
open Lwt.Infix
module Store = Space.Store

let did = "did:plc:blobfilestest"

let space : Util.Space_uri.space =
  {authority= "did:plc:someone"; space_type= "com.example.group"; skey= "a"}

(* stands in for s3 *)

exception Crashed

type moment = Before | After

let objects : (string, string) Hashtbl.t = Hashtbl.create 16

(* what goes wrong with a request, if anything *)
type problem =
  | Is_not_allowed
  | Is_refused of moment  (** After: it was done anyway *)
  | Fails of moment
  | Never_returns of moment
  | Is_late

let problem : (string -> string -> problem option) ref = ref (fun _ _ -> None)

let delay : (string -> unit Lwt.t) ref = ref (fun _ -> Lwt.return_unit)

let requests = ref []

(* what requests that never return wait for, until the server is gone *)
let hung = ref (Lwt.wait ())

(* requests that took too long, which can still do something later *)
let late : (unit -> unit) Queue.t = Queue.create ()

let request name key f =
  requests := (name, key) :: !requests ;
  let problem = !problem name key in
  let%lwt () = !delay name in
  let result =
    match problem with
    | None
    | Some (Is_refused After)
    | Some (Fails After)
    | Some (Never_returns After) ->
        Some (f ())
    | Some Is_late ->
        Queue.add (fun () -> ignore (f ())) late ;
        None
    | Some _ ->
        None
  in
  let%lwt () = !delay name in
  match (problem, result) with
  | Some (Never_returns _), _ ->
      let%lwt () = fst !hung in
      Lwt.return_error (Blob_store.No_answer "server is gone")
  | Some Is_not_allowed, _ ->
      Lwt.return_error (Blob_store.Not_allowed "forbidden")
  | Some (Is_refused _), _ ->
      Lwt.return_error (Blob_store.Refused "s3 is busy")
  | Some (Fails _ | Is_late), _ | None, None ->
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

(* copies a store's database, like backups do, or without knowing what's in it *)
let copy_db ?(is_ours = true) (store : User_store.t) =
  let%lwt path =
    query store.db "SELECT file FROM pragma_database_list WHERE name = 'main'"
  in
  let copy = Filename.temp_file "pegasus-blob-files-test" ".db" in
  let%lwt damage =
    Util.Sqlite.copy (Uri.of_string ("sqlite3://" ^ List.hd path)) ~file:copy
  in
  check (option string) "copied" None damage ;
  let%lwt () =
    if is_ours then User_store.prepare_backup copy else Lwt.return_unit
  in
  (* apple's sqlite leaves an empty one *)
  let wal = copy ^ "-wal" in
  check bool "in one file" true
    ((not (Sys.file_exists wal)) || (Unix.stat wal).st_size = 0) ;
  Lwt.return copy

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

(* for tests that delete a file which was uploaded more often than it was used *)
let upload_copy store data = upload ~is_new_upload:false store data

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

(* s3 fails for a while in every possible way *)
let test_failures =
  with_store (fun _ store _ ->
      use_s3 () ;
      let while_failing problem' name f =
        (problem :=
           fun request _ -> if request = name then Some problem' else None ) ;
        Lwt.finalize f (fun () ->
            (problem := fun _ _ -> None) ;
            Lwt.return_unit )
      in
      let settle name =
        let%lwt () = settle store in
        check_files name store
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun problem ->
            while_failing problem "put" (fun () ->
                match%lwt upload store "hello" with
                | _ ->
                    fail "upload should have failed"
                | exception Failure _ ->
                    Lwt.return_unit ) )
          [Is_refused Before; Fails Before; Fails After]
      in
      let%lwt cids = User_store.list_blobs store ~limit:10 ~cursor:"" in
      check int "not uploaded" 0 (List.length cids) ;
      let%lwt () = pass_time store in
      let%lwt () = settle "after failed uploads" in
      let%lwt cid = upload store "hello" in
      let%lwt () =
        Lwt_list.iteri_s
          (fun i (name, problem') ->
            let rkey = string_of_int i in
            let name' = Printf.sprintf "%s fails (%d)" name i in
            let%lwt () = space_create store rkey [cid] in
            let%lwt () =
              while_failing problem' name (fun () ->
                  let%lwt () = public_create rkey [cid] in
                  let%lwt () = User_store.wait_for_tidying store in
                  let%lwt () = Lwt_unix.sleep 0.05 in
                  (problem := fun _ _ -> None) ;
                  let%lwt blob = User_store.get_blob store cid in
                  check bool (name' ^ ", still there") true (blob <> None) ;
                  Lwt.return_unit )
            in
            let%lwt () = settle (name' ^ " on the way to public") in
            let%lwt () =
              while_failing problem' name (fun () ->
                  let%lwt () = public_delete rkey in
                  let%lwt () = User_store.wait_for_tidying store in
                  Lwt_unix.sleep 0.05 )
            in
            let%lwt () = settle (name' ^ " on the way back") in
            space_delete store rkey
            >>= fun () -> upload_copy store "hello" >|= ignore )
          [ ("put", Is_refused Before)
          ; ("put", Fails Before)
          ; ("put", Fails After)
          ; ("get", Fails Before)
          ; ("delete", Is_refused Before)
          ; ("delete", Is_refused After)
          ; ("delete", Fails Before)
          ; ("delete", Fails After) ]
      in
      (* a file that can't be deleted is tried again later and later. if s3 has said
         no, that's soon at first *)
      let%lwt () =
        Lwt_list.iter_s
          (fun (problem', expected) ->
            let%lwt _ = upload store "hello" in
            let%lwt () = space_create store "last" [cid] in
            let%lwt () =
              while_failing problem' "delete" (fun () ->
                  let minutes_left () =
                    let%lwt times =
                      query store.db
                        "SELECT CAST(delete_after AS TEXT) FROM unused_file"
                    in
                    let left =
                      int_of_string (List.hd times) - Util.Time.now_ms ()
                    in
                    Lwt.return ((left + 30_000) / Util.Time.minute)
                  in
                  let%lwt () = space_delete store "last" in
                  let%lwt () = User_store.wait_for_tidying store in
                  let%lwt first = minutes_left () in
                  let%lwt () = pass_time store in
                  let%lwt second = minutes_left () in
                  let%lwt () = pass_time store in
                  let%lwt third = minutes_left () in
                  check (list int) "minutes until the next attempt" expected
                    [first; second; third] ;
                  Lwt.return_unit )
            in
            settle "at the end" )
          [(Is_refused Before, [5; 10; 20]); (Fails Before, [125; 130; 140])]
      in
      (* files that can't be moved don't hold up the others *)
      let%lwt lost = upload store "lost" in
      let%lwt wrong = upload store "wrong" in
      let%lwt fine = upload store "fine" in
      let set cid data =
        match%lwt storage_of store cid with
        | Some (S3_private key) ->
            Option.fold data
              ~none:(Hashtbl.remove objects key)
              ~some:(Hashtbl.replace objects key) ;
            Lwt.return_unit
        | _ ->
            fail "not private"
      in
      let%lwt () = set lost None in
      let%lwt () = set wrong (Some "something else") in
      let%lwt () = public_create "last" [lost; wrong; fine] in
      let%lwt () = User_store.wait_for_tidying store in
      check bool "doesn't keep trying" false
        (Hashtbl.mem User_store.tidying did) ;
      let%lwt storages =
        Lwt_list.map_s (storage_of store) [lost; wrong; fine]
      in
      check (list bool) "only one could move" [false; false; true]
        (List.map (( = ) (Some Blob_store.S3)) storages) ;
      Lwt.return_unit )

(* stops the server in the middle of every request to s3 *)
let test_crashes =
  with_store (fun _ store restart ->
      use_s3 () ;
      let steps =
        [ (fun store cid -> upload store "hello" >|= fun _ -> ignore cid)
        ; (fun store cid -> space_create store "a" [cid])
        ; (fun _ cid -> public_create "a" [cid])
        ; (fun _ _ -> public_delete "a")
        ; (fun store _ -> space_delete store "a") ]
      in
      let cid = cid_of "hello" in
      let crash = ref (Lwt.task ()) in
      let run store =
        Lwt_list.iter_s
          (fun step ->
            let%lwt () =
              Lwt.choose
                [ (let%lwt () = step store cid in
                   User_store.wait_for_tidying store )
                ; fst !crash ]
            in
            Lwt.return_unit )
          steps
      in
      (* put, then get, put, exists, delete twice, then delete *)
      let count = 10 in
      requests := [] ;
      let%lwt () = run store in
      check int "requests" count (List.length !requests) ;
      let store = ref store in
      let%lwt () =
        Lwt_list.iter_s
          (fun (n, moment) ->
            let name =
              Printf.sprintf "crash %s request %d"
                (if moment = Before then "before" else "after")
                n
            in
            crash := Lwt.task () ;
            requests := [] ;
            (problem :=
               fun _ _ ->
                 if List.length !requests = n then (
                   Lwt.wakeup_later_exn (snd !crash) Crashed ;
                   Some (Never_returns moment) )
                 else None ) ;
            let%lwt () =
              match%lwt run !store with
              | () ->
                  failf "%s: didn't happen" name
              | exception Crashed ->
                  Lwt.return_unit
            in
            (problem := fun _ _ -> None) ;
            crash := Lwt.task () ;
            let%lwt restarted = restart () in
            store := restarted ;
            Lwt.wakeup_later (snd !hung) () ;
            hung := Lwt.wait () ;
            let%lwt () = User_store.wait_for_tidying restarted in
            (* nothing's lost, even before old files can be deleted *)
            let%lwt () =
              match%lwt storage_of restarted cid with
              | None ->
                  Lwt.return_unit
              | Some _ ->
                  let%lwt blob = User_store.get_blob restarted cid in
                  check bool (name ^ ": still there") true (blob <> None) ;
                  Lwt.return_unit
            in
            let%lwt () = settle restarted in
            let%lwt () = check_files name restarted in
            (* everything works again *)
            let%lwt () =
              Lwt_list.iter_s
                (fun f ->
                  try%lwt f ()
                  with Errors.InvalidRequestError _ -> Lwt.return_unit )
                [ (fun () -> public_delete "a")
                ; (fun () -> space_delete restarted "a") ]
            in
            let%lwt () = run restarted in
            check_files (name ^ ", afterwards") restarted )
          (List.concat
             (List.init count (fun i -> [(i + 1, Before); (i + 1, After)])) )
      in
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

(* s3 can act on a request a while after we gave up on it, when the blob could be in
   use again *)
let test_late_delete =
  with_store (fun _ store _ ->
      use_s3 () ;
      let later minutes =
        let%lwt () =
          execute store.db
            (Printf.sprintf
               "UPDATE unused_file SET delete_after = delete_after - %d, \
                claimed_until = claimed_until - %d"
               (minutes * Util.Time.minute)
               (minutes * Util.Time.minute) )
        in
        User_store.tidy_blobs store ;
        let%lwt () = Lwt_unix.sleep 0.05 in
        User_store.wait_for_tidying store
      in
      let%lwt cid = upload store "hello" in
      let%lwt () = public_create "a" [cid] in
      let%lwt () = settle store in
      (problem :=
         fun name key ->
           if name = "delete" && key = public_key cid then Some Is_late
           else None ) ;
      let%lwt () = public_delete "a" in
      let%lwt () = User_store.wait_for_tidying store in
      check int "waited for s3" 1 (Queue.length late) ;
      let%lwt _ = upload store "hello" in
      let%lwt () = public_create "b" [cid] in
      let is_readable name =
        let%lwt blob = User_store.get_blob store cid in
        check bool (name ^ ": readable") true (blob <> None) ;
        Lwt.return_unit
      in
      (* s3 refuses a request that's more than 15 minutes old, or 30 if our clock is
         wrong *)
      let%lwt () =
        Lwt_list.iter_s
          (fun name ->
            let%lwt () = later 10 in
            let%lwt current = storage_of store cid in
            check bool (name ^ ": isn't there yet") true (is_private current) ;
            is_readable name )
          ["10 minutes"; "20 minutes"; "30 minutes"]
      in
      Queue.iter (fun request -> request ()) late ;
      let%lwt () = is_readable "after the late request" in
      (problem := fun _ _ -> None) ;
      let%lwt () = settle store in
      let%lwt current = storage_of store cid in
      check storage "moved" (Some S3) current ;
      check_files "at the end" store )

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

(* another process can finish the same thing first, and there's only one public path *)
let test_same_upload_elsewhere =
  with_store (fun _ store _ ->
      use_s3 () ;
      let%lwt cid = upload store "hello" in
      let%lwt () = public_create "a" [cid] in
      let%lwt () = settle store in
      (delay :=
         function
         | "put" ->
             execute store.db "DELETE FROM unused_file WHERE s3_key = ''"
         | _ ->
             Lwt.return_unit ) ;
      requests := [] ;
      let%lwt _ =
        User_store.put_blob store cid "text/other" (Bytes.of_string "hello")
      in
      check int "written once" 1 (List.length !requests) ;
      let%lwt blob = User_store.get_blob_metadata store cid in
      check (option string) "type" (Some "text/other")
        (Option.map (fun (blob : User_store.Types.blob) -> blob.mimetype) blob) ;
      (delay := fun _ -> Lwt.return_unit) ;
      let%lwt () = settle store in
      check_files "uploaded" store )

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

let test_changes_while_moving =
  with_store (fun _ store _ ->
      use_s3 () ;
      let once_during_put f =
        let is_done = ref false in
        delay :=
          function
          | "put" when not !is_done ->
              is_done := true ;
              f ()
          | _ ->
              Lwt.return_unit
      in
      let%lwt cid = upload store "deleted" in
      once_during_put (fun () -> public_delete "a") ;
      let%lwt () = public_create "a" [cid] in
      let%lwt () = settle store in
      let%lwt current = storage_of store cid in
      check storage "a deleted blob doesn't come back" None current ;
      let%lwt () = check_files "deleted" store in
      let%lwt cid = upload store "in a space" in
      let%lwt () = space_create store "a" [cid] in
      let public_file_was_used = ref false in
      once_during_put (fun () -> public_delete "b") ;
      (problem :=
         fun name key ->
           (* only a file that was in use has to be replaced *)
           if name = "put" && key <> public_key cid then
             public_file_was_used := true ;
           None ) ;
      let%lwt () = public_create "b" [cid] in
      let%lwt () = settle store in
      let%lwt current = storage_of store cid in
      check bool "stays private" true (is_private current) ;
      check bool "wasn't public in between" false !public_file_was_used ;
      check_files "in a space" store )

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

(* everything at once, with a slow and unreliable s3 and a server that stops *)
let test_random =
  with_store (fun _ store restart ->
      use_s3 () ;
      let random = Random.State.make [|7|] in
      let int = Random.State.int random in
      let store = ref store in
      (delay :=
         fun _ ->
           if int 2 = 0 then Lwt.pause ()
           else Lwt_unix.sleep (Random.float 0.001) ) ;
      let texts = ["a"; "b"; "c"; "d"; "e"; "f"] in
      let ignore_errors f =
        try%lwt f ()
        with Errors.InvalidRequestError _ | Failure _ -> Lwt.return_unit
      in
      let step _ =
        let text = List.nth texts (int 6) in
        let cid = cid_of text in
        let rkey = string_of_int (int 4) in
        let action = int 14 in
        ignore_errors (fun () ->
            let store = !store in
            match action with
            | 0 | 1 | 2 | 3 ->
                upload store text >|= ignore
            | 4 | 5 | 6 ->
                let%lwt _ = upload store text in
                public_create rkey [cid]
            | 7 | 8 ->
                public_delete rkey
            | 9 | 10 ->
                space_create store rkey [cid]
            | 11 | 12 ->
                space_delete store rkey
            | _ ->
                User_store.delete_blob store cid )
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun round ->
            let is_reliable = round mod 3 = 0 in
            (problem :=
               fun _ _ ->
                 if is_reliable || int 6 > 0 then None
                 else
                   let moment = if int 2 = 0 then Before else After in
                   Some (if int 2 = 0 then Is_refused moment else Fails moment)
            ) ;
            let%lwt () = Lwt_list.iter_p step (List.init 40 Fun.id) in
            let%lwt () =
              if round mod 5 = 4 then (
                let%lwt restarted = restart () in
                store := restarted ;
                Lwt.return_unit )
              else Lwt.return_unit
            in
            (problem := fun _ _ -> None) ;
            let%lwt () = settle !store in
            (* an admin can delete blobs that are still used, and then there's
               nothing to check *)
            check_files (Printf.sprintf "round %d" round) !store )
          (List.init 25 Fun.id)
      in
      Lwt.return_unit )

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

let key_of = function
  | Some (Blob_store.S3_private key) ->
      key
  | _ ->
      fail "not at a private key"

(* the backup was made before the blob was used in public *)
let test_restored_before_public =
  with_store (fun db store restart ->
      use_s3 () ;
      let%lwt cid = upload store "hello" in
      let%lwt () = space_create store "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt private_key = storage_of store cid >|= key_of in
      let%lwt backup = copy_db store in
      let%lwt () = public_create "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      check bool "was moved" false (Hashtbl.mem objects private_key) ;
      let%lwt store = restart ~backup () in
      let%lwt () = settle store in
      let%lwt current = storage_of store cid >|= key_of in
      check string "the row is wrong" private_key current ;
      let check_readable name =
        let%lwt contents = read store cid in
        check (option string) name (Some "hello") contents ;
        Lwt.return_unit
      in
      let%lwt () = check_readable "found at the public path" in
      let%lwt status, _, _ = get_blob db cid in
      check int "but it's still not public" 400 status ;
      let fails names =
        problem :=
          fun name key ->
            Option.bind (List.assoc_opt name names) (fun (problem, only) ->
                if only = "" || only = key then Some problem else None )
      in
      requests := [] ;
      let%lwt () = check_readable "again" in
      check bool "without listing files" false
        (List.exists (fun (name, _) -> name = "list") !requests) ;
      fails [("get", (Is_not_allowed, private_key))] ;
      let%lwt () = check_readable "if s3 doesn't say that it's missing" in
      let%lwt () =
        Lwt_list.iter_s
          (fun failure ->
            fails [("get", (failure, private_key))] ;
            requests := [] ;
            let%lwt contents = read store cid in
            check (option string) "doesn't look for it if s3 is down" None
              contents ;
            check int "or ask more than once" 1 (List.length !requests) ;
            Lwt.return_unit )
          [Fails Before; Is_refused Before]
      in
      (problem := fun _ _ -> None) ;
      Hashtbl.replace objects (public_key cid) "something else" ;
      let%lwt contents = read store cid in
      check (option string) "it has to be the same file" None contents ;
      Hashtbl.replace objects (public_key cid) "hello" ;
      Hashtbl.reset User_store.places ;
      let%lwt () = public_create "b" [cid] in
      let%lwt () = settle store in
      let%lwt current = storage_of store cid >|= key_of in
      check string "nothing is moved before migrate-blobs" private_key current ;
      let%lwt status, _, body = get_blob db cid in
      check (pair int string) "but it's public again" (200, "hello")
        (status, body) ;
      let%lwt result = migrate store in
      check migration "restored"
        {S3.Blob_migration.nothing with restored= 1}
        result ;
      let%lwt status, _, _ = get_blob db cid in
      check int "it's on the cdn" 302 status ;
      let%lwt current = storage_of store cid in
      check storage "where it was" (Some S3) current ;
      let%lwt () = settle store in
      check_files "at the end" store )

(* the backup was made while the blob was public *)
let test_restored_before_private =
  with_store (fun db store restart ->
      use_s3 () ;
      let%lwt cid = upload store "hello" in
      let%lwt () = public_create "a" [cid] in
      let%lwt () = space_create store "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt backup = copy_db store in
      let%lwt () = public_delete "a" in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt private_key = storage_of store cid >|= key_of in
      let%lwt store = restart ~backup () in
      let%lwt () = settle store in
      let%lwt current = storage_of store cid in
      check storage "the row is wrong" (Some S3) current ;
      Hashtbl.replace objects (private_key ^ "0") "something else" ;
      let%lwt contents = read store cid in
      check (option string) "found at its private key" (Some "hello") contents ;
      Hashtbl.remove objects (private_key ^ "0") ;
      let%lwt status, _, _ = get_blob db cid in
      check int "but the cdn doesn't look for it" 302 status ;
      (problem :=
         fun name _ -> if name = "list" then Some Is_not_allowed else None ) ;
      let%lwt contents = read store cid in
      check (option string) "without being allowed to list files" None contents ;
      let%lwt result = migrate store in
      check migration "an error"
        {S3.Blob_migration.nothing with errors= 1}
        result ;
      (problem := fun _ _ -> None) ;
      let%lwt result = migrate store in
      check migration "restored"
        {S3.Blob_migration.nothing with restored= 1}
        result ;
      check (option string) "it's on the cdn" (Some "hello")
        (Hashtbl.find_opt objects (public_key cid)) ;
      check bool "the private file is gone" false
        (Hashtbl.mem objects private_key) ;
      let%lwt result = migrate store in
      check migration "nothing left to do" S3.Blob_migration.nothing result ;
      let%lwt () = public_delete "a" in
      let%lwt () = settle store in
      let%lwt current = storage_of store cid in
      check bool "private again" true (is_private current) ;
      let%lwt contents = read store cid in
      check (option string) "still there" (Some "hello") contents ;
      check_files "at the end" store )

(* the backup was made before PDS_S3_BLOBS_ENABLED was changed, and maybe
   migrate-blobs was used *)
let test_restored_from_other_storage =
  let test ~upload:to_s3 =
    with_store (fun _ store restart ->
        use_s3 ~upload:(not to_s3) () ;
        let%lwt public = upload store "public" in
        let%lwt unused = upload store "unused" in
        let%lwt () = public_create "a" [public] in
        let%lwt () = space_create store "a" [public] in
        let%lwt () = User_store.wait_for_tidying store in
        let%lwt backup = copy_db store in
        use_s3 ~upload:to_s3 () ;
        let%lwt () =
          if to_s3 then
            let%lwt _ = User_store.move_blob_to_s3 store public in
            User_store.move_blob_to_s3 store unused >|= ignore
          else public_delete "a"
        in
        let%lwt () = settle store in
        let%lwt now = storage_of store public in
        check storage "was moved" (Some (if to_s3 then S3 else Local)) now ;
        let%lwt store = restart ~backup () in
        let%lwt () = settle store in
        let%lwt old = storage_of store public in
        check storage "the row is wrong"
          (Some (if to_s3 then Local else S3))
          old ;
        let%lwt contents = read store public in
        check (option string) "found" (Some "public") contents ;
        let%lwt contents = read store unused in
        check (option string) "found too" (Some "unused") contents ;
        Lwt.return_unit )
  in
  fun () -> test ~upload:true () ; test ~upload:false ()

(* what the backup thinks is an unfinished upload was finished afterwards *)
let test_restored_unused_files =
  let test ~is_public =
    with_store (fun _ store restart ->
        use_s3 () ;
        let%lwt cid = upload store "hello" in
        let%lwt () = space_create store "a" [cid] in
        let%lwt () =
          if is_public then Lwt.return_unit else public_create "a" [cid]
        in
        let%lwt () = User_store.wait_for_tidying store in
        let%lwt before = storage_of store cid in
        let go, start = Lwt.wait () in
        (delay := fun name -> if name = "put" then go else Lwt.return_unit) ;
        let%lwt () =
          if is_public then public_create "a" [cid] else public_delete "a"
        in
        let rec wait_for_put () =
          if List.exists (fun (name, _) -> name = "put") !requests then
            Lwt.return_unit
          else
            let%lwt () = Lwt.pause () in
            wait_for_put ()
        in
        requests := [] ;
        let%lwt () = wait_for_put () in
        let%lwt backup = copy_db ~is_ours:false store in
        Lwt.wakeup_later start () ;
        let%lwt () = User_store.wait_for_tidying store in
        let%lwt after = storage_of store cid in
        check bool "was moved" true (before <> after) ;
        let key =
          match after with Some (S3_private key) -> key | _ -> public_key cid
        in
        check (list string) "to there" [key]
          (List.of_seq (Hashtbl.to_seq_keys objects)) ;
        (* nothing can be written, so it can't be moved to where it should be *)
        (problem :=
           fun name _ -> if name = "put" then Some (Fails Before) else None ) ;
        let%lwt store = restart ~backup () in
        let%lwt unused = query store.db "SELECT s3_key FROM unused_file" in
        check int "would be deleted" 1 (List.length unused) ;
        let check_kept name =
          let%lwt () =
            Lwt_list.iter_s (fun () -> pass_time store) (List.init 5 ignore)
          in
          check bool name true (Hashtbl.mem objects key) ;
          let%lwt claimed =
            query store.db
              "SELECT s3_key FROM unused_file WHERE claimed_until > 1"
          in
          check int
            (name ^ ", so it's tried again soon")
            0 (List.length claimed) ;
          let%lwt contents = read store cid in
          check (option string) name (Some "hello") contents ;
          Lwt.return_unit
        in
        let%lwt () = check_kept "but nothing else has it" in
        (problem :=
           fun name _ ->
             match name with
             | "put" | "exists" ->
                 Some (Fails Before)
             | _ ->
                 None ) ;
        let%lwt () = check_kept "or that's not known" in
        (problem :=
           fun name _ ->
             match name with
             | "put" ->
                 Some (Fails Before)
             | "exists" ->
                 Some Is_not_allowed
             | _ ->
                 None ) ;
        let%lwt () = check_kept "or s3 doesn't say" in
        (problem := fun _ _ -> None) ;
        (* now its row has the right place, but there's still no file there *)
        let%lwt () =
          if is_public then Lwt.return_unit else public_create "b" [cid]
        in
        let%lwt () = settle store in
        let%lwt () = settle store in
        let%lwt current = storage_of store cid in
        check storage "where it should be" (Some S3) current ;
        check_files "at the end" store )
  in
  fun () -> test ~is_public:true () ; test ~is_public:false ()

(* someone starts a backup next to the server, with the same bucket *)
let test_backup_next_to_server =
  with_store (fun _ store restart ->
      use_s3 () ;
      let%lwt cid = upload store "hello" in
      let%lwt () = public_create "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      (problem :=
         fun name _ ->
           if name = "delete" then Some (Is_refused Before) else None ) ;
      let%lwt () = public_delete "a" in
      let%lwt () = User_store.wait_for_tidying store in
      let go, start = Lwt.wait () in
      (delay := fun name -> if name = "put" then go else Lwt.return_unit) ;
      let uploaded = upload store "new" in
      let%lwt () =
        let rec wait () =
          let%lwt files = query store.db "SELECT cid FROM unused_file" in
          if List.length files < 2 then Lwt.pause () >>= wait
          else Lwt.return_unit
        in
        wait ()
      in
      let local = cid_of "local" in
      let%lwt () =
        execute store.db
          (Printf.sprintf
             "INSERT INTO unused_file (cid, storage, s3_key, delete_after) \
              VALUES ('%s', 'local', '', 5)"
             (Cid.to_string local) )
      in
      let%lwt backup = copy_db store in
      (* now the server uses both files *)
      (problem := fun _ _ -> None) ;
      Lwt.wakeup_later start () ;
      let%lwt new_cid = uploaded in
      let%lwt _ = upload store "hello" in
      let%lwt () = public_create "b" [cid] in
      let%lwt () = space_create store "b" [new_cid] in
      let%lwt () = settle store in
      let%lwt () = check_files "before" store in
      check int "two files" 2 (Hashtbl.length objects) ;
      (* the file is there before the server starts, which tidies right away *)
      let%lwt () = put_local local "local" in
      let%lwt copy = restart ~backup () in
      let%lwt unused =
        query copy.db "SELECT cid FROM unused_file WHERE storage = 's3'"
      in
      check int "it has both as unused" 2 (List.length unused) ;
      let%lwt () =
        Lwt_list.iter_s (fun () -> settle copy) (List.init 5 ignore)
      in
      check int "but doesn't delete them" 2 (Hashtbl.length objects) ;
      check (list string) "only local files" [] (local_files ()) ;
      start_using store ;
      let%lwt () = settle store in
      let%lwt () = check_files "after" store in
      start_using copy ;
      let%lwt _ = upload copy "hello" in
      let%lwt () = public_create "c" [cid] in
      let%lwt () = settle copy in
      let%lwt () = public_delete "c" in
      let%lwt () = settle copy in
      check int "not even its own files" 3 (Hashtbl.length objects) ;
      (* this one has to wait longer, for a reason that's still true *)
      let%lwt () =
        execute copy.db
          (Printf.sprintf
             "INSERT INTO unused_file (cid, storage, s3_key, delete_after) \
              VALUES ('%s', 'local', '', %d)"
             (Cid.to_string local)
             (Util.Time.now_ms () + Util.Time.hour) )
      in
      let%lwt () = put_local local "local" in
      let%lwt result = migrate copy in
      check migration "no blobs" S3.Blob_migration.nothing result ;
      check (list string) "not deleted yet"
        [Cid.to_string local]
        (local_files ()) ;
      let%lwt () = settle copy in
      let%lwt () = check_files "once it's the only server" copy in
      let%lwt backup = copy_db copy in
      let%lwt copy = restart ~backup () in
      let%lwt is_backup = User_store.is_backup copy in
      check bool "without files in s3, it's just a copy" false is_backup ;
      Lwt.return_unit )

(* like that, but some blobs were about to move when the backup was made *)
let test_backup_before_moves =
  with_store (fun db store restart ->
      use_s3 () ;
      let%lwt to_public = upload store "to public" in
      let%lwt () = space_create store "a" [to_public] in
      let%lwt to_private = upload store "to private" in
      let%lwt () = space_create store "b" [to_private] in
      let%lwt () = public_create "b" [to_private] in
      let%lwt () = settle store in
      (problem :=
         fun name _ -> if name = "put" then Some (Is_refused Before) else None
      ) ;
      let%lwt () = public_create "a" [to_public] in
      let%lwt () = public_delete "b" in
      let%lwt () = User_store.wait_for_tidying store in
      (* its old local file is still there, and now it's the only one *)
      let%lwt () =
        execute store.db
          (Printf.sprintf
             "INSERT INTO unused_file (cid, storage, s3_key, delete_after) \
              VALUES ('%s', 'local', '', 5)"
             (Cid.to_string to_public) )
      in
      let%lwt backup = copy_db store in
      let%lwt () = execute store.db "DELETE FROM unused_file" in
      (problem := fun _ _ -> None) ;
      let%lwt () = settle store in
      (* the server uses them the other way around now *)
      let%lwt () = public_delete "a" in
      let%lwt () = public_create "b" [to_private] in
      let%lwt () = settle store in
      let%lwt () = check_files "before" store in
      let%lwt new_key = storage_of store to_public >|= key_of in
      let files () =
        Hashtbl.to_seq_keys objects |> List.of_seq |> List.sort String.compare
      in
      let before = files () in
      let%lwt copy = restart ~backup () in
      let%lwt () = put_local to_public "to public" in
      requests := [] ;
      let%lwt () =
        Lwt_list.iter_s (fun () -> pass_time copy) (List.init 5 ignore)
      in
      check (list string) "nothing is changed" before (files ()) ;
      check bool "or written" false
        (List.exists
           (fun (name, _) -> name = "put" || name = "delete")
           !requests ) ;
      check (list string) "the only file isn't deleted"
        [Cid.to_string to_public]
        (local_files ()) ;
      let%lwt is_backup = User_store.is_backup copy in
      check bool "it has a mark" true is_backup ;
      let%lwt contents = read copy to_private in
      check (option string) "it can be read" (Some "to private") contents ;
      let%lwt result = migrate copy in
      check migration "one is somewhere else"
        {S3.Blob_migration.nothing with restored= 1}
        result ;
      let%lwt is_backup = User_store.is_backup copy in
      check bool "the mark is gone" false is_backup ;
      let%lwt status, _, _ = get_blob db to_public in
      check int "public" 302 status ;
      let%lwt () = settle copy in
      (* it was written after the backup, so nothing knows about it *)
      Hashtbl.remove objects new_key ;
      check_files "once it's the only server" copy )

(* restored after PDS_S3_BLOBS_ENABLED was turned off. there are still blobs in s3 *)
let test_migrate_without_uploads =
  with_store (fun _ store restart ->
      use_s3 () ;
      let%lwt moved = upload store "moved" in
      let%lwt () = space_create store "a" [moved] in
      let%lwt fine = upload store "fine" in
      let%lwt () = public_create "b" [fine] in
      let%lwt () = settle store in
      (problem :=
         fun name _ ->
           if name = "delete" then Some (Is_refused Before) else None ) ;
      let%lwt _ = upload store "deleted" in
      let%lwt () = User_store.delete_blob store (cid_of "deleted") in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt backup = copy_db store in
      (problem := fun _ _ -> None) ;
      let%lwt () = public_create "a" [moved] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt store = restart ~backup () in
      use_s3 ~upload:false ~cdn:false () ;
      let%lwt local = upload store "local" in
      let%lwt () = settle store in
      check int "nothing is deleted" 3 (Hashtbl.length objects) ;
      let%lwt result = migrate store in
      check migration "found"
        {S3.Blob_migration.nothing with restored= 1}
        result ;
      let%lwt () = settle store in
      let%lwt () = check_files "after" store in
      let%lwt current = storage_of store local in
      check storage "local ones stay" (Some Local) current ;
      let%lwt current = storage_of store fine in
      check storage "so do the ones in s3" (Some S3) current ;
      Blob_store.config := {!Blob_store.config with s3= None} ;
      let%lwt result = migrate store in
      check migration "needs s3"
        {S3.Blob_migration.nothing with errors= 1}
        result ;
      use_s3 ~upload:false ~cdn:false () ;
      Lwt.return_unit )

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

(* the blob was made public after the backup, so the cdn still has it *)
let test_restored_with_public_file =
  with_store (fun _ store restart ->
      use_s3 () ;
      let%lwt cid = upload store "hello" in
      let%lwt () = space_create store "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt private_key = storage_of store cid >|= key_of in
      let%lwt backup = copy_db store in
      let%lwt () = public_create "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt store = restart ~backup () in
      let%lwt () = settle store in
      let public = Hashtbl.mem objects in
      check bool "it's still public" true (public (public_key cid)) ;
      let%lwt result = migrate store in
      check migration "found"
        {S3.Blob_migration.nothing with restored= 1}
        result ;
      let%lwt () = settle store in
      check bool "not public anymore" false (public (public_key cid)) ;
      let%lwt () = check_files "restored" store in
      (* this time, it's also where the row says *)
      let%lwt key = storage_of store cid >|= key_of in
      check bool "somewhere else" true (key <> private_key) ;
      Hashtbl.replace objects (public_key cid) "hello" ;
      (problem :=
         fun name file ->
           if name = "exists" && file = public_key cid then Some (Fails Before)
           else None ) ;
      let%lwt result = migrate store in
      check migration "an error"
        {S3.Blob_migration.nothing with errors= 1}
        result ;
      (problem := fun _ _ -> None) ;
      let%lwt result = migrate store in
      check migration "nothing to restore" S3.Blob_migration.nothing result ;
      let%lwt () = settle store in
      check bool "only private" false (public (public_key cid)) ;
      check_files "at the end" store )

let test_checking_files =
  with_store (fun _ store _ ->
      use_s3 () ;
      let%lwt cid = upload store "hello" in
      let%lwt () = space_create store "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      Hashtbl.reset objects ;
      Hashtbl.replace objects (public_key cid) "hello" ;
      (problem :=
         fun name file ->
           if name = "get" && file = public_key cid then Some (Is_refused Before)
           else None ) ;
      let%lwt result = migrate store in
      check migration "not missing, it's just not known"
        {S3.Blob_migration.nothing with errors= 1}
        result ;
      (* how s3 says that they're missing if listing files isn't allowed *)
      (problem :=
         fun name file ->
           match name with
           | "list" ->
               Some Is_not_allowed
           | ("get" | "exists") when not (Hashtbl.mem objects file) ->
               Some Is_not_allowed
           | _ ->
               None ) ;
      Hashtbl.reset User_store.places ;
      let%lwt result = migrate store in
      check migration "found"
        {S3.Blob_migration.nothing with restored= 1}
        result ;
      (problem := fun _ _ -> None) ;
      let%lwt () = settle store in
      let%lwt () = check_files "restored" store in
      (* the server moves it right before it's checked *)
      let checked = ref 0 in
      (delay :=
         fun name ->
           if name = "exists" then incr checked ;
           if name = "exists" && !checked = 1 then
             let%lwt () = public_create "a" [cid] in
             User_store.wait_for_tidying store
           else Lwt.return_unit ) ;
      let%lwt result = migrate store in
      (delay := fun _ -> Lwt.return_unit) ;
      check bool "checked again" true (!checked > 1) ;
      check migration "it was fine" S3.Blob_migration.nothing result ;
      let%lwt current = storage_of store cid in
      check storage "it's public now" (Some S3) current ;
      let%lwt result = User_store.discard_public_file store cid in
      check bool "that's known" true (Result.is_ok result) ;
      let%lwt unused = query store.db "SELECT s3_key FROM unused_file" in
      check (list string) "so it's not discarded" [] unused ;
      let%lwt () = settle store in
      check_files "at the end" store )

(* anyone can ask for a public blob, however often they like *)
let test_missing_file =
  with_store (fun db store _ ->
      use_s3 ~cdn:false () ;
      let%lwt cid = upload store "hello" in
      let%lwt () = public_create "a" [cid] in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt key = storage_of store cid >|= key_of in
      Hashtbl.reset objects ;
      Hashtbl.reset User_store.places ;
      let count f =
        requests := [] ;
        let%lwt () = f () in
        let count name =
          List.length (List.filter (fun (n, _) -> n = name) !requests)
        in
        Lwt.return (count "get", count "list")
      in
      let ask ?(expected = 500) () =
        let%lwt status, _, _ = get_blob db cid in
        check int "status" expected status ;
        Lwt.return_unit
      in
      let requests = pair int int in
      let%lwt first =
        count (fun () -> Lwt_list.iter_p ask (List.init 50 ignore))
      in
      check requests "looks for it once" (51, 1) first ;
      let%lwt later =
        count (fun () -> Lwt_list.iter_s ask (List.init 50 ignore))
      in
      check requests "and not again" (50, 0) later ;
      Hashtbl.replace objects key "hello" ;
      let%lwt () = ask ~expected:200 () in
      Hashtbl.reset objects ;
      (* uploading it again always works *)
      let%lwt _ = upload store "hello" in
      let%lwt () = ask ~expected:200 () in
      let other_key = key ^ "0" in
      Hashtbl.reset objects ;
      Hashtbl.replace objects other_key "hello" ;
      Hashtbl.reset User_store.places ;
      let ask = ask ~expected:200 in
      let%lwt found =
        count (fun () -> Lwt_list.iter_p ask (List.init 50 ignore))
      in
      check requests "found once" (101, 1) found ;
      (* what it remembers is only about this account's file, and the place where it
         should have been *)
      let find ?(did = did) storage =
        let blob : User_store.Types.blob = {cid; mimetype= "a/b"; storage} in
        match%lwt User_store.find_file {store with did} blob (Ok None) with
        | Ok file ->
            read_file (Option.map fst file) >|= Option.map Bytes.to_string
        | Error e ->
            Lwt.fail_with (Blob_store.error_to_string e)
      in
      let%lwt here = find (S3_private key) in
      check (option string) "this account has it" (Some "hello") here ;
      let%lwt other = find ~did:"did:plc:other" (S3_private key) in
      check (option string) "another one doesn't" None other ;
      Hashtbl.reset objects ;
      Hashtbl.replace objects key "hello" ;
      let%lwt moved = find (S3_private other_key) in
      check (option string) "found where it was before" (Some "hello") moved ;
      Hashtbl.reset User_store.places ;
      User_store.place_lifetime := 0.01 ;
      let%lwt () = ask () in
      let%lwt () = Lwt_unix.sleep 0.05 in
      User_store.place_lifetime := 60. ;
      check int "looks again after a minute" 0
        (Hashtbl.length User_store.places) ;
      Lwt.return_unit )

(* the client is told, instead of getting a part of it *)
let test_unreadable_file =
  with_store (fun db store _ ->
      let%lwt cid = upload store "hello" in
      let%lwt () = public_create "a" [cid] in
      let check_status name expected =
        let%lwt status, _, body = get_blob db cid in
        check int name expected status ;
        if status = 200 then check string (name ^ ": all of it") "hello" body ;
        Lwt.return_unit
      in
      let%lwt () = check_status "a file" 200 in
      let path = Blob_store.local_path ~did ~cid:(Cid.to_string cid) in
      Sys.remove path ;
      Unix.mkdir path 0o755 ;
      let%lwt () = check_status "a folder" 500 in
      Unix.rmdir path ;
      let%lwt () = check_status "no file" 500 in
      use_s3 ~cdn:false () ;
      let%lwt _ = upload store "hello" in
      let%lwt () = check_status "a file in s3" 200 in
      is_cut_off := true ;
      let%lwt () = check_status "s3 doesn't send it" 500 in
      is_cut_off := false ;
      let%lwt () = check_status "and later it does" 200 in
      (* or takes too long for a file that should be moved *)
      let is_closed = ref false in
      let%lwt result =
        User_store.check_contents cid ~timeout:0.05
          { size= max_int
          ; read=
              (fun () ->
                let%lwt () = Lwt_unix.sleep 0.001 in
                Lwt.return_some "a" )
          ; close=
              (fun () ->
                is_closed := true ;
                Lwt.return_unit ) }
      in
      check bool "stops" true (Result.is_error result) ;
      check bool "closed" true !is_closed ;
      Lwt.return_unit )

(* a version from before s3_key was used for a while, without s3. it leaves the s3_key
   of blobs that are uploaded again *)
let test_older_version =
  with_store (fun db store _ ->
      use_s3 () ;
      let%lwt cid = upload store "hello" in
      let%lwt () = execute store.db "UPDATE blobs SET storage = 'local'" in
      let%lwt () = put_local cid "hello" in
      let%lwt () = public_create "a" [cid] in
      let%lwt status, _, body = get_blob db cid in
      check (pair int string) "can be fetched" (200, "hello") (status, body) ;
      (* an upload that was stopped *)
      let%lwt () =
        execute store.db
          (Printf.sprintf
             "INSERT INTO unused_file (cid, storage, s3_key, delete_after) \
              VALUES ('%s', 'local', '', 5)"
             (Cid.to_string cid) )
      in
      User_store.tidy_blobs ~all:true store ;
      let%lwt () = User_store.wait_for_tidying store in
      check (list string) "isn't deleted" [Cid.to_string cid] (local_files ()) ;
      let%lwt unused = query store.db "SELECT cid FROM unused_file" in
      check (list string) "it's used" [] unused ;
      let%lwt result = migrate store in
      check migration "migrated"
        {S3.Blob_migration.nothing with migrated= 1}
        result ;
      let%lwt status, _, _ = get_blob db cid in
      check int "it's on the cdn" 302 status ;
      let%lwt () =
        execute store.db "UPDATE blobs SET storage = 'local', s3_key = 'a'"
      in
      let%lwt () = put_local cid "hello" in
      let%lwt _ = upload_copy store "hello" in
      let%lwt () =
        execute store.db "UPDATE blobs SET storage = 'local', s3_key = 'a'"
      in
      let%lwt () = public_delete "a" in
      let%lwt () = User_store.wait_for_tidying store in
      let%lwt current = storage_of store cid in
      check storage "deleted" None current ;
      check (list string) "with its file" [] (local_files ()) ;
      Lwt.return_unit )

let test_random_restores =
  with_store (fun _ store restart ->
      use_s3 () ;
      let random = Random.State.make [|11|] in
      let int = Random.State.int random in
      let store = ref store in
      (delay :=
         fun _ -> if int 2 = 0 then Lwt.pause () else Lwt_unix.sleep 0.0005 ) ;
      let texts = ["a"; "b"; "c"; "d"; "e"; "f"] in
      let step _ =
        let text = List.nth texts (int 6) in
        let cid = cid_of text and rkey = string_of_int (int 4) in
        let action = int 10 in
        let store = !store in
        try%lwt
          match action with
          | 0 | 1 ->
              upload store text >|= ignore
          | 2 | 3 ->
              let%lwt _ = upload store text in
              public_create rkey [cid]
          | 4 | 5 ->
              public_delete rkey
          | 6 | 7 ->
              let%lwt _ = upload store text in
              space_create store rkey [cid]
          | _ ->
              space_delete store rkey
        with Errors.InvalidRequestError _ | Failure _ -> Lwt.return_unit
      in
      let steps n = Lwt_list.iter_p step (List.init n Fun.id) in
      let set_problems () =
        problem :=
          fun _ _ ->
            if int 3 > 0 then None
            else
              let moment = if int 2 = 0 then Before else After in
              Some (if int 2 = 0 then Is_refused moment else Fails moment)
      in
      let restored = ref 0 in
      Lwt_list.iter_s
        (fun round ->
          let name = Printf.sprintf "round %d" round in
          set_problems () ;
          let%lwt () = steps 15 in
          let is_ours = int 2 = 0 in
          let%lwt backup, () = Lwt.both (copy_db ~is_ours !store) (steps 5) in
          let%lwt () = steps 10 in
          (problem := fun _ _ -> None) ;
          let%lwt () = settle !store in
          let kept = List.of_seq (Hashtbl.to_seq_values objects) in
          set_problems () ;
          let%lwt new_store = restart ~backup () in
          store := new_store ;
          (* for the ones that are only here because they were uploaded again *)
          let%lwt () = pass_time new_store in
          let%lwt cids =
            User_store.list_blobs new_store ~limit:1000 ~cursor:""
          in
          let expected =
            List.filter
              (fun text -> List.exists (Cid.equal (cid_of text)) cids)
              kept
          in
          restored := !restored + List.length expected ;
          let check_all name =
            let problem_before = !problem in
            (problem := fun _ _ -> None) ;
            let%lwt () =
              Lwt_list.iter_s
                (fun text ->
                  let%lwt contents = read new_store (cid_of text) in
                  check (option string) name (Some text) contents ;
                  Lwt.return_unit )
                expected
            in
            problem := problem_before ;
            Lwt.return_unit
          in
          let%lwt () = check_all (name ^ ", restored") in
          let%lwt () =
            Lwt_list.iter_s
              (fun _ ->
                let%lwt () = pass_time new_store in
                check_all (name ^ ", with failures") )
              (List.init 5 Fun.id)
          in
          (problem := fun _ _ -> None) ;
          let%lwt () = settle new_store in
          let%lwt () = check_all (name ^ ", settled") in
          let%lwt {migrated; errors; _} = migrate new_store in
          check bool (name ^ ", migrated") true (migrated = 0 && errors = 0) ;
          let%lwt () = settle new_store in
          let%lwt () = check_all (name ^ ", migrated") in
          let%lwt () =
            Lwt_list.iter_s
              (fun cid ->
                let%lwt usage = User_store.get_blob_usage new_store cid in
                let blob = Option.get usage.blob in
                let%lwt file =
                  User_store.fetch_file new_store blob
                  >|= Result.get_ok >>= read_file
                in
                let is_expected =
                  List.exists (fun text -> Cid.equal (cid_of text) cid) expected
                in
                check bool (name ^ ", in its place") is_expected (file <> None) ;
                if is_expected && usage.is_public then
                  check storage (name ^ ", public") (Some S3) (Some blob.storage) ;
                if not usage.is_public then
                  check bool (name ^ ", not public")
                    (blob.storage = S3 && is_expected)
                    (Hashtbl.mem objects (public_key cid)) ;
                Lwt.return_unit )
              cids
          in
          (* blobs that were deleted since are really gone *)
          Lwt_list.iter_s
            (fun cid ->
              match%lwt read new_store cid with
              | Some _ ->
                  Lwt.return_unit
              | None ->
                  let%lwt () = User_store.delete_blob new_store cid in
                  let text =
                    List.find (fun text -> Cid.equal (cid_of text) cid) texts
                  in
                  upload new_store text >|= ignore )
            cids )
        (List.init 40 Fun.id)
      >|= fun () -> check bool "restored many" true (!restored > 40) )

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

(* the admin page doesn't read files to know how large they are, and only asks about the
   ones that it shows *)
let test_admin_page =
  with_store (fun db store _ ->
      let load ?(cursor = "") () =
        requests := [] ;
        let%lwt blobs, next =
          Api.Admin_.Blobs.list_all_blobs ~limit:2 ~cursor db
        in
        Lwt.return
          ( List.map
              (fun (blob : Frontend.AdminBlobsPage.blob) ->
                (blob.cid, blob.storage, blob.size) )
              blobs
          , next
          , List.map fst !requests )
      in
      let page =
        triple
          (list (triple string string string))
          (option string) (list string)
      in
      let%lwt local = upload store (String.make 1536 'a') in
      use_s3 () ;
      let%lwt large = upload store (String.make 2_621_440 'a') in
      let%lwt empty = upload store "" in
      let blobs =
        List.sort
          (fun (a, _, _) (b, _, _) -> Cid.compare a b)
          [ (local, "local", "1.5 KB")
          ; (large, "s3", "2.5 MB")
          ; (empty, "s3", "0 B") ]
      in
      let expected first count =
        List.filteri (fun i _ -> first <= i && i < first + count) blobs
        |> List.map (fun (cid, storage, size) ->
            (Cid.to_string cid, storage, size) )
      in
      let sizes blobs =
        List.filter (fun (_, storage, _) -> storage = "s3") blobs
        |> List.map (fun _ -> "size")
      in
      let first = expected 0 2 and last = expected 2 1 in
      let cursor =
        let cid, _, _ = List.nth first 1 in
        did ^ ":" ^ cid
      in
      let%lwt actual = load () in
      check page "first page" (first, Some cursor, sizes first) actual ;
      let%lwt actual = load ~cursor () in
      check page "last page" (last, None, sizes last) actual ;
      (* it's still shown if its size isn't known *)
      Hashtbl.reset objects ;
      Blob_store.delete_local ~did ~cid:local ;
      let unknown = List.map (fun (cid, storage, _) -> (cid, storage, "0 B")) in
      let%lwt actual = load () in
      check page "missing" (unknown first, Some cursor, sizes first) actual ;
      (problem := fun _ _ -> Some (Fails Before)) ;
      let%lwt actual = load () in
      check page "s3 is down" (unknown first, Some cursor, sizes first) actual ;
      (problem := fun _ _ -> None) ;
      Lwt.return_unit )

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

(* pages contain the avatars of everyone who's signed in *)
let test_avatars =
  with_store (fun _ store _ ->
      let set_avatar cid =
        let%lwt repo = Repository.load did in
        let value : Mist.Lex.repo_record =
          Mist.Lex.repo_record_of_yojson
            (`Assoc
               [ ("$type", `String "app.bsky.actor.profile")
               ; ( "avatar"
                 , `Assoc
                     [ ("$type", `String "blob")
                     ; ("ref", Cid.to_yojson cid)
                     ; ("mimeType", `String "image/png")
                     ; ("size", `Int 1) ] ) ] )
          |> Result.get_ok
        in
        let collection = "app.bsky.actor.profile" in
        let%lwt current = User_store.get_record store (collection ^ "/self") in
        let write : Repository.repo_write =
          if current = None then
            Create
              { type'= Repository.Write_op.create
              ; collection
              ; rkey= Some "self"
              ; value }
          else
            Update
              { type'= Repository.Write_op.update
              ; collection
              ; rkey= "self"
              ; value
              ; swap_record= None }
        in
        Repository.apply_writes repo [write] None >|= ignore
      in
      let check_avatar name ~mimetype ~size is_shown =
        let data = Bytes.make size 'a' in
        let%lwt cid =
          User_store.put_blob store (Cid.create Raw data) mimetype data
        in
        let%lwt () = set_avatar cid in
        let%lwt avatar = Session.find_avatar did in
        check bool name true
          ( avatar
          =
          if is_shown then Some (Util.Html.make_data_uri ~mimetype ~data)
          else None ) ;
        Lwt.return_unit
      in
      let check_all () =
        let%lwt () = check_avatar "image" ~mimetype:"image/png" ~size:10 true in
        let%lwt () =
          check_avatar "largest" ~mimetype:"image/png" ~size:1_000_000 true
        in
        let%lwt () =
          check_avatar "too large" ~mimetype:"image/png" ~size:1_000_001 false
        in
        check_avatar "not an image" ~mimetype:"video/mp4" ~size:11 false
      in
      let%lwt () = check_all () in
      use_s3 () ; check_all () )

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
          ; ("failures", test_failures)
          ; ("crashes", test_crashes)
          ; ("files that are being deleted", test_claimed_files)
          ; ("late delete", test_late_delete)
          ; ("unfinished files", test_temp_files)
          ; ("uploaded elsewhere", test_same_upload_elsewhere)
          ; ("always readable", test_always_readable)
          ; ("changes while moving", test_changes_while_moving)
          ; ("account is deleted meanwhile", test_deleted_account)
          ; ("random", test_random)
          ; ("restored from before it was public", test_restored_before_public)
          ; ("restored from before it was private", test_restored_before_private)
          ; ( "restored from before other settings"
            , test_restored_from_other_storage )
          ; ("restored with unfinished uploads", test_restored_unused_files)
          ; ("restored with a public file", test_restored_with_public_file)
          ; ("backup next to the server", test_backup_next_to_server)
          ; ("backup from before moves", test_backup_before_moves)
          ; ("migrate without uploads", test_migrate_without_uploads)
          ; ("migrate every account", test_migrate_every_account)
          ; ("checking files", test_checking_files)
          ; ("missing file", test_missing_file)
          ; ("unreadable file", test_unreadable_file)
          ; ("after an older version", test_older_version)
          ; ("random, with restores", test_random_restores)
          ; ("move to s3", test_move_to_s3)
          ; ("large files", test_large_files)
          ; ("admin page", test_admin_page)
          ; ("avatars", test_avatars) ] ) ]
