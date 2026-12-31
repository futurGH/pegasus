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
    | Some (Fails After) ->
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

let () =
  run "blob files"
    [ ( "files"
      , List.map
          (fun (name, test) -> test_case name `Quick test)
          [ ("from upload to deletion, with a cdn", test_life_with_cdn)
          ; ("from upload to deletion, without one", test_life_without_cdn)
          ; ("uploaded again", test_uploaded_again)
          ; ("posted again", test_posted_again)
          ; ("files that are being deleted", test_claimed_files)
          ; ("always readable", test_always_readable)
          ; ("migrate every account", test_migrate_every_account)
          ; ("move to s3", test_move_to_s3)
          ] ) ]
