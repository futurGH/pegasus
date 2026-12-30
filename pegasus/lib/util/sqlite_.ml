type pool =
  { uri: Uri.t
  ; connections: (Caqti_lwt.connection, Caqti_error.t) Caqti_lwt_unix.Pool.t
  ; closable: Closable.t
  ; on_unusable: exn -> exn }

(* for databases that stay open once they've been used *)
let always_open = Closable.create_group ()

(* turns a caqti error into an exception *)
let caqti_result_exn = function
  | Ok x ->
      Ok x
  | Error caqti_err ->
      Error (Caqti_error.Exn caqti_err)

let _init_connection (module Db : Rapper_helper.CONNECTION) :
    (unit, Caqti_error.t) Lwt_result.t =
  let open Lwt_result.Syntax in
  let open Caqti_request.Infix in
  let open Caqti_type in
  (* first, because the next one can already have to wait for other connections *)
  let* _ =
    Db.find (((unit ->! int) ~oneshot:true) "PRAGMA busy_timeout=5000") ()
  in
  let* _ =
    Db.find (((unit ->! string) ~oneshot:true) "PRAGMA journal_mode=WAL") ()
  in
  let* _ =
    Db.exec (((unit ->. unit) ~oneshot:true) "PRAGMA foreign_keys=ON") ()
  in
  let* _ =
    Db.exec (((unit ->. unit) ~oneshot:true) "PRAGMA synchronous=NORMAL") ()
  in
  Lwt.return_ok ()

(* makes sure that what [f] commits survives a power cut, which synchronous=NORMAL
   doesn't *)
let commit_to_disk (module Db : Rapper_helper.CONNECTION) f =
  let set_synchronous mode =
    let open Caqti_request.Infix in
    let open Caqti_type in
    Db.exec (((unit ->. unit) ~oneshot:true) ("PRAGMA synchronous=" ^ mode)) ()
  in
  let open Lwt_result.Syntax in
  let* () = set_synchronous "FULL" in
  let%lwt result = f (module Db : Rapper_helper.CONNECTION) in
  let* () = set_synchronous "NORMAL" in
  Lwt.return result

(* creates an sqlite pool. it opens the database when it's used, and [group] decides
   when it's closed again, so it can be opened many times. whenever that fails, or it
   turns out to be damaged, whoever needed it gets the exception that [on_unusable] makes
   from the original one *)
let connect ?(group = always_open) ?(on_unusable = Fun.id) ?(create = false)
    ?(write = true) db_uri : pool Lwt.t =
  let uri =
    Uri.add_query_params' db_uri
      [("create", string_of_bool create); ("write", string_of_bool write)]
  in
  let pool_config = Caqti_pool_config.create ~max_size:16 ~max_idle_size:4 () in
  (* otherwise it uses a new connection from time to time. an export that's going on
     would then fail if the account has been deleted *)
  let pool_config =
    if write then pool_config
    else Caqti_pool_config.(set max_use_count None pool_config)
  in
  (* the pool wouldn't close a connection that it can't use *)
  let init_or_close conn =
    let module C = (val conn : Caqti_lwt.CONNECTION) in
    match%lwt _init_connection conn with
    | Ok () ->
        Lwt.return_ok ()
    | Error e ->
        let%lwt () = C.disconnect () in
        Lwt.return_error e
  in
  match
    Caqti_lwt_unix.connect_pool ~pool_config ~post_connect:init_or_close uri
  with
  | Ok connections ->
      let close () = Caqti_lwt_unix.Pool.drain connections in
      Lwt.return
        { uri= db_uri
        ; connections
        ; closable= Closable.create group ~close
        ; on_unusable }
  | Error e ->
      raise (Caqti_error.Exn e)

(* closes it for good, once everyone who's using it is done. see Closable.end_ *)
let close ?because pool : unit Lwt.t = Closable.end_ ?because pool.closable

let is_open pool = Closable.is_open pool.closable

let with_connection db_uri f =
  match%lwt
    Caqti_lwt_unix.with_connection db_uri (fun conn ->
        match%lwt _init_connection conn with
        | Ok () ->
            f conn
        | Error e ->
            Lwt.return_error e )
  with
  | Ok result ->
      Lwt.return result
  | Error e ->
      raise (Caqti_error.Exn e)

(* a read-only connection that isn't shared with anything else, and what closes it.
   nothing can be using it by then *)
let open_connection db_uri : (Caqti_lwt.connection * (unit -> unit Lwt.t)) Lwt.t
    =
  let uri = Uri.add_query_params' db_uri [("write", "false")] in
  match%lwt Caqti_lwt_unix.connect uri with
  | Error e ->
      raise (Caqti_error.Exn e)
  | Ok conn -> (
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      match%lwt _init_connection conn with
      | Ok () ->
          Lwt.return (conn, C.disconnect)
      | Error e ->
          let%lwt () = C.disconnect () in
          raise (Caqti_error.Exn e) )

(* the file that a database is in. caqti decodes the path like this too *)
let file_of_uri db_uri = Uri.pct_decode (Uri.path db_uri)

let uri_of_file file =
  Uri.make ~scheme:"sqlite3" ~path:(Uri.pct_encode ~component:`Path file) ()

(* sqlite deletes its temporary files as soon as it has opened them. /tmp can be a part of
   the memory, and imports check how much space there is here *)
let () =
  if Sys.getenv_opt "SQLITE_TMPDIR" = None then
    Unix.putenv "SQLITE_TMPDIR" Constants.data_dir

(* a database in a temporary file, for what could be too large for the memory. it's gone
   once [f] is done *)
let with_temporary (f : Caqti_lwt.connection -> 'a Lwt.t) : 'a Lwt.t =
  let run conn =
    let open Lwt_result.Syntax in
    let module C = (val conn : Caqti_lwt.CONNECTION) in
    let open Caqti_request.Infix in
    let open Caqti_type in
    (* it's never committed, or every change would have to be written right away. what was
       there before a transaction goes into the journal, which is nothing here *)
    let* _ =
      C.find ((unit ->! string) ~oneshot:true "PRAGMA journal_mode=MEMORY") ()
    in
    let* () = C.start () in
    Lwt.finalize
      (fun () -> Lwt.map Result.ok (f conn))
      (fun () ->
        (* gives the space back. after an error, caqti can't close the database until the
           next garbage collection *)
        Lwt.map ignore (C.rollback ()) )
  in
  match%lwt
    Caqti_lwt_unix.with_connection (Uri.make ~scheme:"sqlite3" ()) run
  with
  | Ok result ->
      Lwt.return result
  | Error e ->
      raise (Caqti_error.Exn e)

(* gives [f] an sqlite handle, and closes it afterwards. nothing is changed about the
   database's settings.

   caqti closes the handle because Sqlite3.db_close can crash the whole process: if the
   handle isn't used after it, the garbage collector can close it a second time *)
let with_handle ~create db_uri (f : Sqlite3.db -> 'a Lwt.t) : 'a Lwt.t =
  let uri =
    Uri.add_query_params' db_uri
      [("create", string_of_bool create); ("write", "true")]
  in
  match%lwt
    Caqti_lwt_unix.with_connection uri (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        match C.driver_connection with
        | Some (Caqti_driver_sqlite3.Driver_connection db) ->
            Lwt.map Result.ok (f db)
        | _ ->
            failwith "not an sqlite database" )
  with
  | Ok result ->
      Lwt.return result
  | Error e ->
      raise (Caqti_error.Exn e)

(* what went wrong with a database, for people. exceptions about something else have
   none. Printexc would show the whole query as well *)
let explain_error exn : string option =
  let explain : Caqti_error.msg -> string option = function
    | Caqti_driver_sqlite3.Error_msg {errcode= BUSY | LOCKED; _} ->
        Some "another program is keeping the database locked"
    | Caqti_driver_sqlite3.Error_msg {errcode; errmsg; _} ->
        Some
          ( "the database can't be used: "
          ^ Option.value errmsg ~default:(Sqlite3.Rc.to_string errcode) )
    | _ ->
        None
  in
  match exn with
  | Caqti_error.Exn
      ( `Request_failed {msg; _}
      | `Response_failed {msg; _}
      | `Post_connect (`Request_failed {msg; _} | `Response_failed {msg; _}) )
    ->
      explain msg
  | Caqti_error.Exn (`Connect_failed {msg; _} | `Connect_rejected {msg; _}) ->
      explain msg
  | _ ->
      None

(* whether it failed because the database is damaged, or from a newer version, so that
   it'd fail again *)
let is_unusable exn =
  let is_unusable : Caqti_error.msg -> bool = function
    | Caqti_driver_sqlite3.Error_msg {errcode= CORRUPT | NOTADB; _} ->
        true
    (* there's no code if it already fails to prepare the query *)
    | Caqti_error.Msg msg ->
        List.exists
          (fun reason -> Re.execp (Re.compile (Re.str reason)) msg)
          [ "file is not a database"
          ; "malformed"
          ; "unsupported file format"
          ; "no such table"
          ; "no such column" ]
    | _ ->
        false
  in
  match exn with
  | Caqti_error.Exn (`Decode_rejected _) ->
      true
  | Caqti_error.Exn
      ( `Request_failed {msg; _}
      | `Response_failed {msg; _}
      | `Post_connect (`Request_failed {msg; _} | `Response_failed {msg; _})
      | `Connect_failed {msg; _}
      | `Connect_rejected {msg; _} ) ->
      is_unusable msg
  | _ ->
      false

(* gives [f] an sqlite handle for a copy of a database that nothing is using, which it
   can only read from. if there's a -wal file with changes next to it, sqlite leaves
   a -shm file there too. it doesn't matter, and removing it would harm a database that
   is being used after all.

   caqti has no option for that, so this has to close the handle itself. to keep the
   garbage collector away from it until that's done, it's used once more afterwards *)
let with_copy file (f : Sqlite3.db -> 'a) : 'a =
  (* sqlite follows links before it looks for the -wal file *)
  let file = Unix.realpath file in
  (* keeps sqlite from putting new files next to it, but also from reading the -wal
     file *)
  let immutable =
    match Unix.stat (file ^ "-wal") with
    | {st_size; _} ->
        st_size = 0
    | exception Unix.Unix_error _ ->
        true
  in
  let uri =
    Printf.sprintf "file:%s?immutable=%d"
      (Uri.pct_encode ~component:`Path file)
      (Bool.to_int immutable)
  in
  let db = Sqlite3.db_open ~mode:`READONLY ~uri:true uri in
  Fun.protect
    ~finally:(fun () ->
      ignore (Sqlite3.db_close db) ;
      ignore (Sys.opaque_identity db) )
    (fun () -> f db)

(* the first problem that sqlite finds in a database, if it's damaged *)
let find_damage db : string option =
  let answer = ref "no answer" in
  match
    Sqlite3.exec_not_null_no_headers db "PRAGMA integrity_check(1)"
      ~cb:(fun row -> answer := row.(0) )
  with
  | OK when !answer = "ok" ->
      None
  | OK ->
      (* the first line can be a heading *)
      Some
        ( String.split_on_char '\n' !answer
        |> List.filter (fun line -> not (String.starts_with ~prefix:"***" line))
        |> String.concat ", " )
  | CORRUPT | NOTADB ->
      Some (Sqlite3.errmsg db)
  | _ ->
      (* something else is wrong, like a full disk *)
      failwith (Sqlite3.errmsg db)

(* writes a complete copy of a database to [file], as it was at one point in time.
   the database can be in use while this runs. returns the first problem that sqlite
   finds in the copy, if it's damaged.

   nothing else should read a database's files. the .db file doesn't have the
   changes that are still in the -wal file, and closing it drops the locks that
   sqlite has on it. another process can then delete the -wal file while it's
   still being written to *)
let copy db_uri ~file : string option Lwt.t =
  with_handle ~create:false db_uri (fun source ->
      with_handle ~create:true (uri_of_file file) (fun target ->
          Lwt_preemptive.detach
            (fun () ->
              Sqlite3.busy_timeout source 5000 ;
              (* or it doesn't read files that are shorter than they should be. this
                 has no effect if sqlite is in defensive mode, like the one in macos *)
              ( match Sqlite3.exec source "PRAGMA writable_schema=ON" with
              | OK ->
                  ()
              | _ ->
                  failwith (Sqlite3.errmsg source) ) ;
              (* copies page by page, so damage in a few of them doesn't stop it like
                 VACUUM INTO *)
              let backup =
                Sqlite3.Backup.init ~dst:target ~dst_name:"main" ~src:source
                  ~src_name:"main"
              in
              let result = Sqlite3.Backup.step backup (-1) in
              (* finish reads the handle while the garbage collector can be running in
                 another thread. it would crash if that moves or frees the handle, but
                 handles don't move after a minor collection *)
              Gc.minor () ;
              ignore (Sqlite3.Backup.finish backup) ;
              ignore (Sys.opaque_identity backup) ;
              if result <> DONE then failwith (Sqlite3.errmsg target) ;
              find_damage target )
            () ) )

(* whether a database is a backup that nothing was done about yet. sqlite has a number in
   every database that's only for whoever uses it, so this works with all of them, also with
   those that aren't up to date. see space/restored.ml *)

let is_from_backup (module Db : Rapper_helper.CONNECTION) =
  let open Caqti_request.Infix in
  let open Caqti_type in
  Db.find ((unit ->! int) ~oneshot:true "PRAGMA user_version") ()
  |> Lwt_result.map (( <> ) 0)

let set_from_backup (module Db : Rapper_helper.CONNECTION) value =
  let open Caqti_request.Infix in
  let open Caqti_type in
  Db.exec
    ((unit ->. unit) ~oneshot:true
       (Printf.sprintf "PRAGMA user_version = %d" (Bool.to_int value)) )
    ()

let next_priority = ref 1e15

let use_pool ?(timeout = 60.0) ?on_unusable (pool : pool)
    (f : Caqti_lwt.connection -> ('a, Caqti_error.t) Lwt_result.t) : 'a Lwt.t =
  (* those who wait get their turn in the order they came in. with the same
     priority they'd have no order *)
  let priority = !next_priority in
  next_priority := priority -. 1. ;
  (* the pool doesn't support cancellation, so a caller that gives up still waits
     for its turn, but then does nothing with it *)
  let gave_up = ref false in
  let is_open = ref false in
  let f conn =
    is_open := true ;
    if !gave_up then Lwt.fail Lwt.Canceled else f conn
  in
  let failed e =
    let exn = Caqti_error.Exn e in
    if !is_open && not (is_unusable exn) then raise exn
    else raise (Option.value on_unusable ~default:pool.on_unusable exn)
  in
  let use () =
    if !gave_up then Lwt.fail Lwt.Canceled
    else
      match%lwt Caqti_lwt_unix.Pool.use ~priority f pool.connections with
      | Ok result ->
          Lwt.return result
      | Error e ->
          failed e
      | exception Sqlite3.Error msg when not !is_open ->
          (* says which database it is *)
          failed
            (Caqti_error.connect_failed ~uri:pool.uri (Caqti_error.Msg msg))
  in
  try%lwt
    Lwt_unix.with_timeout timeout (fun () ->
        Lwt.no_cancel (Closable.use pool.closable use) )
  with exn ->
    gave_up := true ;
    Lwt.reraise exn

(* the database is open until [f] is done, without keeping others from using it *)
let keep_open pool (f : unit -> 'a Lwt.t) : 'a Lwt.t =
  Closable.use pool.closable (fun () ->
      let%lwt () =
        if Caqti_lwt_unix.Pool.size pool.connections > 0 then Lwt.return_unit
        else use_pool pool (fun _ -> Lwt.return_ok ())
      in
      f () )

(* the first rows of a query, for as long as [f] returns true for each of them. the rows
   after that aren't read, however many there are *)
let take_while (module Db : Rapper_helper.CONNECTION) query parameters
    ~(f : 'row -> bool) : ('row list, Caqti_error.t) Lwt_result.t =
  let exception Enough in
  let rows = ref [] in
  let add row () =
    if f row then rows := row :: !rows else raise_notrace Enough
  in
  let%lwt result =
    try%lwt Db.fold query add parameters () with Enough -> Lwt.return_ok ()
  in
  Lwt.return (Result.map (fun () -> List.rev !rows) result)

(* a transaction that reads before it writes should be [immediate]. sqlite fails
   it at once if another connection is writing by then, rather than waiting *)
let transact ?(immediate = false) conn fn : ('a, 'e) Lwt_result.t =
  let module C = (val conn : Caqti_lwt.CONNECTION) in
  let start () =
    if immediate then
      C.exec
        Caqti_request.Infix.(
          Caqti_type.(unit ->. unit) ~oneshot:true "BEGIN IMMEDIATE" )
        ()
    else C.start ()
  in
  (* sqlite rolls back by itself after some errors, like a full disk, which makes
     this fail. the first error is the one that says what went wrong *)
  let rollback e =
    let%lwt _ = C.rollback () in
    Lwt.return_error e
  in
  match%lwt start () with
  | Ok () -> (
    try%lwt
      match%lwt fn () with
      | Ok result -> (
        match%lwt C.commit () with
        | Ok () ->
            Lwt.return_ok result
        | Error e ->
            rollback e )
      | Error e ->
          rollback e
    with
    | Caqti_error.Exn e ->
        rollback e
    | e ->
        rollback
          (Caqti_error.request_failed ~query:"unknown"
             ~uri:(Uri.of_string "//unknown")
             (Caqti_error.Msg (Printexc.to_string e)) ) )
  | Error e ->
      Lwt.return_error e

(* runs [f] in a transaction of its own and returns the result. unlike with
   transact, an exception from [f] is raised again as it was. [f] can't use the pool
   as well, which might only have this one connection. [to_disk] makes sure that this
   and every earlier commit survives a power cut *)
let transaction ?timeout ?immediate ?(to_disk = false) pool
    (f : Caqti_lwt.connection -> 'a Lwt.t) : 'a Lwt.t =
  let result = ref None in
  let run conn =
    result := None ;
    transact ?immediate conn (fun () ->
        match%lwt f conn with
        | value ->
            result := Some (Ok value) ;
            Lwt.return_ok ()
        | exception exn ->
            result := Some (Error exn) ;
            Lwt.reraise exn )
  in
  match%lwt
    use_pool ?timeout pool (fun conn ->
        if to_disk then commit_to_disk conn run else run conn )
  with
  | () ->
      Lwt.return (Result.get_ok (Option.get !result))
  | exception exn -> (
    match !result with
    | Some (Error original) ->
        Lwt.reraise original
    | _ ->
        Lwt.reraise exn )

(* moves everything from the wal to the database file, and empties the wal. false
   if another connection was in the way *)
let checkpoint pool : bool Lwt.t =
  let query =
    Caqti_request.Infix.(
      Caqti_type.(unit ->! t3 int int int)
        ~oneshot:true "PRAGMA wal_checkpoint(TRUNCATE)" )
  in
  let%lwt busy, _, _ =
    use_pool pool (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        C.find query () )
  in
  Lwt.return (busy = 0)

(* the wal file keeps the space it needed for a large transaction, even one that
   was rolled back. gives it back to the disk if that's possible right now *)
let truncate_wal pool : unit Lwt.t =
  try%lwt Lwt.map ignore (checkpoint pool)
  with exn ->
    Logs.warn (fun m ->
        m "failed to truncate the wal: %s" (Printexc.to_string exn) ) ;
    Lwt.return_unit

(* runs a bunch of queries in a transaction, catches duplicate insertion, returning how many succeeded *)
let multi_query pool
    (queries : (Caqti_lwt.connection -> ('a, Caqti_error.t) Lwt_result.t) list)
    : (int, exn) Lwt_result.t =
  let open Syntax in
  Lwt_result.catch (fun () ->
      use_pool pool (fun connection ->
          let module C = (val connection : Caqti_lwt.CONNECTION) in
          let$! () = C.start () in
          let is_ignorable_error e =
            match (e : Caqti_error.t) with
            | `Request_failed qe | `Response_failed qe -> (
              match Caqti_error.cause (`Request_failed qe) with
              | `Not_null_violation | `Unique_violation ->
                  true
              | _ ->
                  false )
            | _ ->
                false
          in
          let rec aux acc queries =
            match acc with
            | Error e ->
                Lwt.return_error e
            | Ok count -> (
              match queries with
              | [] ->
                  Lwt.return (Ok count)
              | query :: rest -> (
                  let%lwt result = query connection in
                  match result with
                  | Ok _ ->
                      aux (Ok (count + 1)) rest
                  | Error e ->
                      if is_ignorable_error e then aux (Ok count) rest
                      else Lwt.return_error e ) )
          in
          let%lwt result = aux (Ok 0) queries in
          match result with
          | Ok count ->
              let$! () = C.commit () in
              Lwt.return_ok count
          | Error e ->
              let%lwt _ = C.rollback () in
              Lwt.return_error e ) )
