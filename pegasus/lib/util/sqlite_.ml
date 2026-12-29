type caqti_pool = (Caqti_lwt.connection, Caqti_error.t) Caqti_lwt_unix.Pool.t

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

(* creates an sqlite pool *)
let connect ?(create = false) ?(write = true) db_uri : caqti_pool Lwt.t =
  let uri =
    Uri.add_query_params' db_uri
      [("create", string_of_bool create); ("write", string_of_bool write)]
  in
  let pool_config = Caqti_pool_config.create ~max_size:16 ~max_idle_size:4 () in
  match
    Caqti_lwt_unix.connect_pool ~pool_config ~post_connect:_init_connection uri
  with
  | Ok pool ->
      Lwt.return pool
  | Error e ->
      raise (Caqti_error.Exn e)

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

(* stays above 0, which closing a pool waits with. closing doesn't wake anyone who
   still waits, so it has to come last *)
let next_priority = ref 1e15

let use_pool ?(timeout = 60.0) pool
    (f : Caqti_lwt.connection -> ('a, Caqti_error.t) Lwt_result.t) : 'a Lwt.t =
  (* those who wait get their turn in the order they came in. with the same
     priority they'd have no order *)
  let priority = !next_priority in
  next_priority := priority -. 1. ;
  (* the pool doesn't support cancellation, so a caller that gives up still waits
     for its turn, but then does nothing with it *)
  let gave_up = ref false in
  let f conn = if !gave_up then Lwt.fail Lwt.Canceled else f conn in
  match%lwt
    Lwt_unix.with_timeout timeout (fun () ->
        Lwt.no_cancel (Caqti_lwt_unix.Pool.use ~priority f pool) )
  with
  | Ok res ->
      Lwt.return res
  | Error e ->
      raise (Caqti_error.Exn e)
  | exception exn ->
      gave_up := true ;
      Lwt.reraise exn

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

(* the wal file keeps the space it needed for a large transaction, even one that
   was rolled back. gives it back to the disk if that's possible right now *)
let truncate_wal pool : unit Lwt.t =
  let query =
    Caqti_request.Infix.(
      Caqti_type.(unit ->! t3 int int int)
        ~oneshot:true "PRAGMA wal_checkpoint(TRUNCATE)" )
  in
  try%lwt
    let%lwt _ =
      use_pool pool (fun conn ->
          let module C = (val conn : Caqti_lwt.CONNECTION) in
          C.find query () )
    in
    Lwt.return_unit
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
