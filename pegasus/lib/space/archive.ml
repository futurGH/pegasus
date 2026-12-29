(* a repo in a space as a STAR archive, which is how others get all of it at once. it
   has the repo's commit, and then every record in the order of their paths *)

let content_type = "application/vnd.dasl.star"

let meta_type = "atproto-space-repo"

let write ({ver; repo; space; rev; data} : Mac.commit)
    (records : Store.record Lwt_seq.t) : Star.stream =
  let meta =
    Dag_cbor.String_map.of_list
      [ ("$type", `String meta_type)
      ; ("ver", `Integer (Int64.of_int ver))
      ; ("repo", `String repo)
      ; ("space", `String space)
      ; ("rev", `String rev)
      ; ("data", `Bytes data) ]
  in
  let pair ({path; data; _} : Store.record) : Star.pair =
    {key= path; value= Option.get data}
  in
  Star.write meta (Lwt_seq.map pair records)

(* records are read this many at a time, or this many bytes of them *)
let page_length = 1000

let page_size = 1024 * 1024

(* the state of a repo, with its records if they fit on a page. none if the account has
   no repo in the space *)
let read_small store space :
    (Store.repo * Store.record list option) option Lwt.t =
  Store.read store (fun conn ->
      match%lwt Store.get_repo conn space with
      | None ->
          Lwt.return_none
      | Some repo -> (
        match%lwt
          Store.count_records_that_fit conn space ~limit:page_length
            ~max_size:page_size
        with
        | limit, true ->
            let%lwt records = Store.list_records conn space ~limit in
            Lwt.return_some (repo, Some records)
        | _, false ->
            Lwt.return_some (repo, None) ) )

(* larger repos

   these are read while they're being sent, which takes as long as the reader wants it
   to. all of it has to be from the same moment, so that it matches the commit, and
   nobody can wait for that long. that's why each one needs its own connection to the
   account's database, and why there's a limit. sqlite keeps a file open for each one,
   also once they're done, until others need them for the same account *)

(* the spaces whose repos are being read, for each account *)
let being_read : (string, Util.Space_uri.space list) Hashtbl.t =
  Hashtbl.create 16

(* of the same repo at once, and of all of the account's repos, so that whoever can read
   one space can't keep others from reading another *)
let max_readers = 10

let max_account_readers = 30

(* in bytes. sqlite can't start an account's wal over while someone reads the account's
   database as it was before, and if there's always someone, it would grow forever *)
let max_wal_size = ref (128 * 1024 * 1024)

let is_wal_too_large did =
  match Unix.stat (Util.Constants.user_db_filepath did ^ "-wal") with
  | {st_size; _} ->
      st_size > !max_wal_size
  | exception Unix.Unix_error _ ->
      false

let start_reading did space =
  let spaces = Option.value (Hashtbl.find_opt being_read did) ~default:[] in
  if
    List.length (List.filter (( = ) space) spaces) >= max_readers
    || List.length spaces >= max_account_readers
    || (spaces <> [] && is_wal_too_large did)
  then
    raise
      (Rate_limiter.Rate_limit_exceeded
         { limit= max_readers
         ; duration_ms= Util.Time.minute
         ; remaining_points= 0
         ; ms_before_next= Util.Time.minute
         ; consumed_points= max_readers } ) ;
  Hashtbl.replace being_read did (space :: spaces)

let stop_reading did space : unit Lwt.t =
  let spaces () = Option.value (Hashtbl.find_opt being_read did) ~default:[] in
  let rec remove_one = function
    | [] ->
        []
    | found :: rest when found = space ->
        rest
    | other :: rest ->
        other :: remove_one rest
  in
  let%lwt () =
    match (spaces (), Hashtbl.find_opt User_store.pool_cache did) with
    | [_], Some store when is_wal_too_large did ->
        (* nobody else can start until this is done, or it'd have to wait for them *)
        Util.Sqlite.truncate_wal store.db
    | _ ->
        Lwt.return_unit
  in
  ( match remove_one (spaces ()) with
  | [] ->
      Hashtbl.remove being_read did
  | rest ->
      Hashtbl.replace being_read did rest ) ;
  Lwt.return_unit

let list_all conn space : Store.record Lwt_seq.t =
  let rec from cursor () =
    let%lwt records, is_last =
      Repository.with_export_turn (fun () ->
          Store.list_records_that_fit ?cursor conn space ~limit:page_length
            ~max_size:page_size )
    in
    let rest =
      if is_last then Lwt_seq.empty
      else
        from
          (Option.map
             (fun ({path; _} : Store.record) -> path)
             (Mist.Util.last records) )
    in
    Lwt_seq.append (Lwt_seq.of_list records) rest ()
  in
  from None

(* the state of a repo and all of its records, which can only be read once, and what has
   to be called after that. raises Rate_limit_exceeded if too many are being read *)
let open_large (store : User_store.t) space :
    (Store.repo * Store.record Lwt_seq.t * (unit -> unit Lwt.t)) option Lwt.t =
  start_reading store.did space ;
  let stop () =
    Lwt.async (fun () -> stop_reading store.did space) ;
    Lwt.return_unit
  in
  let%lwt conn, close =
    try%lwt User_store.open_snapshot store
    with exn ->
      let%lwt () = stop () in
      Lwt.reraise exn
  in
  let close () = Lwt.finalize close stop in
  match%lwt Store.get_repo conn space with
  | Some repo ->
      Lwt.return_some (repo, list_all conn space, close)
  | None ->
      let%lwt () = close () in
      Lwt.return_none
  | exception exn ->
      let%lwt () = close () in
      Lwt.reraise exn
