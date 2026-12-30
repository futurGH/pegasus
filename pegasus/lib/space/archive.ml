(* a repo in a space as a STAR archive, which is how others get all of it at once, and
   how it's moved to another server. it has the repo's commit, and then every record in
   the order of their paths *)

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

(* larger chunks than the ones that an archive consists of when it's written *)
let chunks (archive : Star.stream) : bytes Lwt_seq.t =
  let buffer = Buffer.create (2 * Spool.chunk_size) in
  let rec next archive () =
    match%lwt archive () with
    | Lwt_seq.Cons (bytes, rest) ->
        Buffer.add_bytes buffer bytes ;
        if Buffer.length buffer < Spool.chunk_size then next rest ()
        else take rest
    | Nil when Buffer.length buffer = 0 ->
        Lwt.return Lwt_seq.Nil
    | Nil ->
        take Lwt_seq.empty
  and take rest =
    let chunk = Buffer.to_bytes buffer in
    (* it could've grown a lot *)
    Buffer.reset buffer ;
    Lwt.return (Lwt_seq.Cons (chunk, next rest))
  in
  next archive

(* archives from other servers *)

let commit_of_meta (meta : Star.meta) : Mac.commit =
  let get name = Dag_cbor.String_map.find_opt name meta in
  match
    (get "$type", get "ver", get "repo", get "space", get "rev", get "data")
  with
  | Some (`String name), _, _, _, _, _ when name <> meta_type ->
      Star.fail "it isn't a repo, but %S" name
  | _, Some (`Integer ver), _, _, _, _ when ver <> 1L ->
      Star.fail "version %Ld isn't supported" ver
  | ( Some (`String _)
    , Some (`Integer _)
    , Some (`String repo)
    , Some (`String space)
    , Some (`String rev)
    , Some (`Bytes data) )
    when Util.Syntax.is_did repo
         && Option.is_some (Util.Space_uri.parse_space space)
         && Mist.Tid.is_valid rev ->
      {ver= 1; repo; space; rev; data}
  | _ ->
      Star.fail "invalid commit"

let parse_record path data : Store.imported_record =
  match Dag_cbor.decode_canonical data with
  | exception Invalid_argument reason ->
      Star.fail "invalid record at %s: %s" path reason
  | `Map value ->
      let blobs =
        Dag_cbor.String_map.map Mist.Lex.of_ipld value
        |> Util.find_blob_refs
        |> List.map (fun ({ref; _} : Mist.Blob_ref.t) -> ref)
        |> List.sort_uniq Cid.compare
      in
      {path; cid= Cid.create Dcbor data; data; blobs}
  | _ ->
      Star.fail "the record at %s isn't an object" path

(* the commit of a repo and its records. raises Star.Parse_error, also while the records
   are being read. nothing can be trusted until they've run out, because it's only known
   then whether they're the ones that the commit is about. who made the commit isn't
   checked, there's nothing in an archive that would prove it *)
let read (archive : Star.stream) :
    (Mac.commit * Store.imported_record Lwt_seq.t) Lwt.t =
  let%lwt meta, pairs = Star.read archive in
  let commit = commit_of_meta meta in
  let hash = Lthash.create () in
  let rec check ~previous pairs () =
    match%lwt pairs () with
    | Lwt_seq.Nil ->
        if not (Bytes.equal (Lthash.digest hash) commit.data) then
          Star.fail "the records aren't the ones that the commit is about" ;
        Lwt.return Lwt_seq.Nil
    | Cons (({key= path; value} : Star.pair), rest) ->
        if not (Store.is_path path) then Star.fail "invalid path: %S" path ;
        if path <= previous then
          Star.fail "%s is there twice, or in the wrong order" path ;
        let record = parse_record path value in
        Lthash.add hash (path ^ "/" ^ Cid.to_string record.cid) ;
        Lwt.return (Lwt_seq.Cons (record, check ~previous:path rest))
  in
  Lwt.return (commit, check ~previous:"" pairs)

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

(* why a reader doesn't get the rest *)
exception Ended of string

(* larger repos

   these are read while they're being sent, which takes as long as the reader wants it
   to. all of it has to be from the same moment, so that it matches the commit, and
   nobody can wait for that long. that's why each one needs its own connection to the
   account's database, and why there are limits. sqlite keeps a file open for each one,
   also once they're done, until others need them for the same account *)

type reader =
  { did: string  (** the account that has the repo *)
  ; space: Util.Space_uri.space
  ; address: string option  (** none is the account itself *)
  ; started_at: float
  ; mutable sent: int  (** in bytes *)
  ; mutable checked_at: float
        (** when the reader was last known to be allowed to have this *)
  ; check_access: unit -> unit Lwt.t
  ; ended: unit Lwt.t
        (** fails with [Ended] when another one needs its place *)
  ; end_: unit Lwt.u
  ; closed: unit Lwt.t
  ; close: unit Lwt.u }

(* at once. the account itself has places of its own, so that others can't keep it from
   reading, and whoever can read one space can't keep others from reading another *)
let max_own_readers = 10

let max_readers_of_repo = 10

let max_readers_of_account = 30

let max_readers_from_address = 3

(* a reader that has had this many seconds and got fewer bytes than this in each of
   them loses its place if somebody else needs it *)
let min_time = ref 60.

let min_speed = ref (1024. *. 1024.)

(* in seconds: how long a reader may take to make room for more, and to get all of it *)
let max_stall = ref 120.

let max_duration = ref (6. *. 60. *. 60.)

(* how often it's checked that the account is still active *)
let check_interval = ref 5.

(* in bytes. sqlite can't start an account's wal over while someone reads the account's
   database as it was before, and if there's always someone, it would grow forever *)
let max_wal_size = ref (128 * 1024 * 1024)

(* the ones for each account, also those that have to end but haven't yet *)
let readers : (string, reader list) Hashtbl.t = Hashtbl.create 16

let readers_of did = Option.value (Hashtbl.find_opt readers did) ~default:[]

let is_reading reader = Lwt.is_sleeping reader.ended

let speed reader =
  let time = Unix.gettimeofday () -. reader.started_at in
  Float.of_int reader.sent /. Float.max time 0.001

let is_slow reader =
  Unix.gettimeofday () -. reader.started_at > !min_time
  && speed reader < !min_speed

let end_reader reader =
  Lwt.wakeup_later_exn reader.end_ (Ended "others needed its place")

let is_wal_too_large did =
  match Unix.stat (Util.Constants.user_db_filepath did ^ "-wal") with
  | {st_size; _} ->
      st_size > !max_wal_size
  | exception Unix.Unix_error _ ->
      false

(* accounts whose wal is being emptied. nobody can start to read meanwhile, or it would
   have to wait for them *)
let emptying : (string, unit Lwt.t) Hashtbl.t = Hashtbl.create 16

let rec wait_until_emptied did =
  match Hashtbl.find_opt emptying did with
  | Some emptied ->
      let%lwt () = emptied in
      wait_until_emptied did
  | None ->
      Lwt.return_unit

(* once those that had to end are gone *)
let empty_wal did =
  let ending =
    List.filter (fun reader -> not (is_reading reader)) (readers_of did)
  in
  let empty () =
    let%lwt () =
      Lwt_unix.with_timeout 5. (fun () ->
          Lwt.join (List.map (fun reader -> reader.closed) ending) )
    in
    match Hashtbl.find_opt User_store.pool_cache did with
    | Some store ->
        Util.Sqlite.truncate_wal store.db
    | None ->
        Lwt.return_unit
  in
  let emptied =
    let%lwt () =
      try%lwt empty ()
      with exn ->
        Log.warn (fun log ->
            log "couldn't empty the wal of %s: %s" did (Printexc.to_string exn) ) ;
        Lwt.return_unit
    in
    (* before anyone who waits for this goes on *)
    Hashtbl.remove emptying did ;
    Lwt.return_unit
  in
  if Lwt.is_sleeping emptied then Hashtbl.replace emptying did emptied

(* says when the first of [readers] can lose its place *)
let refuse ~limit readers =
  let now = Unix.gettimeofday () in
  let wait =
    List.fold_left
      (fun wait {started_at; _} ->
        let left = started_at +. !min_time -. now in
        if left > 0. then Float.min wait left else wait )
      !min_time readers
  in
  raise
    (Rate_limiter.Rate_limit_exceeded
       { limit
       ; duration_ms= Float.to_int (!min_time *. 1000.)
       ; remaining_points= 0
       ; ms_before_next= Float.to_int (wait *. 1000.)
       ; consumed_points= limit } )

(* [readers] without the slowest one in a group that has no room for another one. if
   several are equally slow, that's the oldest *)
let make_room ~limit is_in_group readers =
  let group = List.filter is_in_group readers in
  if List.compare_length_with group limit < 0 then readers
  else
    match
      List.filter is_slow group
      |> List.sort (fun a b ->
          match Float.compare (speed a) (speed b) with
          | 0 ->
              Float.compare a.started_at b.started_at
          | order ->
              order )
    with
    | slowest :: _ ->
        List.filter (( != ) slowest) readers
    | [] ->
        refuse ~limit group

(* none of this waits for anything, so nobody else can take the place meanwhile *)
let add_reader ~did ~address ~check_access space : reader =
  let all = List.filter is_reading (readers_of did) in
  let is_wal_too_large = is_wal_too_large did in
  let rest =
    match address with
    | None ->
        List.filter (fun r -> not (is_wal_too_large && is_slow r)) all
        |> make_room ~limit:max_own_readers (fun r -> r.address = None)
    | Some _ ->
        (* they can't end what the account itself is reading *)
        let is_other r = r.address <> None in
        let rest =
          List.filter
            (fun r -> not (is_wal_too_large && is_other r && is_slow r))
            all
        in
        if is_wal_too_large && not (List.is_empty rest) then
          refuse ~limit:max_readers_of_repo rest ;
        rest
        |> make_room ~limit:max_readers_from_address (fun r ->
            r.address = address )
        |> make_room ~limit:max_readers_of_repo (fun r ->
            is_other r && r.space = space )
        |> make_room ~limit:max_readers_of_account is_other
  in
  List.iter (fun r -> if not (List.memq r rest) then end_reader r) all ;
  if is_wal_too_large && List.is_empty rest then empty_wal did ;
  let now = Unix.gettimeofday () in
  let ended, end_ = Lwt.wait () and closed, close = Lwt.wait () in
  let reader =
    { did
    ; space
    ; address
    ; started_at= now
    ; sent= 0
    ; checked_at= now
    ; check_access
    ; ended
    ; end_
    ; closed
    ; close }
  in
  Hashtbl.replace readers did (reader :: readers_of did) ;
  reader

let remove_reader reader =
  let {did; close; _} = reader in
  Lwt.wakeup_later close () ;
  match List.filter (( != ) reader) (readers_of did) with
  | [] ->
      Hashtbl.remove readers did ;
      if is_wal_too_large did && not (Hashtbl.mem emptying did) then
        empty_wal did
  | rest ->
      Hashtbl.replace readers did rest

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

type large =
  { reader: reader
  ; repo: Store.repo
  ; records: Store.record Lwt_seq.t  (** can only be read once *)
  ; close: unit -> unit Lwt.t  (** has to be called after that *) }

(* the state of a repo and all of its records, for the account itself or for someone at
   [address]. raises Rate_limit_exceeded if too many are being read. [check_access]
   has to raise an exception once they aren't allowed to have it anymore *)
let open_large ?address ~check_access (store : User_store.t) space :
    large option Lwt.t =
  let did = store.did in
  let%lwt () = wait_until_emptied did in
  let reader = add_reader ~did ~address ~check_access space in
  let remove () = remove_reader reader ; Lwt.return_unit in
  let%lwt conn, close =
    try%lwt
      let%lwt () = wait_until_emptied did in
      User_store.open_snapshot store
    with exn ->
      let%lwt () = remove () in
      Lwt.reraise exn
  in
  let close () = Lwt.finalize close remove in
  match%lwt Store.get_repo conn space with
  | Some repo ->
      Lwt.return_some {reader; repo; records= list_all conn space; close}
  | None ->
      let%lwt () = close () in
      Lwt.return_none
  | exception exn ->
      let%lwt () = close () in
      Lwt.reraise exn

(* waits for [write], which gives [size] bytes to the reader *)
let send reader ~size (write : unit -> unit Lwt.t) : unit Lwt.t =
  let now = Unix.gettimeofday () in
  if now -. reader.started_at > !max_duration then
    raise (Ended "it took too long") ;
  if is_slow reader && is_wal_too_large reader.did then
    raise (Ended "it was slow while the account wrote a lot") ;
  let%lwt () =
    if now -. reader.checked_at < !check_interval then Lwt.return_unit
    else (
      reader.checked_at <- now ;
      try%lwt reader.check_access ()
      with exn ->
        raise (Ended ("it can't be read anymore: " ^ Printexc.to_string exn)) )
  in
  let written =
    try%lwt Lwt_unix.with_timeout !max_stall write
    with Lwt_unix.Timeout -> raise (Ended "it didn't read")
  in
  let%lwt () = Lwt.pick [reader.ended; written] in
  reader.sent <- reader.sent + size ;
  Lwt.return_unit
