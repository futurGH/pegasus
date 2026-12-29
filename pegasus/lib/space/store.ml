(* an account's side of spaces, which is kept in its user store: the spaces that it's
   the authority for, and its own repo in every space that it has written to

   a repo in a space has no merkle tree, and nobody signs it. it's described by its
   rev and the lthash of its records, and what changed is in its log *)

open Util.Rapper
open Util.Syntax
module Lex = Mist.Lex
module Space_uri = Util.Space_uri
module Tid = Mist.Tid

type repo = {rev: Tid.t; hash: Lthash.t}

type space =
  | Active of {policy: Yojson.Safe.t; created_at: int}
  | Deleted of {deleted_at: int}

type record =
  { path: string  (** collection/rkey *)
  ; cid: Cid.t
  ; data: bytes option  (** none if it wasn't asked for *)
  ; rev: Tid.t
  ; indexed_at: int }

type op =
  { rev: Tid.t
  ; idx: int
  ; path: string
  ; cid: Cid.t option  (** none if the record was deleted *)
  ; prev: Cid.t option  (** none if the record was created *)
  ; data: bytes option
        (** none if it wasn't asked for, or if the record has changed since *)
  }

type listed_space =
  { uri: string
  ; repo: repo option
  ; space_rev: Tid.t option
        (** when the space last changed. only its authority knows *) }

type write =
  | Create of {collection: string; rkey: string; value: Lex.repo_record}
  | Update of {collection: string; rkey: string; value: Lex.repo_record}
  | Delete of {collection: string; rkey: string}

type commit =
  { repo: repo
  ; cids: Cid.t option list  (** of each written record, none for a delete *) }

module Queries = struct
  (* spaces *)

  let get_space uri =
    [%rapper
      get_opt
        {sql| SELECT @Json?{policy}, @int{created_at}, @int?{deleted_at}
              FROM space WHERE uri = %string{uri}
        |sql}]
      ~uri

  let put_space =
    [%rapper
      execute
        {sql| INSERT INTO space (uri, policy, created_at)
              VALUES (%string{uri}, %Json{policy}, %int{created_at})
              ON CONFLICT (uri) DO UPDATE SET policy = excluded.policy,
                created_at = excluded.created_at, deleted_at = NULL
        |sql}]

  let update_policy =
    [%rapper
      execute
        {sql| UPDATE space SET policy = %Json{policy} WHERE uri = %string{uri}
        |sql}]

  let mark_space_deleted =
    [%rapper
      execute
        {sql| UPDATE space SET policy = NULL, deleted_at = %int{deleted_at}
              WHERE uri = %string{uri}
        |sql}]

  let get_member =
    [%rapper
      get_opt
        {sql| SELECT @bool{can_read}, @bool{can_write} FROM space_member
              WHERE space = %string{space} AND did = %string{did}
        |sql}]

  let list_members =
    [%rapper
      get_many
        {sql| SELECT @string{did}, @bool{can_read}, @bool{can_write}
              FROM space_member
              WHERE space = %string{space} AND did > %string{after}
              ORDER BY did
              LIMIT %int{limit}
        |sql}]

  let put_member =
    [%rapper
      execute
        {sql| INSERT INTO space_member (space, did, can_read, can_write)
              VALUES (%string{space}, %string{did}, %bool{can_read},
                %bool{can_write})
              ON CONFLICT (space, did) DO UPDATE SET
                can_read = excluded.can_read, can_write = excluded.can_write
        |sql}]

  let delete_member =
    [%rapper
      get_opt
        {sql| DELETE FROM space_member
              WHERE space = %string{space} AND did = %string{did}
              RETURNING @string{did}
        |sql}]

  let delete_members space =
    [%rapper
      execute {sql| DELETE FROM space_member WHERE space = %string{space} |sql}]
      ~space

  let delete_writers space =
    [%rapper
      execute {sql| DELETE FROM space_writer WHERE space = %string{space} |sql}]
      ~space

  let get_space_rev space =
    [%rapper
      get_one
        {sql| SELECT max(space_rev) AS @string?{space_rev} FROM space_writer
              WHERE space = %string{space}
        |sql}]
      ~space

  let put_writer =
    [%rapper
      execute
        {sql| INSERT INTO space_writer (space, did, space_rev, repo_rev, data)
              VALUES (%string{space}, %string{did}, %string{space_rev},
                %string{repo_rev}, %Octets{data})
              ON CONFLICT (space, did) DO UPDATE SET
                space_rev = excluded.space_rev, repo_rev = excluded.repo_rev,
                data = excluded.data, removed_at = NULL
        |sql}]

  let delete_registrations space =
    [%rapper
      execute
        {sql| DELETE FROM space_registration WHERE space = %string{space} |sql}]
      ~space

  let list_spaces =
    [%rapper
      get_many
        {sql| SELECT @string{listed.uri}, @string?{space_repo.rev},
                @Octets?{space_repo.hash},
                (
                  SELECT max(space_rev) FROM space_writer
                  WHERE space_writer.space = listed.uri
                ) AS @string?{space_rev}
              FROM (
                SELECT uri FROM space WHERE deleted_at IS NULL
                UNION
                SELECT space FROM space_repo
              ) AS listed
              LEFT JOIN space_repo ON space_repo.space = listed.uri
              WHERE listed.uri > %string{after}
              AND listed.uri < %string{before}
              AND instr(listed.uri, %string{infix}) > 0
              ORDER BY listed.uri
              LIMIT %int{limit}
        |sql}]

  (* repos *)

  let get_repo space =
    [%rapper
      get_opt
        {sql| SELECT @string{rev}, @Octets{hash} FROM space_repo
              WHERE space = %string{space}
        |sql}]
      ~space

  let put_repo =
    [%rapper
      execute
        {sql| INSERT INTO space_repo (space, rev, hash)
              VALUES (%string{space}, %string{rev}, %Octets{hash})
              ON CONFLICT (space) DO UPDATE SET rev = excluded.rev,
                hash = excluded.hash
        |sql}]

  let delete_repo space =
    [%rapper
      execute {sql| DELETE FROM space_repo WHERE space = %string{space} |sql}]
      ~space

  (* records. ranges of paths don't include their ends *)

  let get_record_cid =
    [%rapper
      get_opt
        {sql| SELECT @CID{cid} FROM space_record
              WHERE space = %string{space} AND path = %string{path}
        |sql}]

  let get_record =
    [%rapper
      get_opt
        {sql| SELECT @string{path}, @CID{cid}, @Octets?{data}, @string{rev},
                @int{indexed_at}
              FROM space_record
              WHERE space = %string{space} AND path = %string{path}
        |sql}]

  let list_records =
    [%rapper
      get_many
        {sql| SELECT @string{path}, @CID{cid},
                CASE WHEN %int{with_data} = 1 THEN data END AS @Octets?{data},
                @string{rev}, @int{indexed_at}
              FROM space_record
              WHERE space = %string{space}
              AND path > %string{after}
              AND path < %string{before}
              ORDER BY path
              LIMIT %int{limit}
        |sql}]

  let list_records_reverse =
    [%rapper
      get_many
        {sql| SELECT @string{path}, @CID{cid},
                CASE WHEN %int{with_data} = 1 THEN data END AS @Octets?{data},
                @string{rev}, @int{indexed_at}
              FROM space_record
              WHERE space = %string{space}
              AND path > %string{after}
              AND path < %string{before}
              ORDER BY path DESC
              LIMIT %int{limit}
        |sql}]

  (* how many of the values that a page could have there are, up to one more than
     [limit], and how many of those can be on it: [limit] of them and [max_size] bytes
     together, though always one if there are any *)
  let count_records_that_fit =
    [%rapper
      get_one
        {sql| SELECT count(*) AS @int{found},
                count(*) FILTER (WHERE place = 1 OR
                  (place <= %int{limit} AND total <= %int{max_size}))
                AS @int{fitting}
              FROM (
                SELECT row_number() OVER page AS place,
                  sum(size) OVER page AS total
                FROM (
                  SELECT path, length(data) AS size FROM space_record
                  WHERE space = %string{space}
                  AND path > %string{after}
                  AND path < %string{before}
                  ORDER BY path
                  LIMIT %int{limit} + 1
                ) AS sizes
                WINDOW page AS (ORDER BY path ROWS UNBOUNDED PRECEDING)
              ) AS totals
        |sql}]

  let count_records_that_fit_reverse =
    [%rapper
      get_one
        {sql| SELECT count(*) AS @int{found},
                count(*) FILTER (WHERE place = 1 OR
                  (place <= %int{limit} AND total <= %int{max_size}))
                AS @int{fitting}
              FROM (
                SELECT row_number() OVER page AS place,
                  sum(size) OVER page AS total
                FROM (
                  SELECT path, length(data) AS size FROM space_record
                  WHERE space = %string{space}
                  AND path > %string{after}
                  AND path < %string{before}
                  ORDER BY path DESC
                  LIMIT %int{limit} + 1
                ) AS sizes
                WINDOW page AS (ORDER BY path DESC ROWS UNBOUNDED PRECEDING)
              ) AS totals
        |sql}]

  let next_path =
    [%rapper
      get_opt
        {sql| SELECT @string{path} FROM space_record
              WHERE space = %string{space} AND path > %string{after}
              ORDER BY path
              LIMIT 1
        |sql}]

  let list_record_cids =
    [%rapper
      get_many
        {sql| SELECT @string{path}, @CID{cid} FROM space_record
              WHERE space = %string{space} AND path > %string{after}
              ORDER BY path
              LIMIT %int{limit}
        |sql}]

  let put_record =
    [%rapper
      execute
        {sql| INSERT INTO space_record (space, path, cid, data, rev, indexed_at)
              VALUES (
                %string{space}, %string{path}, %CID{cid}, %Octets{data},
                %string{rev}, %int{indexed_at}
              )
              ON CONFLICT (space, path) DO UPDATE SET cid = excluded.cid,
                data = excluded.data, rev = excluded.rev,
                indexed_at = excluded.indexed_at
        |sql}]

  let delete_record =
    [%rapper
      execute
        {sql| DELETE FROM space_record
              WHERE space = %string{space} AND path = %string{path}
        |sql}]

  let delete_records =
    [%rapper
      execute
        {sql| DELETE FROM space_record
              WHERE space = %string{space}
              AND path > %string{after}
              AND path < %string{before}
        |sql}]

  (* blobs *)

  let has_uploaded_blob cid =
    [%rapper
      get_opt {sql| SELECT @CID{cid} FROM blobs WHERE cid = %CID{cid} |sql}]
      ~cid

  let put_blob_ref =
    [%rapper
      execute
        {sql| INSERT INTO space_record_blob (space, path, blob_cid)
              VALUES (%string{space}, %string{path}, %CID{blob})
              ON CONFLICT DO NOTHING
        |sql}]

  let delete_blob_refs_for_path =
    [%rapper
      get_many
        {sql| DELETE FROM space_record_blob
              WHERE space = %string{space} AND path = %string{path}
              RETURNING @CID{blob_cid}
        |sql}]

  let delete_blob_refs =
    [%rapper
      get_many
        {sql| DELETE FROM space_record_blob
              WHERE space = %string{space}
              AND path > %string{after}
              AND path < %string{before}
              RETURNING @CID{blob_cid}
        |sql}]

  let list_blobs =
    [%rapper
      get_many
        {sql| SELECT DISTINCT @CID{blob_cid} FROM space_record_blob
              WHERE space = %string{space} AND blob_cid > %string{after}
              ORDER BY blob_cid
              LIMIT %int{limit}
        |sql}]

  let has_blob =
    [%rapper
      get_opt
        {sql| SELECT @CID{blob_cid} FROM space_record_blob
              WHERE space = %string{space} AND blob_cid = %CID{cid}
              LIMIT 1
        |sql}]

  (* the log *)

  let put_op =
    [%rapper
      execute
        {sql| INSERT INTO space_op (space, rev, idx, path, cid, prev)
              VALUES (
                %string{space}, %string{rev}, %int{idx}, %string{path},
                %CID?{cid}, %CID?{prev}
              )
        |sql}]

  let clear_ops space =
    [%rapper
      execute {sql| DELETE FROM space_op WHERE space = %string{space} |sql}]
      ~space

  let list_ops =
    [%rapper
      get_many
        {sql| SELECT @string{op.rev}, @int{op.idx}, @string{op.path},
                @CID?{op.cid}, @CID?{op.prev},
                CASE WHEN %int{with_data} = 1 THEN record.data END
                  AS @Octets?{data}
              FROM space_op AS op
              LEFT JOIN space_record AS record
                ON record.space = op.space
                AND record.path = op.path
                AND record.cid = op.cid
              WHERE op.space = %string{space}
              AND (op.rev, op.idx) > (%string{rev}, %int{idx})
              ORDER BY op.rev, op.idx
              LIMIT %int{limit}
        |sql}]

  let count_ops_that_fit =
    [%rapper
      get_one
        {sql| SELECT count(*) AS @int{found},
                count(*) FILTER (WHERE place = 1 OR
                  (place <= %int{limit} AND total <= %int{max_size}))
                AS @int{fitting}
              FROM (
                SELECT row_number() OVER page AS place,
                  sum(size) OVER page AS total
                FROM (
                  SELECT op.rev, op.idx,
                    coalesce(length(record.data), 0) AS size
                  FROM space_op AS op
                  LEFT JOIN space_record AS record
                    ON record.space = op.space
                    AND record.path = op.path
                    AND record.cid = op.cid
                  WHERE op.space = %string{space}
                  AND (op.rev, op.idx) > (%string{rev}, %int{idx})
                  ORDER BY op.rev, op.idx
                  LIMIT %int{limit} + 1
                ) AS sizes
                WINDOW page AS (ORDER BY rev, idx ROWS UNBOUNDED PRECEDING)
              ) AS totals
        |sql}]
end

(* transactions *)

type tx =
  { store: User_store.t
  ; conn: Caqti_lwt.connection
  ; mutable changed_blobs: Cid.t list
        (** ones that something started to use, or doesn't use anymore *)
  ; mutable released_blobs: Cid.t list }

(* saves everything that [f] does, or nothing if it fails. it can only use the store
   through the transaction it's given *)
let transact store (f : tx -> 'a Lwt.t) : 'a Lwt.t =
  let%lwt result, changed_blobs =
    User_store.write_transaction ~timeout:600. store (fun conn ->
        let tx = {store; conn; changed_blobs= []; released_blobs= []} in
        let%lwt result = f tx in
        (* a blob can move from one record to another, so this has to be last *)
        let%lwt () = User_store.delete_unused_blobs tx.released_blobs conn in
        Lwt.return (result, List.rev_append tx.released_blobs tx.changed_blobs) )
  in
  if not (List.is_empty changed_blobs) then
    User_store.tidy_blobs ~cids:changed_blobs store ;
  Lwt.return result

(* everything that [f] reads is from the same moment *)
let read (store : User_store.t) (f : Caqti_lwt.connection -> 'a Lwt.t) :
    'a Lwt.t =
  Util.Sqlite.transaction store.db f

let release_blobs tx cids =
  tx.released_blobs <- List.rev_append cids tx.released_blobs

let space_not_found () =
  Errors.invalid_request ~name:"SpaceNotFound" "space not found"

(* the paths of a collection's records are between these. a zero is what comes after
   a slash *)
let collection_range collection = (collection ^ "/", collection ^ "0")

(* every path is between these, since collections start with a letter *)
let all_paths = ("", "~")

let repo_of_row (rev, hash) : repo =
  match Lthash.of_state hash with
  | Ok hash ->
      {rev; hash}
  | Error e ->
      failwith ("invalid space repo: " ^ e)

(* repos *)

let get_repo conn space : repo option Lwt.t =
  let$! row = Queries.get_repo (Space_uri.space_to_string space) conn in
  Lwt.return (Option.map repo_of_row row)

let record_of_row (path, cid, data, rev, indexed_at) : record =
  {path; cid; data; rev; indexed_at}

let get_record_cid conn space ~collection ~rkey : Cid.t option Lwt.t =
  let$! cid =
    Queries.get_record_cid
      ~space:(Space_uri.space_to_string space)
      ~path:(collection ^ "/" ^ rkey)
      conn
  in
  Lwt.return cid

let get_record conn space ~collection ~rkey : record option Lwt.t =
  let$! row =
    Queries.get_record
      ~space:(Space_uri.space_to_string space)
      ~path:(collection ^ "/" ^ rkey)
      conn
  in
  Lwt.return (Option.map record_of_row row)

(* what the paths of the records on a page are between *)
let page_range ?collection ?cursor ~reverse () =
  let after, before =
    Option.fold collection ~none:all_paths ~some:collection_range
  in
  match cursor with
  | None ->
      (after, before)
  | Some cursor when reverse ->
      (after, min before cursor)
  | Some cursor ->
      (max after cursor, before)

(* in the order of their paths. that's not the order of their collections, since
   there are characters before the slash, but it's the one that archives need.
   [cursor] is the path of the last record on the previous page *)
let list_records ?collection ?cursor ?(reverse = false) ?(with_data = true) conn
    space ~limit : record list Lwt.t =
  let after, before = page_range ?collection ?cursor ~reverse () in
  let list =
    if reverse then Queries.list_records_reverse else Queries.list_records
  in
  let$! rows =
    list
      ~space:(Space_uri.space_to_string space)
      ~after ~before ~with_data:(Bool.to_int with_data) ~limit conn
  in
  Lwt.return (List.map record_of_row rows)

(* how many records a page that [list_records] returns can have, which is at most
   [limit], and [max_size] bytes together, though always one if there are any. also
   returns whether those are the last ones *)
let count_records_that_fit ?collection ?cursor ?(reverse = false) conn space
    ~limit ~max_size : (int * bool) Lwt.t =
  let after, before = page_range ?collection ?cursor ~reverse () in
  let count =
    if reverse then Queries.count_records_that_fit_reverse
    else Queries.count_records_that_fit
  in
  let$! found, fitting =
    count
      ~space:(Space_uri.space_to_string space)
      ~after ~before ~limit ~max_size conn
  in
  Lwt.return (fitting, fitting = found)

(* the same records as [list_records], but only as many as fit on a page, and whether
   those are the last ones *)
let list_records_that_fit ?collection ?cursor ?reverse ?(with_data = true) conn
    space ~limit ~max_size : (record list * bool) Lwt.t =
  if with_data then
    let%lwt count, is_last =
      count_records_that_fit ?collection ?cursor ?reverse conn space ~limit
        ~max_size
    in
    let%lwt records =
      list_records ?collection ?cursor ?reverse conn space ~limit:count
    in
    Lwt.return (records, is_last)
  else
    let%lwt records =
      list_records ?collection ?cursor ?reverse ~with_data conn space
        ~limit:(limit + 1)
    in
    Lwt.return (List.take limit records, List.length records <= limit)

(* the rev of a space, which changes with every write that its authority hears of *)
let get_space_rev conn space : Tid.t option Lwt.t =
  let$! rev = Queries.get_space_rev (Space_uri.space_to_string space) conn in
  Lwt.return rev

let list_collections conn space : string list Lwt.t =
  let space = Space_uri.space_to_string space in
  let rec go acc after =
    let$! path = Queries.next_path ~space ~after conn in
    match path with
    | None ->
        Lwt.return (List.sort String.compare acc)
    | Some path ->
        let collection = String.sub path 0 (String.index path '/') in
        go (collection :: acc) (snd (collection_range collection))
  in
  go [] ""

(* the rev and index that a page of operations comes after *)
let ops_start ?since ?after () =
  let since = Option.map (fun rev -> (rev, max_int)) since in
  Option.value (max since after) ~default:("", 0)

(* the operations after [after], which is the rev and index of the last one on the
   previous page, or that are newer than the rev [since] *)
let list_ops ?since ?after ?(with_data = true) conn space ~limit : op list Lwt.t
    =
  let rev, idx = ops_start ?since ?after () in
  let$! rows =
    Queries.list_ops
      ~space:(Space_uri.space_to_string space)
      ~rev ~idx ~with_data:(Bool.to_int with_data) ~limit conn
  in
  Lwt.return
    (List.map
       (fun (rev, idx, path, cid, prev, data) : op ->
         {rev; idx; path; cid; prev; data} )
       rows )

(* the same operations as [list_ops], but only as many as fit on a page with their data,
   and whether those are the last ones *)
let list_ops_that_fit ?since ?after ?(with_data = true) conn space ~limit
    ~max_size : (op list * bool) Lwt.t =
  if with_data then
    let rev, idx = ops_start ?since ?after () in
    let$! found, fitting =
      Queries.count_ops_that_fit
        ~space:(Space_uri.space_to_string space)
        ~rev ~idx ~limit ~max_size conn
    in
    let%lwt ops = list_ops ?since ?after conn space ~limit:fitting in
    Lwt.return (ops, fitting = found)
  else
    let%lwt ops =
      list_ops ?since ?after ~with_data conn space ~limit:(limit + 1)
    in
    Lwt.return (List.take limit ops, List.length ops <= limit)

let list_blobs ?(cursor = "") conn space ~limit : Cid.t list Lwt.t =
  let$! cids =
    Queries.list_blobs
      ~space:(Space_uri.space_to_string space)
      ~after:cursor ~limit conn
  in
  Lwt.return cids

(* whether a record in the space uses a blob, which has to be checked before giving
   it to someone who can read the space *)
let has_blob conn space cid : bool Lwt.t =
  let$! blob =
    Queries.has_blob ~space:(Space_uri.space_to_string space) ~cid conn
  in
  Lwt.return (Option.is_some blob)

(* spaces *)

let get_space conn space : space option Lwt.t =
  let$! row = Queries.get_space (Space_uri.space_to_string space) conn in
  Lwt.return
    (Option.map
       (function
         | Some policy, created_at, None ->
             Active {policy; created_at}
         | _, _, Some deleted_at ->
             Deleted {deleted_at}
         | None, _, None ->
             failwith "space has no policy" )
       row )

(* the spaces that the account is the authority for or has a repo in *)
let list_spaces ?authority ?space_type ?(cursor = "") conn ~limit :
    listed_space list Lwt.t =
  let prefix =
    match authority with
    | Some did ->
        Space_uri.prefix ^ did
    | None ->
        String.sub Space_uri.prefix 0 (String.length Space_uri.prefix - 1)
  in
  let after, before = collection_range prefix in
  let$! rows =
    Queries.list_spaces ~after:(max after cursor) ~before
      ~infix:
        (Option.fold space_type ~none:"/" ~some:(fun nsid -> "/" ^ nsid ^ "/"))
      ~limit conn
  in
  Lwt.return
    (List.map
       (fun (uri, rev, hash, space_rev) ->
         let repo =
           match (rev, hash) with
           | Some rev, Some hash ->
               Some (repo_of_row (rev, hash))
           | _ ->
               None
         in
         {uri; repo; space_rev} )
       rows )

let assert_authority tx (space : Space_uri.space) =
  if not (Space_uri.is_space space && space.authority = tx.store.did) then
    invalid_arg "not the authority of the space"

(* a deleted space can be created again, but starts from scratch *)
let create_space tx space ~policy : unit Lwt.t =
  assert_authority tx space ;
  match%lwt get_space tx.conn space with
  | Some (Active _) ->
      Errors.invalid_request ~name:"SpaceAlreadyExists" "space already exists"
  | Some (Deleted _) | None ->
      let$! () =
        Queries.put_space
          ~uri:(Space_uri.space_to_string space)
          ~policy ~created_at:(Util.Time.now_ms ()) tx.conn
      in
      Lwt.return_unit

let update_policy tx space ~policy : unit Lwt.t =
  assert_authority tx space ;
  match%lwt get_space tx.conn space with
  | Some (Active _) ->
      let$! () =
        Queries.update_policy
          ~uri:(Space_uri.space_to_string space)
          ~policy tx.conn
      in
      Lwt.return_unit
  | Some (Deleted _) | None ->
      space_not_found ()

(* deletes everything about a space and the account's own repo in it, except that it
   existed. returns false if it was deleted before *)
let delete_space tx space : bool Lwt.t =
  assert_authority tx space ;
  match%lwt get_space tx.conn space with
  | None ->
      space_not_found ()
  | Some (Deleted _) ->
      Lwt.return_false
  | Some (Active _) ->
      let uri = Space_uri.space_to_string space in
      let after, before = all_paths in
      let$! blobs =
        Queries.delete_blob_refs ~space:uri ~after ~before tx.conn
      in
      release_blobs tx blobs ;
      let$! () = Queries.delete_repo uri tx.conn in
      let$! () = Queries.delete_members uri tx.conn in
      let$! () = Queries.delete_writers uri tx.conn in
      let$! () = Queries.delete_registrations uri tx.conn in
      let$! () =
        Queries.mark_space_deleted ~uri ~deleted_at:(Util.Time.now_ms ())
          tx.conn
      in
      Lwt.return_true

(* members, for the policy that has a list of them *)

let get_member conn space ~did : Policy.access option Lwt.t =
  let$! row =
    Queries.get_member ~space:(Space_uri.space_to_string space) ~did conn
  in
  Lwt.return
    (Option.map (fun (read, write) : Policy.access -> {read; write}) row)

(* in the order of their dids. [cursor] is the last one on the previous page *)
let list_members ?(cursor = "") conn space ~limit :
    (string * Policy.access) list Lwt.t =
  let$! rows =
    Queries.list_members
      ~space:(Space_uri.space_to_string space)
      ~after:cursor ~limit conn
  in
  Lwt.return
    (List.map
       (fun (did, read, write) : (string * Policy.access) ->
         (did, {read; write}) )
       rows )

let put_member tx space ~did ({read; write} : Policy.access) : unit Lwt.t =
  assert_authority tx space ;
  let$! () =
    Queries.put_member
      ~space:(Space_uri.space_to_string space)
      ~did ~can_read:read ~can_write:write tx.conn
  in
  Lwt.return_unit

(* returns false if it wasn't a member *)
let delete_member tx space ~did : bool Lwt.t =
  assert_authority tx space ;
  let$! deleted =
    Queries.delete_member ~space:(Space_uri.space_to_string space) ~did tx.conn
  in
  Lwt.return (Option.is_some deleted)

let delete_members tx space : unit Lwt.t =
  assert_authority tx space ;
  let$! () = Queries.delete_members (Space_uri.space_to_string space) tx.conn in
  Lwt.return_unit

(* writes *)

(* what's stored for a record *)
let encode ~collection value : Cid.t * bytes =
  Lex.to_cbor_block (`LexMap (Repository.record_with_type collection value))

(* until backfill_blob_refs has run, every blob is public, including the ones that
   would be uploaded for a space. see User_store.get_public_blob *)
let assert_blobs_are_private tx : unit Lwt.t =
  let$! is_backfilled = User_store.Queries.has_backfilled_blob_refs tx.conn in
  if Option.is_none is_backfilled then
    Errors.internal_error ~name:"NotReady"
      ~msg:
        "this account can't write to spaces yet, because an update of its data \
         hasn't finished. try again later"
      () ;
  Lwt.return_unit

let assert_blob_exists tx (cid : Cid.t) : unit Lwt.t =
  let$! blob = Queries.has_uploaded_blob cid tx.conn in
  if Option.is_none blob then
    Errors.invalid_request ~name:"BlobNotFound"
      ("could not find blob: " ^ Cid.to_string cid) ;
  Lwt.return_unit

let check_write write =
  let collection, rkey =
    match write with
    | Create {collection; rkey; _}
    | Update {collection; rkey; _}
    | Delete {collection; rkey} ->
        (collection, rkey)
  in
  if not (Util.Syntax.is_nsid collection) then
    Errors.invalid_request "invalid collection" ;
  if not (Util.Syntax.is_record_key rkey) then
    Errors.invalid_request "invalid rkey"

(* notes the new state of the account's own repo in a space that it's the authority
   for. the space gets a new rev with it. for other spaces, their authority does this *)
let record_own_write tx (space : Space_uri.space) ({rev; hash} : repo) :
    unit Lwt.t =
  if space.authority <> tx.store.did then Lwt.return_unit
  else
    let uri = Space_uri.space_to_string space in
    let$! latest = Queries.get_space_rev uri tx.conn in
    let$! () =
      Queries.put_writer ~space:uri ~did:tx.store.did
        ~space_rev:(Tid.next latest) ~repo_rev:rev ~data:(Lthash.digest hash)
        tx.conn
    in
    Lwt.return_unit

(* does all of [writes] with a single new rev. the repo is created if it doesn't
   exist yet, but the space has to if it's one of the account's own. returns none if
   there's nothing to do *)
let apply_writes tx (space : Space_uri.space) (writes : write list) :
    commit option Lwt.t =
  if not (Space_uri.is_space space) then invalid_arg "invalid space" ;
  List.iter check_write writes ;
  if List.is_empty writes then Lwt.return_none
  else
    let conn = tx.conn in
    let uri = Space_uri.space_to_string space in
    let%lwt () =
      if List.for_all (function Delete _ -> true | _ -> false) writes then
        Lwt.return_unit
      else assert_blobs_are_private tx
    in
    let%lwt () =
      if space.authority <> tx.store.did then Lwt.return_unit
      else
        match%lwt get_space conn space with
        | Some (Active _) ->
            Lwt.return_unit
        | Some (Deleted _) | None ->
            space_not_found ()
    in
    let%lwt current = get_repo conn space in
    let rev = Tid.next (Option.map (fun ({rev; _} : repo) -> rev) current) in
    let hash =
      match current with Some {hash; _} -> hash | None -> Lthash.create ()
    in
    let put_repo () =
      Queries.put_repo ~space:uri ~rev ~hash:(Lthash.to_state hash) conn
    in
    (* records can only be added to a repo that exists *)
    let$! () = put_repo () in
    let indexed_at = Util.Time.now_ms () in
    let save idx write =
      let collection, rkey, value =
        match write with
        | Create {collection; rkey; value} | Update {collection; rkey; value} ->
            (collection, rkey, Some value)
        | Delete {collection; rkey} ->
            (collection, rkey, None)
      in
      let path = collection ^ "/" ^ rkey in
      let%lwt prev = get_record_cid conn space ~collection ~rkey in
      ( match (write, prev) with
      | Create _, Some _ ->
          Errors.invalid_request ~name:"RecordAlreadyExists"
            ("record already exists: " ^ path)
      | (Update _ | Delete _), None ->
          Errors.invalid_request ~name:"RecordNotFound"
            ("record not found: " ^ path)
      | _ ->
          () ) ;
      let$! old_blobs =
        Queries.delete_blob_refs_for_path ~space:uri ~path conn
      in
      release_blobs tx old_blobs ;
      let%lwt cid =
        match value with
        | None ->
            let$! () = Queries.delete_record ~space:uri ~path conn in
            Lwt.return_none
        | Some value ->
            let cid, data = encode ~collection value in
            if Bytes.length data > Star.max_value_length then
              Errors.invalid_request ("record is too large: " ^ path) ;
            let blobs =
              Util.find_blob_refs value
              |> List.map (fun ({ref; _} : Mist.Blob_ref.t) -> ref)
              |> List.sort_uniq Cid.compare
            in
            let%lwt () = Lwt_list.iter_s (assert_blob_exists tx) blobs in
            let$! () =
              Queries.put_record ~space:uri ~path ~cid ~data ~rev ~indexed_at
                conn
            in
            let%lwt () =
              Lwt_list.iter_s
                (fun blob ->
                  let$! () = Queries.put_blob_ref ~space:uri ~path ~blob conn in
                  Lwt.return_unit )
                blobs
            in
            tx.changed_blobs <- List.rev_append blobs tx.changed_blobs ;
            Lwt.return_some cid
      in
      let element = Lthash.record_element ~collection ~rkey in
      Option.iter (fun cid -> Lthash.remove hash (element cid)) prev ;
      Option.iter (fun cid -> Lthash.add hash (element cid)) cid ;
      let$! () = Queries.put_op ~space:uri ~rev ~idx ~path ~cid ~prev conn in
      Lwt.return cid
    in
    let%lwt cids = Lwt_list.mapi_s save writes in
    let$! () = put_repo () in
    let repo = {rev; hash} in
    let%lwt () = record_own_write tx space repo in
    Lwt.return_some {repo; cids}

(* deletes every record that's not in one of the collections [keep], and the log with
   them. anyone who's reading the repo has to start over. returns none if there was
   nothing to delete *)
let clear_records ?(keep = []) tx space : repo option Lwt.t =
  let conn = tx.conn in
  let uri = Space_uri.space_to_string space in
  let%lwt collections = list_collections conn space in
  let%lwt current = get_repo conn space in
  match
    (current, List.filter (fun name -> not (List.mem name keep)) collections)
  with
  | None, _ | _, [] ->
      Lwt.return_none
  | Some {rev; _}, deleted ->
      let%lwt () =
        Lwt_list.iter_s
          (fun collection ->
            let after, before = collection_range collection in
            let$! blobs =
              Queries.delete_blob_refs ~space:uri ~after ~before conn
            in
            release_blobs tx blobs ;
            let$! () = Queries.delete_records ~space:uri ~after ~before conn in
            Lwt.return_unit )
          deleted
      in
      let$! () = Queries.clear_ops uri conn in
      let hash = Lthash.create () in
      let page_size = 1000 in
      let rec add_records after =
        let$! records =
          Queries.list_record_cids ~space:uri ~after ~limit:page_size conn
        in
        List.iter
          (fun (path, cid) -> Lthash.add hash (path ^ "/" ^ Cid.to_string cid))
          records ;
        if List.length records < page_size then Lwt.return_unit
        else add_records (fst (List.nth records (page_size - 1)))
      in
      let%lwt () = add_records "" in
      let rev = Tid.next (Some rev) in
      let$! () =
        Queries.put_repo ~space:uri ~rev ~hash:(Lthash.to_state hash) conn
      in
      let repo = {rev; hash} in
      let%lwt () = record_own_write tx space repo in
      Lwt.return_some repo
