(* an account's side of spaces, which is kept in its user store: the spaces that it's
   the authority for, and its own repo in every space that it has written to

   a repo in a space has no merkle tree, and nobody signs it. it's described by its
   rev and the lthash of its records, and what changed is in its log *)

open Util.Rapper
open Util.Syntax
module Lex = Mist.Lex
module Space_uri = Util.Space_uri
module Tid = Mist.Tid
module String_map = Lex.String_map

type repo = {rev: Tid.t; hash: Lthash.t}

type space =
  | Active of {policy: Yojson.Safe.t; created_at: int}
  | Deleted of {deleted_at: int}

(** from another server *)
type imported_record =
  { path: string
  ; cid: Cid.t
  ; data: bytes
  ; blobs: Cid.t list  (** that it uses, without duplicates *) }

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

type writer_state =
  | Written of {rev: Tid.t; data: bytes}
      (** [data] is the lthash of the repo's records, like in a commit *)
  | Removed

(** what the authority of a space knew about a repo in it on another server *)
type imported_writer =
  {did: string; repo_rev: Tid.t; data: bytes; space_rev: Tid.t}

(** what the authority of a space knows about a repo in it *)
type writer =
  { did: string
  ; state: writer_state
  ; space_rev: Tid.t  (** the rev that the space got with this *) }

type update =
  { space: Space_uri.space
  ; writer: writer
  ; previous: Tid.t option  (** the space's rev before it *) }

(** an app that wants to know when a space changes. the token is a secret between the
    app and this server *)
type registration = {endpoint: string; token: string}

module Queries = struct
  (* spaces *)

  let get_space uri =
    [%rapper
      get_opt
        {sql| SELECT @Json?{policy}, @int{created_at}, @int?{deleted_at}
              FROM space WHERE uri = %string{uri}
        |sql}]
      ~uri

  let list_own_spaces =
    [%rapper
      get_many
        {sql| SELECT @string{uri} FROM space WHERE deleted_at IS NULL |sql}]
      ()

  let count_spaces =
    [%rapper
      get_one
        {sql| SELECT count(*) AS @int{count} FROM space
              WHERE deleted_at IS NULL
        |sql}]
      ()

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

  let renew_deletions =
    [%rapper
      execute
        {sql| UPDATE space SET deleted_at = %int{deleted_at}
              WHERE deleted_at IS NOT NULL
        |sql}]

  let get_member =
    [%rapper
      get_opt
        {sql| SELECT @bool{can_read}, @bool{can_write} FROM space_member
              WHERE space = %string{space} AND did = %string{did}
        |sql}]

  (* these take many of something at once, as json. an account's other requests wait
     while it's written to, so it makes a difference for a few thousand of them *)

  let get_members =
    [%rapper
      get_many
        {sql| SELECT @string{did}, @bool{can_read}, @bool{can_write}
              FROM space_member
              WHERE space = %string{space}
              AND did IN (SELECT value FROM json_each(%string{dids}))
        |sql}]

  let count_members space =
    [%rapper
      get_one
        {sql| SELECT count(*) AS @int{count} FROM space_member
              WHERE space = %string{space}
        |sql}]
      ~space

  let list_members =
    [%rapper
      get_many
        {sql| SELECT @string{did}, @bool{can_read}, @bool{can_write}
              FROM space_member
              WHERE space = %string{space} AND did > %string{after}
              ORDER BY did
              LIMIT %int{limit}
        |sql}]

  let put_members =
    [%rapper
      execute
        {sql| INSERT INTO space_member (space, did, can_read, can_write)
              SELECT %string{space}, json_extract(value, '$[0]'),
                json_extract(value, '$[1]'), json_extract(value, '$[2]')
              FROM json_each(%string{members}) WHERE TRUE
              ON CONFLICT (space, did) DO UPDATE SET
                can_read = excluded.can_read, can_write = excluded.can_write
        |sql}]

  let remove_members =
    [%rapper
      get_many
        {sql| DELETE FROM space_member
              WHERE space = %string{space}
              AND did IN (SELECT value FROM json_each(%string{dids}))
              RETURNING @string{did}
        |sql}]

  let delete_members space =
    [%rapper
      execute {sql| DELETE FROM space_member WHERE space = %string{space} |sql}]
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

  let get_writer_rev =
    [%rapper
      get_opt
        {sql| SELECT @string{repo_rev} FROM space_writer
              WHERE space = %string{space} AND did = %string{did}
        |sql}]

  let list_writers =
    [%rapper
      get_many
        {sql| SELECT @string{did}, @string{repo_rev}, @Octets{data},
                @string{space_rev}, @int?{removed_at}
              FROM space_writer
              WHERE space = %string{space} AND space_rev > %string{after}
              ORDER BY space_rev
              LIMIT %int{limit}
        |sql}]

  let list_present_writers =
    [%rapper
      get_many
        {sql| SELECT @string{did} FROM space_writer
              WHERE space = %string{space} AND did > %string{after}
              AND removed_at IS NULL
              ORDER BY did
              LIMIT %int{limit}
        |sql}]

  (* the ones that weren't removed, in the order of their dids *)
  let list_present_writers_with_state =
    [%rapper
      get_many
        {sql| SELECT @string{did}, @string{repo_rev}, @Octets{data},
                @string{space_rev}
              FROM space_writer
              WHERE space = %string{space} AND did > %string{after}
              AND removed_at IS NULL
              ORDER BY did
              LIMIT %int{limit}
        |sql}]

  let get_present_writers =
    [%rapper
      get_many
        {sql| SELECT @string{did}, @string{repo_rev}, @Octets{data},
                @string{space_rev}
              FROM space_writer
              WHERE space = %string{space}
              AND did IN (SELECT value FROM json_each(%string{dids}))
              AND removed_at IS NULL
        |sql}]

  (* [keep_after] is empty if none of them are kept *)
  let list_other_writers =
    [%rapper
      get_many
        {sql| SELECT @string{did} FROM space_writer
              WHERE space = %string{space}
              AND did > %string{after} AND did <= %string{upto}
              AND removed_at IS NULL
              AND (%string{keep_after} = '' OR space_rev <= %string{keep_after})
              AND did NOT IN (SELECT value FROM json_each(%string{dids}))
              ORDER BY did
              LIMIT %int{limit}
        |sql}]

  (* [data] is the one of each of them, one after another *)
  let import_writers =
    [%rapper
      execute
        {sql| INSERT INTO space_writer (space, did, repo_rev, space_rev, data)
              SELECT %string{space}, json_extract(value, '$[0]'),
                json_extract(value, '$[1]'), json_extract(value, '$[2]'),
                substr(%Octets{data}, 32 * key + 1, 32)
              FROM json_each(%string{writers}) WHERE TRUE
              ON CONFLICT (space, did) DO UPDATE SET
                space_rev = excluded.space_rev, repo_rev = excluded.repo_rev,
                data = excluded.data, removed_at = NULL
        |sql}]

  let get_duplicate_space_rev space =
    [%rapper
      get_opt
        {sql| SELECT @string{space_rev} FROM space_writer
              WHERE space = %string{space}
              GROUP BY space_rev HAVING count(*) > 1
              LIMIT 1
        |sql}]
      ~space

  (* the ones that changed last *)
  let list_latest_writers =
    [%rapper
      get_many
        {sql| SELECT @string{did}, @string{repo_rev}, @Octets{data},
                @string{space_rev}, @int?{removed_at}
              FROM space_writer
              WHERE space = %string{space}
              ORDER BY space_rev DESC
              LIMIT %int{limit}
        |sql}]

  (* starts with the ones that are listed. an update can't be told to, and would go through
     all of them for each writer that the space has *)
  let remove_writers =
    [%rapper
      execute
        {sql| INSERT INTO space_writer (space, did, space_rev, repo_rev, data,
                removed_at)
              SELECT space, did, json_extract(listed.value, '$[1]'), repo_rev,
                data, %int{removed_at}
              FROM json_each(%string{writers}) AS listed
              CROSS JOIN space_writer
              WHERE space_writer.space = %string{space}
              AND space_writer.did = json_extract(listed.value, '$[0]')
              ON CONFLICT (space, did) DO UPDATE SET
                space_rev = excluded.space_rev, removed_at = excluded.removed_at
        |sql}]

  let put_space_revs =
    [%rapper
      execute
        {sql| INSERT INTO space_writer (space, did, space_rev, repo_rev, data,
                removed_at)
              SELECT space, did, json_extract(listed.value, '$[1]'), repo_rev,
                data, removed_at
              FROM json_each(%string{writers}) AS listed
              CROSS JOIN space_writer
              WHERE space_writer.space = %string{space}
              AND space_writer.did = json_extract(listed.value, '$[0]')
              ON CONFLICT (space, did) DO UPDATE SET
                space_rev = excluded.space_rev
        |sql}]

  let remove_writer =
    [%rapper
      get_opt
        {sql| UPDATE space_writer
              SET space_rev = %string{space_rev}, removed_at = %int{removed_at}
              WHERE space = %string{space} AND did = %string{did}
              AND removed_at IS NULL
              RETURNING @string{did}
        |sql}]

  (* registrations. one that has expired stays, because the app still has to be told
     if the space is deleted *)

  let get_registration_expiry =
    [%rapper
      get_opt
        {sql| SELECT @int{expires_at} FROM space_registration
              WHERE space = %string{space} AND endpoint = %string{endpoint}
              AND token = %string{token}
        |sql}]

  let count_registrations space =
    [%rapper
      get_one
        {sql| SELECT count(*) AS @int{count} FROM space_registration
              WHERE space = %string{space}
        |sql}]
      ~space

  let put_registration =
    [%rapper
      execute
        {sql| INSERT INTO space_registration (space, endpoint, token,
                credential_id, expires_at)
              VALUES (%string{space}, %string{endpoint}, %string{token},
                %string{credential_id}, %int{expires_at})
              ON CONFLICT (space, endpoint, token) DO UPDATE SET
                credential_id = excluded.credential_id,
                expires_at = excluded.expires_at, expiry_notified = 0
        |sql}]

  let list_registrations space =
    [%rapper
      get_many
        {sql| SELECT @string{endpoint}, @string{token} FROM space_registration
              WHERE space = %string{space}
        |sql}]
      ~space

  let list_active_registrations =
    [%rapper
      get_many
        {sql| SELECT @string{endpoint}, @string{token}, @int{expires_at}
              FROM space_registration
              WHERE space = %string{space} AND expires_at > %int{now}
        |sql}]

  let claim_expired_registrations =
    [%rapper
      get_many
        {sql| UPDATE space_registration SET expiry_notified = 1
              WHERE space = %string{space} AND expires_at <= %int{now}
              AND expiry_notified = 0
              RETURNING @string{endpoint}, @string{token}
        |sql}]

  let delete_registration =
    [%rapper
      execute
        {sql| DELETE FROM space_registration
              WHERE space = %string{space} AND endpoint = %string{endpoint}
              AND token = %string{token} AND expires_at <= %int{expired_by}
        |sql}]

  let delete_registrations_by_credential =
    [%rapper
      get_many
        {sql| DELETE FROM space_registration
              WHERE space = %string{space}
              AND credential_id IN (SELECT value FROM json_each(%string{ids}))
              RETURNING @string{endpoint}, @string{token}
        |sql}]

  let delete_expired_registrations =
    [%rapper
      execute
        {sql| DELETE FROM space_registration
              WHERE space = %string{space} AND expires_at <= %int{now}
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

  let list_repos =
    [%rapper get_many {sql| SELECT @string{space} FROM space_repo |sql}] ()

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

  let get_record_cids =
    [%rapper
      get_many
        {sql| SELECT @string{path}, @CID{cid} FROM space_record
              WHERE space = %string{space}
              AND path IN (SELECT value FROM json_each(%string{paths}))
        |sql}]

  let get_records_data =
    [%rapper
      get_many
        {sql| SELECT @string{path}, @octets{data} FROM space_record
              WHERE space = %string{space}
              AND path IN (SELECT value FROM json_each(%string{paths}))
        |sql}]

  (* like the one for the account's public records in user_store.ml *)
  let read_records =
    let open Caqti_request.Infix in
    let open Caqti_type in
    ( t2 (t3 int int int) (t2 string string)
    ->* t2 (option CID.t) (option Octets.t) )
      {sql| SELECT record.cid,
              CASE WHEN length(record.data)
                  <= CASE WHEN wanted.key < ? THEN ? ELSE ? END
                THEN record.data END
            FROM json_each(?) AS wanted
            LEFT JOIN space_record AS record
              ON record.space = ?
              AND record.path = json_extract(wanted.value, '$[0]')
              AND record.cid =
                coalesce(json_extract(wanted.value, '$[1]'), record.cid)
      |sql}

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

  let count_records =
    [%rapper
      get_one
        {sql| SELECT count(*) AS @int{count} FROM space_record
              WHERE space = %string{space}
              AND path > %string{after}
              AND path < %string{before}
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

  (* the same record at every one of [paths] *)
  let put_records =
    [%rapper
      execute
        {sql| INSERT INTO space_record (space, path, cid, data, rev, indexed_at)
              SELECT %string{space}, value, %CID{cid}, %Octets{data},
                %string{rev}, %int{indexed_at}
              FROM json_each(%string{paths}) WHERE TRUE
              ON CONFLICT (space, path) DO UPDATE SET cid = excluded.cid,
                data = excluded.data, rev = excluded.rev,
                indexed_at = excluded.indexed_at
        |sql}]

  let delete_records_at =
    [%rapper
      execute
        {sql| DELETE FROM space_record
              WHERE space = %string{space}
              AND path IN (SELECT value FROM json_each(%string{paths}))
        |sql}]

  (* [data] is the one of each of them, one after another. a record says how much of it
     comes before its own *)
  let import_records =
    [%rapper
      execute
        {sql| INSERT INTO space_record (space, path, cid, data, rev, indexed_at)
              SELECT %string{space}, json_extract(value, '$[0]'),
                json_extract(value, '$[1]'),
                substr(%Octets{data}, json_extract(value, '$[2]') + 1,
                  json_extract(value, '$[3]')),
                %string{rev}, %int{indexed_at}
              FROM json_each(%string{records}) WHERE TRUE
              ON CONFLICT (space, path) DO UPDATE SET cid = excluded.cid,
                data = excluded.data, rev = excluded.rev,
                indexed_at = excluded.indexed_at
        |sql}]

  (* everything in a range, with its end, except for what's at [paths] or in one of the
     collections [keep] *)
  let delete_other_records =
    [%rapper
      execute
        {sql| DELETE FROM space_record
              WHERE space = %string{space}
              AND path > %string{after} AND path <= %string{upto}
              AND path NOT IN (SELECT value FROM json_each(%string{paths}))
              AND substr(path, 1, instr(path, '/') - 1)
                NOT IN (SELECT value FROM json_each(%string{keep}))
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

  let get_uploaded_blobs cids =
    [%rapper
      get_many
        {sql| SELECT @CID{cid} FROM blobs
              WHERE cid IN (SELECT value FROM json_each(%string{cids}))
        |sql}]
      ~cids

  let put_blob_refs =
    [%rapper
      execute
        {sql| INSERT INTO space_record_blob (space, path, blob_cid)
              SELECT %string{space}, json_extract(value, '$[0]'),
                json_extract(value, '$[1]')
              FROM json_each(%string{refs}) WHERE TRUE
              ON CONFLICT DO NOTHING
        |sql}]

  let delete_blob_refs_at =
    [%rapper
      get_many
        {sql| DELETE FROM space_record_blob
              WHERE space = %string{space}
              AND path IN (SELECT value FROM json_each(%string{paths}))
              RETURNING @string{path}, @CID{blob_cid}
        |sql}]

  (* like [delete_other_records] *)
  let delete_other_blob_refs =
    [%rapper
      get_many
        {sql| DELETE FROM space_record_blob
              WHERE space = %string{space}
              AND path > %string{after} AND path <= %string{upto}
              AND path NOT IN (SELECT value FROM json_each(%string{paths}))
              AND substr(path, 1, instr(path, '/') - 1)
                NOT IN (SELECT value FROM json_each(%string{keep}))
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

  let put_ops =
    [%rapper
      execute
        {sql| INSERT INTO space_op (space, rev, idx, path, cid, prev)
              SELECT %string{space}, %string{rev}, json_extract(value, '$[0]'),
                json_extract(value, '$[1]'), json_extract(value, '$[2]'),
                json_extract(value, '$[3]')
              FROM json_each(%string{ops})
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

  (* what's only kept for a while. see retention.ml.

     others go by revs, and not by when something was removed here. these can be from
     another time, if the clock was wrong or the space is from another server. so both have
     to be old. the newest writer of a space stays, since the space's rev comes from it *)
  let list_outdated =
    [%rapper
      get_many
        {sql| SELECT @string{space}, @string{kind} FROM (
                SELECT space, 'log' AS kind FROM space_repo
                WHERE EXISTS (
                  SELECT 1 FROM space_op
                  WHERE space_op.space = space_repo.space
                  AND space_op.rev < %string{log_start}
                )
                UNION ALL
                SELECT DISTINCT space, 'writers' FROM space_writer
                WHERE removed_at <= %int{removed_by}
                AND space_rev < %string{removed_by_rev}
                AND space_rev < (
                  SELECT max(space_rev) FROM space_writer AS other
                  WHERE other.space = space_writer.space
                )
                UNION ALL
                SELECT uri, 'space' FROM space
                WHERE deleted_at <= %int{deleted_by}
                AND NOT EXISTS (
                  SELECT 1 FROM space_writer
                  WHERE space_writer.space = space.uri
                  AND space_rev >= %string{deleted_by_rev}
                )
              ) AS outdated
        |sql}]

  let get_nth_op =
    [%rapper
      get_opt
        {sql| SELECT @string{rev}, @int{idx} FROM space_op
              WHERE space = %string{space} AND rev < %string{before}
              ORDER BY rev, idx
              LIMIT 1 OFFSET %int{n} - 1
        |sql}]

  let delete_ops_upto =
    [%rapper
      execute
        {sql| DELETE FROM space_op
              WHERE space = %string{space}
              AND (rev, idx) <= (%string{rev}, %int{idx})
        |sql}]

  let delete_ops_before =
    [%rapper
      execute
        {sql| DELETE FROM space_op
              WHERE space = %string{space} AND rev < %string{before}
        |sql}]

  let list_removed_writers =
    [%rapper
      get_many
        {sql| SELECT @string{did} FROM space_writer
              WHERE space = %string{space} AND did > %string{after}
              AND removed_at <= %int{removed_by}
              AND space_rev < %string{removed_by_rev}
              AND space_rev < (
                SELECT max(space_rev) FROM space_writer AS other
                WHERE other.space = %string{space}
              )
              ORDER BY did
              LIMIT %int{limit}
        |sql}]

  let delete_writers =
    [%rapper
      execute
        {sql| DELETE FROM space_writer
              WHERE space = %string{space}
              AND did IN (SELECT value FROM json_each(%string{dids}))
        |sql}]

  let delete_deleted_space =
    [%rapper
      get_opt
        {sql| DELETE FROM space
              WHERE uri = %string{uri} AND deleted_at <= %int{deleted_by}
              AND NOT EXISTS (
                SELECT 1 FROM space_writer
                WHERE space_writer.space = space.uri
                AND space_rev >= %string{deleted_by_rev}
              )
              RETURNING @string{uri}
        |sql}]
end

(* transactions *)

type tx =
  { store: User_store.t
  ; conn: Caqti_lwt.connection
  ; mutable changed_blobs: Cid.t list
        (** ones that something started to use, or doesn't use anymore *)
  ; mutable released_blobs: Cid.t list
  ; ref_changes: User_store.ref_changes
        (** how many more times records use each blob than before *)
  ; mutable updates: update list
        (** what changed about the writers of the account's own spaces, from the last
            change to the first *)
  ; mutable changed_elsewhere: Space_uri.space list
        (** spaces of others that the account wrote to *) }

let new_tx store conn =
  { store
  ; conn
  ; changed_blobs= []
  ; released_blobs= []
  ; ref_changes= User_store.new_ref_changes ()
  ; updates= []
  ; changed_elsewhere= [] }

(* saves everything that [f] does, or nothing if it fails. it can only use the store
   through the transaction it's given *)
let transact store (f : tx -> 'a Lwt.t) : 'a Lwt.t =
  let%lwt result, changed_blobs =
    User_store.write_transaction ~timeout:600. store (fun conn ->
        let tx = new_tx store conn in
        let%lwt result = f tx in
        (* a blob can move from one record to another, so this has to be last *)
        let%lwt () = User_store.use_new_uploads tx.ref_changes conn in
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

(* [read] that waits for changes which are about to be saved, whoever does that *)
let read_when_saved store f =
  User_store.with_write_lock store (fun () -> read store f)

let release_blobs tx cids =
  tx.released_blobs <- List.rev_append cids tx.released_blobs

let space_not_found () =
  Errors.invalid_request ~name:"SpaceNotFound" "space not found"

(* the collection and rkey of a record *)
let split_path path =
  match String.split_on_char '/' path with
  | [collection; rkey]
    when Util.Syntax.is_nsid collection && Util.Syntax.is_record_key rkey ->
      Some (collection, rkey)
  | _ ->
      None

let is_path path = Option.is_some (split_path path)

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

let json_strings strings =
  Yojson.Safe.to_string (`List (List.map (fun s -> `String s) strings))

(* the ones that exist, by their paths *)
let get_record_cids conn space paths : Cid.t String_map.t Lwt.t =
  let$! rows =
    Queries.get_record_cids
      ~space:(Space_uri.space_to_string space)
      ~paths:(json_strings paths) conn
  in
  Lwt.return (String_map.of_list rows)

(* the records for the first of [wanted], which are their paths, and their cids if it has to
   be a certain version: as many as fit into [max_size] bytes together, and the first
   [always] of them even if they don't *)
let read_records ?(always = 0) conn space
    (wanted : (string * Cid.t option) option list) ~max_size :
    User_store.Types.stored_record list Lwt.t =
  let wanted =
    List.map
      (function
        | None ->
            `Null
        | Some (path, cid) ->
            let cid = Option.map (fun cid -> `String (Cid.to_string cid)) cid in
            `List (`String path :: Option.to_list cid) )
      wanted
  in
  let$! records =
    User_store.read_until_full conn Queries.read_records ~always ~max_size
      (Yojson.Safe.to_string (`List wanted), Space_uri.space_to_string space)
  in
  Lwt.return records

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

(* how many records there are that aren't in one of the collections [except] *)
let count_records conn space ~except : int Lwt.t =
  let count (after, before) =
    let$! count =
      Queries.count_records
        ~space:(Space_uri.space_to_string space)
        ~after ~before conn
    in
    Lwt.return count
  in
  let%lwt all = count all_paths in
  let%lwt others =
    Lwt_list.map_s (fun name -> count (collection_range name)) except
  in
  Lwt.return (List.fold_left ( - ) all others)

(* the same records as [list_records], but only as many as fit on a page, and whether
   those are the last ones. they can have [max_size] bytes together, if there is one,
   also if it's without their data *)
let list_records_that_fit ?collection ?cursor ?reverse ?with_data ?max_size conn
    space ~limit : (record list * bool) Lwt.t =
  let list = list_records ?collection ?cursor ?reverse ?with_data conn space in
  match max_size with
  | Some max_size ->
      let%lwt count, is_last =
        count_records_that_fit ?collection ?cursor ?reverse conn space ~limit
          ~max_size
      in
      let%lwt records = list ~limit:count in
      Lwt.return (records, is_last)
  | None ->
      let%lwt records = list ~limit:(limit + 1) in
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

(* the same operations as [list_ops], but only as many as fit on a page, and whether those
   are the last ones. [max_size] is for their data, like in [list_records_that_fit] *)
let list_ops_that_fit ?since ?after ?with_data ?max_size conn space ~limit :
    (op list * bool) Lwt.t =
  let list = list_ops ?since ?after ?with_data conn space in
  match max_size with
  | Some max_size ->
      let rev, idx = ops_start ?since ?after () in
      let$! found, fitting =
        Queries.count_ops_that_fit
          ~space:(Space_uri.space_to_string space)
          ~rev ~idx ~limit ~max_size conn
      in
      let%lwt ops = list ~limit:fitting in
      Lwt.return (ops, fitting = found)
  | None ->
      let%lwt ops = list ~limit:(limit + 1) in
      Lwt.return (List.take limit ops, List.length ops <= limit)

(* the spaces of others that the account has a repo in *)
let list_spaces_of_others (store : User_store.t) conn :
    Space_uri.space list Lwt.t =
  let$! spaces = Queries.list_repos conn in
  Lwt.return
    ( List.filter_map Space_uri.parse_space spaces
    |> List.filter (fun (space : Space_uri.space) ->
        space.authority <> store.did ) )

(* the ones that the account is the authority for *)
let list_own_spaces conn : Space_uri.space list Lwt.t =
  let$! spaces = Queries.list_own_spaces conn in
  Lwt.return (List.filter_map Space_uri.parse_space spaces)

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

(* how many spaces end for everyone in them if this account is deleted. that has to work
   without knowing it too, so it's 0 if the account's database can't be read *)
let count_own_spaces did : int Lwt.t =
  let count conn =
    let open Lwt_result.Syntax in
    let* tables = User_store.Queries.count_tables ~name:"space" conn in
    if tables = 0 then Lwt.return_ok 0 else Queries.count_spaces conn
  in
  match%lwt User_store.peek did count with
  | Ok count ->
      Lwt.return count
  | Error _ ->
      Lwt.return 0
  | exception (Lwt.Canceled as exn) ->
      Lwt.reraise exn
  | exception _ ->
      Lwt.return 0

let assert_authority tx (space : Space_uri.space) =
  if not (Space_uri.is_space space && space.authority = tx.store.did) then
    invalid_arg "not the authority of the space"

(* a deleted space can be created again, but nothing comes back with it. see
   [forget_writers] for what's left of the one before *)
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

(* the space of someone who's moving here. it could already be here, from before *)
let import_space tx space ~policy : unit Lwt.t =
  assert_authority tx space ;
  let uri = Space_uri.space_to_string space in
  match%lwt get_space tx.conn space with
  | Some (Active _) ->
      let$! () = Queries.update_policy ~uri ~policy tx.conn in
      Lwt.return_unit
  | Some (Deleted _) | None ->
      let$! () =
        Queries.put_space ~uri ~policy ~created_at:(Util.Time.now_ms ()) tx.conn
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

(* there are apps that don't hear that a space is deleted before it's created again. so
   that they can find out who isn't a writer anymore, everyone is still listed as removed
   then. nobody has to be told about that. they're changed a few at a time, since values
   that are too large would hold up everything else *)
let forget_writers tx space : unit Lwt.t =
  let space_uri = Space_uri.space_to_string space in
  let removed_at = Util.Time.now_ms () in
  let rec go ~after previous =
    let$! dids =
      Queries.list_present_writers ~space:space_uri ~after ~limit:250 tx.conn
    in
    match dids with
    | [] ->
        Lwt.return_unit
    | dids ->
        let previous, writers =
          List.fold_left_map
            (fun previous did ->
              let rev = Tid.next previous in
              (Some rev, `List [`String did; `String rev]) )
            previous dids
        in
        let$! () =
          Queries.remove_writers ~space:space_uri ~removed_at
            ~writers:(Yojson.Safe.to_string (`List writers))
            tx.conn
        in
        go ~after:(List.nth dids (List.length dids - 1)) previous
  in
  let%lwt rev = get_space_rev tx.conn space in
  go ~after:"" rev

(* deletes everything about a space and the account's own repo in it, except that it
   existed, and who has written to it. returns false if it was deleted before *)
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
      let%lwt () = forget_writers tx space in
      let$! () = Queries.delete_registrations uri tx.conn in
      let$! () =
        Queries.mark_space_deleted ~uri ~deleted_at:(Util.Time.now_ms ())
          tx.conn
      in
      Lwt.return_true

(* spaces that were deleted are remembered as if that was now. for an account that was
   deactivated, because nobody could find out about it until then *)
let renew_deletions conn : unit Lwt.t =
  let$! () = Queries.renew_deletions ~deleted_at:(Util.Time.now_ms ()) conn in
  Lwt.return_unit

(* deletes everything about the account's own repo in someone else's space, for when it's
   gone on the server that it's moving from *)
let forget_repo tx (space : Space_uri.space) : unit Lwt.t =
  if space.authority = tx.store.did then invalid_arg "not someone else's space" ;
  let uri = Space_uri.space_to_string space in
  let after, before = all_paths in
  let$! blobs = Queries.delete_blob_refs ~space:uri ~after ~before tx.conn in
  release_blobs tx blobs ;
  let$! () = Queries.delete_repo uri tx.conn in
  Lwt.return_unit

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

let get_members conn space dids : Policy.access String_map.t Lwt.t =
  let$! rows =
    Queries.get_members
      ~space:(Space_uri.space_to_string space)
      ~dids:(json_strings dids) conn
  in
  Lwt.return
    (String_map.of_list
       (List.map
          (fun (did, read, write) : (string * Policy.access) ->
            (did, {read; write}) )
          rows ) )

let count_members conn space : int Lwt.t =
  let$! count = Queries.count_members (Space_uri.space_to_string space) conn in
  Lwt.return count

let put_members tx space (members : (string * Policy.access) list) : unit Lwt.t
    =
  assert_authority tx space ;
  let members =
    List.map
      (fun (did, ({read; write} : Policy.access)) ->
        `List [`String did; `Int (Bool.to_int read); `Int (Bool.to_int write)] )
      members
  in
  let$! () =
    Queries.put_members
      ~space:(Space_uri.space_to_string space)
      ~members:(Yojson.Safe.to_string (`List members))
      tx.conn
  in
  Lwt.return_unit

(* returns the ones that were members *)
let remove_members tx space dids : string list Lwt.t =
  assert_authority tx space ;
  let$! removed =
    Queries.remove_members
      ~space:(Space_uri.space_to_string space)
      ~dids:(json_strings dids) tx.conn
  in
  Lwt.return removed

let delete_members tx space : unit Lwt.t =
  assert_authority tx space ;
  let$! () = Queries.delete_members (Space_uri.space_to_string space) tx.conn in
  Lwt.return_unit

(* writers, which is everyone whose repo is part of a space. each change gives the space
   a new rev *)

(* what comes after [previous], which has to be the space's rev *)
let add_update tx space ~previous writer =
  tx.updates <- {space; writer; previous} :: tx.updates

let put_writer tx space ~did ~rev ~data : unit Lwt.t =
  assert_authority tx space ;
  let%lwt previous = get_space_rev tx.conn space in
  let space_rev = Tid.next previous in
  let$! () =
    Queries.put_writer
      ~space:(Space_uri.space_to_string space)
      ~did ~space_rev ~repo_rev:rev ~data tx.conn
  in
  add_update tx space ~previous {did; state= Written {rev; data}; space_rev} ;
  Lwt.return_unit

(* the last rev of a repo that's known. also of one that was removed, which is only part
   of the space again once there's a newer one *)
let get_writer_rev conn space ~did : Tid.t option Lwt.t =
  let$! rev =
    Queries.get_writer_rev ~space:(Space_uri.space_to_string space) ~did conn
  in
  Lwt.return rev

let writer_of_row (did, rev, data, space_rev, removed_at) : writer =
  { did
  ; state= (if removed_at = None then Written {rev; data} else Removed)
  ; space_rev }

(* in the order of their changes. [cursor] is the space's rev at the last one on the
   previous page *)
let list_writers ?(cursor = "") conn space ~limit : writer list Lwt.t =
  let$! rows =
    Queries.list_writers
      ~space:(Space_uri.space_to_string space)
      ~after:cursor ~limit conn
  in
  Lwt.return (List.map writer_of_row rows)

(* the ones that are still part of the space, in the order of their dids. [cursor] is the
   last one on the previous page *)
let list_present_writers ?(cursor = "") conn space ~limit :
    imported_writer list Lwt.t =
  let$! rows =
    Queries.list_present_writers_with_state
      ~space:(Space_uri.space_to_string space)
      ~after:cursor ~limit conn
  in
  Lwt.return
    (List.map
       (fun (did, repo_rev, data, space_rev) : imported_writer ->
         {did; repo_rev; data; space_rev} )
       rows )

(* does nothing for those who aren't writers *)
let remove_writers tx space dids : unit Lwt.t =
  assert_authority tx space ;
  Lwt_list.iter_s
    (fun did ->
      let%lwt previous = get_space_rev tx.conn space in
      let space_rev = Tid.next previous in
      let$! removed =
        Queries.remove_writer
          ~space:(Space_uri.space_to_string space)
          ~did ~space_rev ~removed_at:(Util.Time.now_ms ()) tx.conn
      in
      if Option.is_some removed then
        add_update tx space ~previous {did; state= Removed; space_rev} ;
      Lwt.return_unit )
    dids

(* registrations of apps, which are active until they expire *)

let registration_of_row (endpoint, token) : registration = {endpoint; token}

let has_registration conn space ({endpoint; token} : registration) : bool Lwt.t
    =
  let$! found =
    Queries.get_registration_expiry
      ~space:(Space_uri.space_to_string space)
      ~endpoint ~token conn
  in
  Lwt.return (Option.is_some found)

(* whether it has expired, and wasn't renewed since *)
let is_registration_expired conn space ({endpoint; token} : registration) ~now :
    bool Lwt.t =
  let$! found =
    Queries.get_registration_expiry
      ~space:(Space_uri.space_to_string space)
      ~endpoint ~token conn
  in
  Lwt.return (Option.fold found ~none:false ~some:(fun at -> at <= now))

(* for each space *)
let max_registrations = ref 1000

(* adds one, or renews it. false if there are too many *)
let put_registration tx space ({endpoint; token} as registration : registration)
    ~credential_id ~expires_at ~now : bool Lwt.t =
  assert_authority tx space ;
  let space_uri = Space_uri.space_to_string space in
  let%lwt has_room =
    if%lwt has_registration tx.conn space registration then Lwt.return_true
    else
      let has_room () =
        let$! count = Queries.count_registrations space_uri tx.conn in
        Lwt.return (count < !max_registrations)
      in
      if%lwt has_room () then Lwt.return_true
      else
        let$! () =
          Queries.delete_expired_registrations ~space:space_uri ~now tx.conn
        in
        has_room ()
  in
  if not has_room then Lwt.return_false
  else
    let$! () =
      Queries.put_registration ~space:space_uri ~endpoint ~token ~credential_id
        ~expires_at tx.conn
    in
    Lwt.return_true

let list_registrations conn space : registration list Lwt.t =
  let$! rows =
    Queries.list_registrations (Space_uri.space_to_string space) conn
  in
  Lwt.return (List.map registration_of_row rows)

(* with the time when each expires *)
let list_active_registrations conn space ~now : (registration * int) list Lwt.t
    =
  let$! rows =
    Queries.list_active_registrations
      ~space:(Space_uri.space_to_string space)
      ~now conn
  in
  Lwt.return
    (List.map
       (fun (endpoint, token, expires_at) ->
         (registration_of_row (endpoint, token), expires_at) )
       rows )

(* the ones that have expired since this was last called. each has to be told once *)
let claim_expired_registrations tx space ~now : registration list Lwt.t =
  let$! rows =
    Queries.claim_expired_registrations
      ~space:(Space_uri.space_to_string space)
      ~now tx.conn
  in
  Lwt.return (List.map registration_of_row rows)

(* only if it had expired by [expired_by], if that's given *)
let delete_registration ?(expired_by = max_int) tx space
    ({endpoint; token} : registration) : unit Lwt.t =
  let$! () =
    Queries.delete_registration
      ~space:(Space_uri.space_to_string space)
      ~endpoint ~token ~expired_by tx.conn
  in
  Lwt.return_unit

(* the ones that were last renewed along with these credentials. returns them *)
let delete_registrations_by_credential tx space ids : registration list Lwt.t =
  let$! rows =
    Queries.delete_registrations_by_credential
      ~space:(Space_uri.space_to_string space)
      ~ids:(json_strings ids) tx.conn
  in
  Lwt.return (List.map registration_of_row rows)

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

let check_write ~collection ~rkey =
  if not (Util.Syntax.is_nsid collection) then
    Errors.invalid_request "invalid collection" ;
  if not (Util.Syntax.is_record_key rkey) then
    Errors.invalid_request "invalid rkey"

(* the authority of a space has to hear of every new state of the account's repo in it *)
let note_change tx (space : Space_uri.space) ({rev; hash} : repo) : unit Lwt.t =
  if space.authority = tx.store.did then
    put_writer tx space ~did:tx.store.did ~rev ~data:(Lthash.digest hash)
  else (
    tx.changed_elsewhere <- space :: tx.changed_elsewhere ;
    Lwt.return_unit )

(* the account's own spaces have to exist before it can have a repo in them. whether
   others do is up to somebody else *)
let assert_space_exists tx (space : Space_uri.space) : unit Lwt.t =
  if space.authority <> tx.store.did then Lwt.return_unit
  else
    match%lwt get_space tx.conn space with
    | Some (Active _) ->
        Lwt.return_unit
    | Some (Deleted _) | None ->
        space_not_found ()

type encoded = {cid: Cid.t; data: bytes; blobs: Cid.t list}

(* does some of the writes of a commit, whose operations are numbered from [first].
   what's needed for them is read and written all at once *)
let save_batch tx space ~rev ~indexed_at ~hash ~first (writes : write list) :
    Cid.t option list Lwt.t =
  let conn = tx.conn in
  let uri = Space_uri.space_to_string space in
  let%lwt writes =
    Lwt_list.map_s
      (fun write ->
        let collection, rkey, value =
          match write with
          | Create {collection; rkey; value} | Update {collection; rkey; value}
            ->
              (collection, rkey, Some value)
          | Delete {collection; rkey} ->
              (collection, rkey, None)
        in
        check_write ~collection ~rkey ;
        let encoded =
          Option.map
            (fun value ->
              let cid, data = encode ~collection value in
              let blobs =
                Util.find_blob_refs value
                |> List.map (fun ({ref; _} : Mist.Blob_ref.t) -> ref)
                |> List.sort_uniq Cid.compare
              in
              {cid; data; blobs} )
            value
        in
        let%lwt () =
          match encoded with
          | Some {data; _} when Bytes.length data > 16 * 1024 ->
              Lwt.pause ()
          | _ ->
              Lwt.return_unit
        in
        Lwt.return (write, collection ^ "/" ^ rkey, encoded) )
      writes
  in
  let%lwt stored =
    get_record_cids conn space (List.map (fun (_, path, _) -> path) writes)
  in
  let blobs =
    List.concat_map
      (function _, _, Some {blobs; _} -> blobs | _, _, None -> [])
      writes
  in
  let uploaded = Hashtbl.create 16 in
  let%lwt () =
    if List.is_empty blobs then Lwt.return_unit
    else
      let$! cids =
        Queries.get_uploaded_blobs
          (json_strings (List.map Cid.to_string blobs))
          conn
      in
      List.iter
        (fun cid -> Hashtbl.replace uploaded (Cid.to_string cid) ())
        cids ;
      Lwt.return_unit
  in
  (* what's at a path after the writes so far. there can be more than one for it *)
  let latest : (string, encoded option) Hashtbl.t = Hashtbl.create 16 in
  let cid_to_yojson = function
    | Some cid ->
        `String (Cid.to_string cid)
    | None ->
        `Null
  in
  let save idx (write, path, encoded) =
    let before = Hashtbl.find_opt latest path in
    let prev =
      match before with
      | Some before ->
          Option.map (fun {cid; _} -> cid) before
      | None ->
          String_map.find_opt path stored
    in
    ( match (write, prev) with
    | Create _, Some _ ->
        Errors.invalid_request ~name:"RecordAlreadyExists"
          ("record already exists: " ^ path)
    | (Update _ | Delete _), None ->
        Errors.invalid_request ~name:"RecordNotFound"
          ("record not found: " ^ path)
    | _ ->
        () ) ;
    Option.iter
      (fun {data; blobs; _} ->
        if Bytes.length data > Star.max_value_length then
          Errors.invalid_request ("record is too large: " ^ path) ;
        List.iter
          (fun blob ->
            let cid = Cid.to_string blob in
            if not (Hashtbl.mem uploaded cid) then
              Errors.invalid_request ~name:"BlobNotFound"
                ("could not find blob: " ^ cid) )
          blobs )
      encoded ;
    Option.iter (fun {blobs; _} -> release_blobs tx blobs) (Option.join before) ;
    let cid = Option.map (fun {cid; _} -> cid) encoded in
    let element cid = path ^ "/" ^ Cid.to_string cid in
    Option.iter (fun cid -> Lthash.remove hash (element cid)) prev ;
    Option.iter (fun cid -> Lthash.add hash (element cid)) cid ;
    Hashtbl.replace latest path encoded ;
    `List
      [`Int (first + idx); `String path; cid_to_yojson cid; cid_to_yojson prev]
  in
  let ops = List.mapi save writes in
  let%lwt old_refs =
    if String_map.is_empty stored then Lwt.return_nil
    else
      let$! refs =
        Queries.delete_blob_refs_at ~space:uri
          ~paths:(json_strings (List.map fst (String_map.bindings stored)))
          conn
      in
      release_blobs tx (List.map snd refs) ;
      Lwt.return refs
  in
  let%lwt () =
    if List.is_empty old_refs then Lwt.return_unit
    else
      let refs_at = Hashtbl.create 16 in
      List.iter
        (fun (path, blob) ->
          Hashtbl.replace refs_at path
            (blob :: Option.value (Hashtbl.find_opt refs_at path) ~default:[]) )
        old_refs ;
      let$! old =
        Queries.get_records_data ~space:uri
          ~paths:(json_strings (List.of_seq (Hashtbl.to_seq_keys refs_at)))
          conn
      in
      let data = Hashtbl.of_seq (List.to_seq old) in
      Hashtbl.iter
        (fun path refs ->
          User_store.count_refs tx.ref_changes ~sign:(-1)
            (Bytes.of_string
               (Option.value (Hashtbl.find_opt data path) ~default:"") )
            refs )
        refs_at ;
      Lwt.return_unit
  in
  let%lwt () =
    match
      List.filter
        (fun path ->
          match Hashtbl.find_opt latest path with
          | Some None ->
              true
          | Some (Some _) | None ->
              false )
        (List.map fst (String_map.bindings stored))
    with
    | [] ->
        Lwt.return_unit
    | deleted ->
        let$! () =
          Queries.delete_records_at ~space:uri ~paths:(json_strings deleted)
            conn
        in
        Lwt.return_unit
  in
  (* many can be the same, like the records of members *)
  let paths_by_cid : (string, encoded * string list) Hashtbl.t =
    Hashtbl.create 16
  in
  Hashtbl.iter
    (fun path encoded ->
      Option.iter
        (fun ({cid; _} as encoded) ->
          let key = Cid.to_string cid in
          let paths =
            Option.fold (Hashtbl.find_opt paths_by_cid key) ~none:[] ~some:snd
          in
          Hashtbl.replace paths_by_cid key (encoded, path :: paths) )
        encoded )
    latest ;
  let%lwt () =
    Hashtbl.to_seq_values paths_by_cid
    |> List.of_seq
    |> Lwt_list.iter_s (fun ({cid; data; _}, paths) ->
        let$! () =
          Queries.put_records ~space:uri ~paths:(json_strings paths) ~cid ~data
            ~rev ~indexed_at conn
        in
        Lwt.return_unit )
  in
  let%lwt () =
    if List.is_empty blobs then Lwt.return_unit
    else
      let refs =
        Hashtbl.fold
          (fun path encoded refs ->
            match encoded with
            | Some {blobs; data; _} ->
                User_store.count_refs tx.ref_changes ~sign:1 data blobs ;
                List.map
                  (fun blob ->
                    `List [`String path; `String (Cid.to_string blob)] )
                  blobs
                @ refs
            | None ->
                refs )
          latest []
      in
      tx.changed_blobs <- List.rev_append blobs tx.changed_blobs ;
      let$! () =
        Queries.put_blob_refs ~space:uri
          ~refs:(Yojson.Safe.to_string (`List refs))
          conn
      in
      Lwt.return_unit
  in
  let$! () =
    Queries.put_ops ~space:uri ~rev
      ~ops:(Yojson.Safe.to_string (`List ops))
      conn
  in
  Lwt.return
    (List.map
       (fun (_, _, encoded) -> Option.map (fun {cid; _} -> cid) encoded)
       writes )

(* a few milliseconds of work *)
let writes_per_batch = ref 250

(* does all of [writes] with a single new rev. the repo is created if it doesn't
   exist yet, but the space has to if it's one of the account's own. returns none if
   there's nothing to do *)
let apply_writes tx (space : Space_uri.space) (writes : write list) :
    commit option Lwt.t =
  if not (Space_uri.is_space space) then invalid_arg "invalid space" ;
  if List.is_empty writes then Lwt.return_none
  else
    let conn = tx.conn in
    let uri = Space_uri.space_to_string space in
    let%lwt () =
      if List.for_all (function Delete _ -> true | _ -> false) writes then
        Lwt.return_unit
      else assert_blobs_are_private tx
    in
    let%lwt () = assert_space_exists tx space in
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
    let rec save saved first = function
      | [] ->
          Lwt.return (List.concat (List.rev saved))
      | writes ->
          let%lwt cids =
            save_batch tx space ~rev ~indexed_at ~hash ~first
              (List.take !writes_per_batch writes)
          in
          save (cids :: saved)
            (first + List.length cids)
            (List.drop !writes_per_batch writes)
    in
    let%lwt cids = save [] 0 writes in
    let$! () = put_repo () in
    let repo = {rev; hash} in
    let%lwt () = note_change tx space repo in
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
      let%lwt () = note_change tx space repo in
      Lwt.return_some repo

(* imports of what an account had on another server *)

(* calls [save] with every batch of [items], which are sorted by [key], and with the
   range of keys that nothing else in it can have: they come after [after], and not after
   [upto]. the last range has no items *)
let iter_ranges ~key ~size items (save : after:string -> upto:string -> _) :
    unit Lwt.t =
  let rec go after batches =
    match%lwt batches () with
    | Lwt_seq.Nil ->
        save ~after ~upto:(snd all_paths) []
    | Cons (batch, rest) ->
        let upto = key (List.nth batch (List.length batch - 1)) in
        let%lwt () = save ~after ~upto batch in
        go upto rest
  in
  go ""
    (Util.in_batches items ~max_length:!writes_per_batch ~max_size:(1024 * 1024)
       ~size )

(* saves [records] at once, whatever is at their paths *)
let put_imported_records tx space ~rev ~indexed_at
    (records : imported_record list) : unit Lwt.t =
  let uri = Space_uri.space_to_string space in
  let _, rows =
    List.fold_left_map
      (fun start ({path; cid; data; _} : imported_record) ->
        let length = Bytes.length data in
        ( start + length
        , `List
            [`String path; `String (Cid.to_string cid); `Int start; `Int length]
        ) )
      0 records
  in
  let$! () =
    Queries.import_records ~space:uri ~rev ~indexed_at
      ~records:(Yojson.Safe.to_string (`List rows))
      ~data:
        (Bytes.concat Bytes.empty
           (List.map (fun ({data; _} : imported_record) -> data) records) )
      tx.conn
  in
  let refs =
    List.concat_map
      (fun ({path; blobs; _} : imported_record) ->
        tx.changed_blobs <- List.rev_append blobs tx.changed_blobs ;
        List.map
          (fun blob -> `List [`String path; `String (Cid.to_string blob)])
          blobs )
      records
  in
  if List.is_empty refs then Lwt.return_unit
  else
    let$! () =
      Queries.put_blob_refs ~space:uri
        ~refs:(Yojson.Safe.to_string (`List refs))
        tx.conn
    in
    Lwt.return_unit

(* replaces the account's repo in a space with [records], which are sorted by their
   paths. what's in one of the collections [keep] stays as it is, and can't be one of
   them. the log goes, so anyone who's reading the repo has to start over.

   the blobs that they use don't have to be here yet, since they're only uploaded after
   this. [previous] is the last rev that the repo had on the other server *)
let import_records tx (space : Space_uri.space) ~keep ~previous
    (records : imported_record Lwt_seq.t) : repo Lwt.t =
  if not (Space_uri.is_space space) then invalid_arg "invalid space" ;
  let conn = tx.conn in
  let uri = Space_uri.space_to_string space in
  let%lwt () = assert_space_exists tx space in
  let%lwt () = assert_blobs_are_private tx in
  let%lwt current = get_repo conn space in
  let rev =
    Tid.next (max previous (Option.map (fun ({rev; _} : repo) -> rev) current))
  in
  let hash = Lthash.create () in
  let add path cid = Lthash.add hash (path ^ "/" ^ Cid.to_string cid) in
  let put_repo () =
    Queries.put_repo ~space:uri ~rev ~hash:(Lthash.to_state hash) conn
  in
  (* records can only be added to a repo that exists *)
  let$! () = put_repo () in
  let indexed_at = Util.Time.now_ms () in
  let paths_of = List.map (fun ({path; _} : imported_record) -> path) in
  let save ~after ~upto records =
    let%lwt stored = get_record_cids conn space (paths_of records) in
    let unchanged, changed =
      List.partition
        (fun ({path; cid; _} : imported_record) ->
          add path cid ;
          Option.fold
            (String_map.find_opt path stored)
            ~none:false ~some:(Cid.equal cid) )
        records
    in
    let keep = json_strings keep in
    let$! blobs =
      Queries.delete_other_blob_refs ~space:uri ~after ~upto ~keep
        ~paths:(json_strings (paths_of unchanged))
        conn
    in
    release_blobs tx blobs ;
    let$! () =
      Queries.delete_other_records ~space:uri ~after ~upto ~keep
        ~paths:(json_strings (paths_of records))
        conn
    in
    if List.is_empty changed then Lwt.return_unit
    else put_imported_records tx space ~rev ~indexed_at changed
  in
  let%lwt () =
    iter_ranges records save
      ~key:(fun ({path; _} : imported_record) -> path)
      ~size:(fun ({data; _} : imported_record) -> Bytes.length data)
  in
  let rec add_kept collection cursor =
    let limit = 1000 in
    let%lwt kept =
      list_records conn space ~collection ?cursor ~with_data:false ~limit
    in
    List.iter (fun ({path; cid; _} : record) -> add path cid) kept ;
    if List.compare_length_with kept limit < 0 then Lwt.return_unit
    else
      add_kept collection
        (Option.map (fun ({path; _} : record) -> path) (Mist.Util.last kept))
  in
  let%lwt () =
    Lwt_list.iter_s (fun collection -> add_kept collection None) keep
  in
  let$! () = Queries.clear_ops uri conn in
  let$! () = put_repo () in
  let repo = {rev; hash} in
  let%lwt () = note_change tx space repo in
  Lwt.return repo

(* the account goes on with the repo that it has here, instead of the one that it had on
   another server, where [previous] was its last rev. that one could've had anything in it,
   so anyone who's reading the repo has to start over *)
let renew_repo tx space ~previous : unit Lwt.t =
  match%lwt get_repo tx.conn space with
  | None ->
      Lwt.return_unit
  | Some {rev; hash} ->
      let uri = Space_uri.space_to_string space in
      let rev = Tid.next (max previous (Some rev)) in
      let$! () = Queries.clear_ops uri tx.conn in
      let$! () =
        Queries.put_repo ~space:uri ~rev ~hash:(Lthash.to_state hash) tx.conn
      in
      note_change tx space {rev; hash}

(* the same for who has written to one of the account's own spaces. [latest] is the last
   rev that the space had on the other server. apps that know it from there ask for what's
   newer than that, and get all of them. nobody is told about it *)
let renew_writers tx space ~latest : unit Lwt.t =
  assert_authority tx space ;
  let uri = Space_uri.space_to_string space in
  let limit = 500 in
  let rec renew ~cursor ~upto previous =
    let%lwt writers = list_writers tx.conn space ~cursor ~limit in
    let writers =
      List.filter (fun ({space_rev; _} : writer) -> space_rev <= upto) writers
    in
    let previous, renewed =
      List.fold_left_map
        (fun previous ({did; _} : writer) ->
          let rev = Tid.next previous in
          (Some rev, `List [`String did; `String rev]) )
        previous writers
    in
    let$! () =
      Queries.put_space_revs ~space:uri
        ~writers:(Yojson.Safe.to_string (`List renewed))
        tx.conn
    in
    match Mist.Util.last writers with
    | Some {space_rev; _} when List.compare_length_with writers limit >= 0 ->
        renew ~cursor:space_rev ~upto previous
    | _ ->
        Lwt.return_unit
  in
  match%lwt get_space_rev tx.conn space with
  | None ->
      Lwt.return_unit
  | Some rev ->
      renew ~cursor:"" ~upto:rev (max latest (Some rev))

(* tells the apps that are registered for a space which had the rev [before] about the last
   one of its changes since. that shows them if they've missed others, and they ask for all
   of them *)
let add_last_update tx space ~before : unit Lwt.t =
  let$! latest =
    Queries.list_latest_writers
      ~space:(Space_uri.space_to_string space)
      ~limit:2 tx.conn
  in
  let is_new ({space_rev; _} : writer) = Some space_rev > before in
  ( match List.map writer_of_row latest with
  | writer :: rest when is_new writer ->
      let previous =
        match rest with
        | [other] when is_new other ->
            Some other.space_rev
        | _ ->
            before
      in
      add_update tx space writer ~previous
  | _ ->
      () ) ;
  Lwt.return_unit

(* makes [writers], which are sorted by their dids, the only ones of a space. [latest] is
   the last rev that the space had on the other server.

   apps ask for what's newer than the last rev that they know, which can be from there or
   from here. so whatever can be new to some of them gets a new rev, and everything else
   keeps the one that it has.

   this server can already have been told about a writer that the other one doesn't know,
   if the account's identity points here. so whoever wrote after the rev [keep_after] that
   the space had here stays *)
let import_writers ?(keep_after = "") tx (space : Space_uri.space) ~latest
    (writers : imported_writer Lwt_seq.t) : unit Lwt.t =
  assert_authority tx space ;
  let conn = tx.conn in
  let uri = Space_uri.space_to_string space in
  let%lwt before = get_space_rev conn space in
  let last_rev = ref (max before latest) in
  let next_rev () =
    let rev = Tid.next !last_rev in
    last_rev := Some rev ;
    rev
  in
  let removed_at = Util.Time.now_ms () in
  (* what's known about the account's own repo comes from the repo, if it's here *)
  let%lwt own_repo = get_repo conn space in
  let is_own did = Option.is_some own_repo && did = space.authority in
  let rec remove_others ~after ~upto dids =
    let limit = 250 in
    let$! others =
      Queries.list_other_writers ~space:uri ~after ~upto ~keep_after
        ~dids:(json_strings dids) ~limit conn
    in
    let removed =
      List.filter_map
        (fun did ->
          if is_own did then None
          else Some (`List [`String did; `String (next_rev ())]) )
        others
    in
    let$! () =
      Queries.remove_writers ~space:uri ~removed_at
        ~writers:(Yojson.Safe.to_string (`List removed))
        conn
    in
    match Mist.Util.last others with
    | Some last when List.compare_length_with others limit >= 0 ->
        remove_others ~after:last ~upto dids
    | _ ->
        Lwt.return_unit
  in
  let save ~after ~upto (writers : imported_writer list) =
    let dids = List.map (fun ({did; _} : imported_writer) -> did) writers in
    let%lwt () = remove_others ~after ~upto dids in
    let$! present =
      Queries.get_present_writers ~space:uri ~dids:(json_strings dids) conn
    in
    let find_present did =
      List.find_map
        (fun (known, repo_rev, data, space_rev) ->
          if known = did then
            Some ({did; repo_rev; data; space_rev} : imported_writer)
          else None )
        present
    in
    let changed =
      List.filter_map
        (fun ({did; repo_rev; data; space_rev} as writer : imported_writer) ->
          match find_present did with
          | _ when is_own did ->
              None
          (* apps know what the other server had up to [latest], but not this *)
          | Some known when known.repo_rev > repo_rev ->
              if Some known.space_rev > latest then None
              else Some {known with space_rev= next_rev ()}
          (* apps can have asked for what's newer than a rev between the two *)
          | Some known
            when known.repo_rev = repo_rev
                 && Bytes.equal known.data data
                 && known.space_rev >= space_rev ->
              None
          | _ when Option.fold before ~none:true ~some:(( > ) space_rev) ->
              Some writer
          | _ ->
              Some {writer with space_rev= next_rev ()} )
        writers
    in
    if List.is_empty changed then Lwt.return_unit
    else
      let$! () =
        Queries.import_writers ~space:uri
          ~writers:
            (Yojson.Safe.to_string
               (`List
                  (List.map
                     (fun ({did; repo_rev; space_rev; _} : imported_writer) ->
                       `List [`String did; `String repo_rev; `String space_rev] )
                     changed ) ) )
          ~data:
            (Bytes.concat Bytes.empty
               (List.map (fun ({data; _} : imported_writer) -> data) changed) )
          conn
      in
      Lwt.return_unit
  in
  let%lwt () =
    iter_ranges writers save
      ~key:(fun ({did; _} : imported_writer) -> did)
      ~size:(Fun.const 0)
  in
  let$! duplicate = Queries.get_duplicate_space_rev uri conn in
  if Option.is_some duplicate then
    Errors.invalid_request ~name:"InvalidSpaceMeta"
      "two writers have the same spaceRev" ;
  let%lwt () = add_last_update tx space ~before in
  match own_repo with
  | None ->
      Lwt.return_unit
  | Some {rev; hash} ->
      let data = Lthash.digest hash in
      let$! known =
        Queries.get_present_writers ~space:uri
          ~dids:(json_strings [space.authority])
          conn
      in
      if
        List.exists
          (fun (_, known_rev, known_data, _) ->
            known_rev = rev && Bytes.equal known_data data )
          known
      then Lwt.return_unit
      else put_writer tx space ~did:space.authority ~rev ~data

(* what's only kept for a while. see retention.ml. everything here is done a bit at a
   time, so that the account's other requests don't have to wait for long *)

type outdated =
  | Log  (** operations of the account's own repo in a space *)
  | Removed_writers
  | Deleted_space

(* everything with a rev before this is from before [ms]. tids can't be from before 1970 *)
let rev_at ms =
  Mist.Tid.of_timestamp_ms ~clockid:0 (Int64.of_int (Int.max 0 ms))

(* the spaces that have something in them which isn't needed anymore: operations with a rev
   before [log_start], writers that were removed by [removed_by], and spaces that were
   deleted by [deleted_by]. this is also for databases that aren't up to date *)
let list_outdated ~log_start ~removed_by ~deleted_by conn :
    ((string * outdated) list, Caqti_error.t) Lwt_result.t =
  let open Lwt_result.Syntax in
  let* tables = User_store.Queries.count_tables ~name:"space_op" conn in
  if tables = 0 then Lwt.return_ok []
  else
    let* rows =
      Queries.list_outdated ~log_start ~removed_by
        ~removed_by_rev:(rev_at removed_by) ~deleted_by
        ~deleted_by_rev:(rev_at deleted_by) conn
    in
    Lwt.return_ok
      (List.map
         (fun (space, kind) ->
           ( space
           , match kind with
             | "log" ->
                 Log
             | "writers" ->
                 Removed_writers
             | _ ->
                 Deleted_space ) )
         rows )

(* forgets at most [limit] operations with a rev before [before], starting with the oldest
   ones. whoever would need them has to read the whole repo. returns whether there are
   more *)
let forget_ops tx space ~before ~limit : bool Lwt.t =
  let space = Space_uri.space_to_string space in
  let$! last = Queries.get_nth_op ~space ~before ~n:limit tx.conn in
  match last with
  | Some (rev, idx) ->
      let$! () = Queries.delete_ops_upto ~space ~rev ~idx tx.conn in
      Lwt.return_true
  | None ->
      let$! () = Queries.delete_ops_before ~space ~before tx.conn in
      Lwt.return_false

(* forgets at most [limit] writers that were removed by [removed_by], in the order of their
   dids. returns the last one if there can be more, which the next call goes on after *)
let forget_removed_writers ?(cursor = "") tx space ~removed_by ~limit :
    string option Lwt.t =
  assert_authority tx space ;
  let space = Space_uri.space_to_string space in
  let$! dids =
    Queries.list_removed_writers ~space ~after:cursor ~removed_by
      ~removed_by_rev:(rev_at removed_by) ~limit tx.conn
  in
  let$! () = Queries.delete_writers ~space ~dids:(json_strings dids) tx.conn in
  Lwt.return
    ( if List.compare_length_with dids limit < 0 then None
      else Mist.Util.last dids )

(* forgets that there was a space, if it was deleted by [deleted_by]. returns false if it
   wasn't, or if it exists again. if its rev is from later than that, it's still needed,
   because the space would start with an earlier one if it was made again *)
let forget_deleted_space tx space ~deleted_by : bool Lwt.t =
  assert_authority tx space ;
  let$! deleted =
    Queries.delete_deleted_space
      ~uri:(Space_uri.space_to_string space)
      ~deleted_by ~deleted_by_rev:(rev_at deleted_by) tx.conn
  in
  Lwt.return (Option.is_some deleted)
