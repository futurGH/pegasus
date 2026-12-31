open Lwt.Infix
open Util.Rapper
open Util.Syntax
module Block_map = Mist.Storage.Block_map
module Lex = Mist.Lex
module Tid = Mist.Tid

module Types = struct
  open struct
    let cid_link_of_yojson = function
      | `Assoc link ->
          link |> List.assoc "$link" |> Cid.of_yojson
          |> Result.map (fun cid -> Some cid)
      | `Null ->
          Ok None
      | _ ->
          Error "commit prev not a valid cid"

    let cid_link_to_yojson = function
      | Some cid ->
          Cid.to_yojson cid
      | None ->
          `Null
  end

  type commit =
    { did: string
    ; version: int (* always 3 *)
    ; data: Cid.t [@of_yojson Cid.of_yojson] [@to_yojson Cid.to_yojson]
    ; rev: Tid.t
    ; prev: Cid.t option
          [@of_yojson cid_link_of_yojson] [@to_yojson cid_link_to_yojson] }
  [@@deriving yojson]

  type signed_commit =
    { did: string
    ; version: int (* always 3 *)
    ; data: Cid.t [@of_yojson Cid.of_yojson] [@to_yojson Cid.to_yojson]
    ; rev: Tid.t
    ; prev: Cid.t option
          [@of_yojson cid_link_of_yojson] [@to_yojson cid_link_to_yojson]
    ; signature: bytes
          [@key "sig"]
          [@of_yojson
            fun x ->
              match Dag_cbor.of_yojson x with
              | `Bytes b ->
                  Ok b
              | _ ->
                  Error "commit sig not a valid bytes value"]
          [@to_yojson fun x -> Dag_cbor.to_yojson (`Bytes x)] }
  [@@deriving yojson]

  type block = {cid: Cid.t; data: Blob.t}

  (* what there is where a record was looked for *)
  type stored_record =
    | Stored of block
    | Too_large  (** it's there, but it can't be read *)
    | Not_found

  type record = {path: string; cid: Cid.t; value: Lex.repo_record; since: Tid.t}

  type blob = {cid: Cid.t; mimetype: string; storage: Blob_store.storage}

  (* for a file that can be too large for the memory *)
  type open_blob =
    { cid: Cid.t
    ; mimetype: string
    ; contents: Util.Contents.t
    ; storage: Blob_store.storage }

  type blob_with_contents =
    {cid: Cid.t; mimetype: string; data: Blob.t; storage: Blob_store.storage}
end

open Types

(* how long a claimed file can take to be deleted, in ms. s3 can still act on a
   request that we gave up on, but refuses one that was signed more than 15 minutes
   ago. that's half an hour if our clock is wrong, so this has to be a lot longer *)
let claim_duration = 2 * Util.Time.hour

module Queries = struct
  let json_of_cids cids =
    Yojson.Safe.to_string
      (`List (List.map (fun cid -> `String (Cid.to_string cid)) cids))

  (* mst block storage *)
  let get_block cid =
    [%rapper
      get_opt
        {sql| SELECT @CID{cid}, @Blob{data} FROM mst WHERE cid = %CID{cid} |sql}
        record_out]
      ~cid

  let get_blocks cids =
    [%rapper
      get_many
        {sql| SELECT @CID{cid}, @Blob{data} FROM mst WHERE cid IN (%list{%CID{cids}}) |sql}
        record_out]
      ~cids

  (* the blocks that are there, with their places in a list of cids, and in that order.
     sqlite follows the order of a CROSS JOIN *)
  let get_blocks_in_order =
    Caqti_request.Infix.(Caqti_type.(string ->* t2 int string))
      {sql| SELECT wanted.key, mst.data
            FROM json_each(?) AS wanted
            CROSS JOIN mst ON mst.cid = wanted.value
      |sql}

  let has_block cid =
    [%rapper
      get_opt {sql| SELECT @CID{cid} FROM mst WHERE cid = %CID{cid} |sql}]
      ~cid

  let put_block cid block =
    [%rapper
      get_opt
        {sql| INSERT INTO mst (cid, data) VALUES (%CID{cid}, %Blob{block}) ON CONFLICT DO NOTHING RETURNING @CID{cid} |sql}]
      ~cid ~block

  (* see Bulk.pack *)
  let put_blocks =
    [%rapper
      execute
        {sql| INSERT INTO mst (cid, data)
              SELECT json_extract(value, '$[0]'),
                CAST(substr(%Octets{data}, json_extract(value, '$[1]') + 1,
                  json_extract(value, '$[2]')) AS TEXT)
              FROM json_each(%string{blocks}) WHERE TRUE
              ON CONFLICT DO NOTHING
        |sql}]

  let delete_block cid =
    [%rapper execute {sql| DELETE FROM mst WHERE cid = %CID{cid} |sql}] ~cid

  let delete_blocks cids =
    [%rapper
      get_many
        {sql| DELETE FROM mst WHERE cid IN (%list{%CID{cids}}) RETURNING @CID{cid} |sql}]
      ~cids

  let clear_mst = [%rapper execute {sql| DELETE FROM mst |sql}] ()

  (* mst misc *)
  let count_blocks =
    [%rapper get_one {sql| SELECT @int{COUNT(*)} FROM mst |sql}]

  (* repo commit *)
  let count_tables =
    [%rapper
      get_one
        {sql| SELECT @int{COUNT(*)} FROM sqlite_master
              WHERE type = 'table' AND name = %string{name}
        |sql}]

  let get_commit =
    [%rapper
      get_opt
        {sql| SELECT @CID{cid}, @Blob{data}
            FROM repo_commit WHERE id = 0
      |sql}]
      ()

  let put_commit cid data =
    [%rapper
      execute
        {sql| INSERT INTO repo_commit (id, cid, data)
            VALUES (0, %CID{cid}, %Blob{data})
            ON CONFLICT(id) DO UPDATE SET
              cid = excluded.cid,
              data = excluded.data
      |sql}]
      ~cid ~data

  (* record storage *)
  let get_record_cid =
    [%rapper
      get_opt
        {sql| SELECT @CID{cid} FROM records WHERE path = %string{path} |sql}]

  let get_all_record_cids =
    [%rapper get_many {sql| SELECT @string{path}, @CID{cid} FROM records |sql}]
      ()

  let get_record =
    [%rapper
      get_opt
        {sql| SELECT @CID{cid}, @Blob{data}, @string{since} FROM records WHERE path = %string{path} |sql}]

  (* one record for each cid. accounts can have thousands of records with the same
     content, and going through all of them each time would take seconds *)
  let get_records_by_cids cids =
    [%rapper
      get_many
        {sql| SELECT @CID{records.cid}, @Blob{records.data}
              FROM (SELECT DISTINCT value FROM json_each(%string{cids})) AS wanted
              JOIN records ON records.rowid = (
                SELECT rowid FROM records WHERE cid = wanted.value LIMIT 1
              )
        |sql}
        record_out]
      ~cids:(json_of_cids cids)

  (* like [get_blocks_in_order] *)
  let get_records_in_order =
    Caqti_request.Infix.(Caqti_type.(string ->* t2 int string))
      {sql| SELECT wanted.key, records.data
            FROM json_each(?) AS wanted
            CROSS JOIN records ON records.rowid = (
              SELECT rowid FROM records WHERE cid = wanted.value LIMIT 1
            )
      |sql}

  let list_missing_blocks cids =
    [%rapper
      get_many
        {sql| SELECT wanted.value AS @CID{cid}
              FROM json_each(%string{cids}) AS wanted
              WHERE NOT EXISTS (SELECT 1 FROM mst WHERE cid = wanted.value)
              AND NOT EXISTS (SELECT 1 FROM records WHERE cid = wanted.value)
        |sql}]
      ~cids:(json_of_cids cids)

  (* in bytes. they're saved as text, so without the cast, it'd count characters, and
     only up to the first one that's zero *)
  let list_record_sizes paths =
    [%rapper
      get_many
        {sql| SELECT @CID{cid}, @int{LENGTH(CAST(data AS BLOB))} FROM records
              WHERE path IN (SELECT value FROM json_each(%string{paths}))
        |sql}]
      ~paths:
        (Yojson.Safe.to_string
           (`List (List.map (fun path -> `String path) paths)) )

  (* what's on a page, without the records themselves. see read_records *)
  let list_records =
    [%rapper
      get_many
        {sql| SELECT @string{path}, @string{since} FROM records
              WHERE path LIKE %string{collection} || '/' || '%'
              AND (since || path < %string{cursor} OR %string{cursor} = '')
              ORDER BY since DESC, path DESC LIMIT %int{limit}
        |sql}]

  let count_records =
    [%rapper get_one {sql| SELECT @int{COUNT(*)} FROM records |sql}]

  let list_collections =
    [%rapper
      get_many
        {sql| SELECT DISTINCT SUBSTR(path, 1, INSTR(path, '/') - 1) AS @string{collection} FROM records |sql}]
      ()

  let list_records_reverse =
    [%rapper
      get_many
        {sql| SELECT @string{path}, @string{since} FROM records
              WHERE path LIKE %string{collection} || '/' || '%'
              AND (since || path > %string{cursor} OR %string{cursor} = '')
              ORDER BY since ASC, path ASC LIMIT %int{limit}
        |sql}]

  (* the records at the paths in a list, in the same order. if there's none at one of
     them, its cid is null. the data is null if it's too large, which has another limit
     for the first few. see [read_until_full] *)
  let read_records =
    let open Caqti_request.Infix in
    let open Caqti_type in
    (t2 (t3 int int int) string ->* t2 (option CID.t) (option Blob.t))
      {sql| SELECT record.cid,
              CASE WHEN length(CAST(record.data AS BLOB))
                  <= CASE WHEN wanted.key < ? THEN ? ELSE ? END
                THEN record.data END
            FROM json_each(?) AS wanted
            LEFT JOIN records AS record ON record.path = wanted.value
      |sql}

  let put_record =
    [%rapper
      execute
        {sql| INSERT INTO records (path, cid, data, since)
              VALUES (%string{path}, %CID{cid}, %Blob{data}, %string{since})
              ON CONFLICT (path) DO UPDATE SET cid = excluded.cid, data = excluded.data, since = excluded.since
        |sql}]

  (* see Bulk.pack *)
  let put_records =
    [%rapper
      execute
        {sql| INSERT INTO records (path, cid, since, data)
              SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]'),
                json_extract(value, '$[2]'),
                CAST(substr(%Octets{data}, json_extract(value, '$[3]') + 1,
                  json_extract(value, '$[4]')) AS TEXT)
              FROM json_each(%string{records}) WHERE TRUE
              ON CONFLICT (path) DO UPDATE SET cid = excluded.cid, data = excluded.data, since = excluded.since
        |sql}]

  let delete_record path =
    [%rapper execute {sql| DELETE FROM records WHERE path = %string{path} |sql}]
      ~path

  let clear_records = [%rapper execute {sql| DELETE FROM records |sql}] ()

  let get_blob =
    [%rapper
      get_opt
        {sql| SELECT @CID{cid}, @string{mimetype}, @string{storage}, @string?{s3_key}
              FROM blobs WHERE cid = %CID{cid}
        |sql}]

  let list_blobs =
    [%rapper
      get_many
        {sql| SELECT @CID{cid} FROM blobs WHERE cid > %string{cursor} ORDER BY cid LIMIT %int{limit} |sql}]

  (* until backfill_blob_refs has run, a blob without refs might still be used by
     an old record, so every blob is treated as public like it was before *)
  let get_public_blob =
    [%rapper
      get_opt
        {sql| SELECT @CID{cid}, @string{mimetype}, @string{storage}, @string?{s3_key}
              FROM blobs
              WHERE cid = %CID{cid}
              AND (
                EXISTS (
                  SELECT 1 FROM blobs_records WHERE blob_cid = blobs.cid
                )
                OR NOT EXISTS (
                  SELECT 1 FROM schema_migrations
                  WHERE name = 'backfill_blob_refs'
                )
              )
        |sql}]

  let list_public_blobs =
    [%rapper
      get_many
        {sql| SELECT @CID{cid} FROM blobs
              WHERE cid > %string{cursor}
              AND (
                EXISTS (
                  SELECT 1 FROM blobs_records WHERE blob_cid = blobs.cid
                )
                OR NOT EXISTS (
                  SELECT 1 FROM schema_migrations
                  WHERE name = 'backfill_blob_refs'
                )
              )
              ORDER BY cid
              LIMIT %int{limit}
        |sql}]

  let list_public_blobs_since =
    [%rapper
      get_many
        {sql|
          SELECT @CID{cid}
          FROM blobs
          WHERE cid > %string{cursor}
            AND (
              SELECT MIN(records.since)
              FROM blobs_records
              JOIN records ON records.path = blobs_records.record_path
              WHERE blobs_records.blob_cid = blobs.cid
            ) > %string{since}
          ORDER BY cid
          LIMIT %int{limit}
        |sql}]

  (* records can only contain a blob if they contain the text "mimeType", or, for
     malformed ones, a raw cid (see find_raw_cids). data is stored as either text
     or a blob, depending on what wrote it *)
  let list_records_with_blobs =
    [%rapper
      get_many
        {sql| SELECT @string{records.path},
                CAST(records.data AS TEXT) AS @Blob{data}
              FROM (
                SELECT id,
                  row_number() OVER (ORDER BY path) AS place,
                  sum(size) OVER (ORDER BY path ROWS UNBOUNDED PRECEDING)
                    AS total
                FROM (
                  SELECT rowid AS id, path, length(CAST(data AS BLOB)) AS size
                  FROM records
                  WHERE path > %string{cursor}
                  AND (
                    instr(CAST(data AS BLOB), CAST('mimeType' AS BLOB)) > 0
                    OR instr(CAST(data AS BLOB), CAST('bafkrei' AS BLOB)) > 0
                    OR instr(CAST(data AS BLOB), X'0001551220') > 0
                  )
                  ORDER BY path
                  LIMIT %int{limit}
                ) AS page
              ) AS sizes
              JOIN records ON records.rowid = sizes.id
              WHERE place = 1 OR total <= %int{max_size}
              ORDER BY records.path
        |sql}]

  (* only ones that were uploaded. there can be many more refs than those *)
  let list_referenced_blobs =
    [%rapper
      get_many
        {sql| SELECT @CID{cid} FROM blobs
              WHERE EXISTS (
                SELECT 1 FROM blobs_records WHERE blob_cid = blobs.cid
              )
        |sql}]
      ()

  (* neither by a record nor in a space *)
  let list_unused_blobs =
    [%rapper
      get_many
        {sql| SELECT @CID{cid} FROM blobs
              WHERE NOT EXISTS (
                SELECT 1 FROM blobs_records WHERE blob_cid = blobs.cid
              )
              AND NOT EXISTS (
                SELECT 1 FROM space_record_blob WHERE blob_cid = blobs.cid
              )
        |sql}]
      ()

  let add_dropped_blobs cids =
    [%rapper
      execute
        {sql| INSERT INTO dropped_blob (cid)
              SELECT cid FROM blobs WHERE cid IN (%list{%CID{cids}})
              ON CONFLICT DO NOTHING
        |sql}]
      ~cids

  let list_dropped_blobs =
    [%rapper get_many {sql| SELECT @CID{cid} FROM dropped_blob |sql}] ()

  (* like delete_unreferenced_blobs, not until backfill_blob_refs has run *)
  let clear_dropped_blobs =
    [%rapper
      execute
        {sql| DELETE FROM dropped_blob
              WHERE EXISTS (
                SELECT 1 FROM schema_migrations
                WHERE name = 'backfill_blob_refs'
              )
        |sql}]
      ()

  let list_records_with_blob =
    [%rapper
      get_many
        {sql| SELECT CAST(records.data AS TEXT) AS @Blob{data}
              FROM blobs_records
              JOIN records ON records.path = blobs_records.record_path
              WHERE blobs_records.blob_cid = %CID{cid}
              ORDER BY records.path
              LIMIT 20
        |sql}]

  let list_missing_blobs =
    [%rapper
      get_many
        {sql|
          SELECT @string{MIN(record_path)}, @CID{blob_cid}
          FROM blobs_records
          WHERE NOT EXISTS (
            SELECT 1 FROM blobs WHERE cid = blobs_records.blob_cid
          )
          AND blob_cid > %string{cursor}
          GROUP BY blob_cid
          ORDER BY blob_cid
          LIMIT %int{limit}
        |sql}]

  (* also the ones that the account's repos in spaces use *)
  let list_all_missing_blobs =
    [%rapper
      get_many
        {sql|
          SELECT @CID{blob_cid} FROM blobs_records
          WHERE blob_cid > %string{cursor}
          AND NOT EXISTS (
            SELECT 1 FROM blobs WHERE cid = blobs_records.blob_cid
          )
          UNION
          SELECT blob_cid FROM space_record_blob
          WHERE blob_cid > %string{cursor}
          AND NOT EXISTS (
            SELECT 1 FROM blobs WHERE cid = space_record_blob.blob_cid
          )
          ORDER BY blob_cid
          LIMIT %int{limit}
        |sql}]

  let count_all_missing_blobs =
    [%rapper
      get_one
        {sql|
          SELECT count(*) AS @int{count} FROM (
            SELECT blob_cid FROM blobs_records
            WHERE blob_cid > %string{cursor}
            AND NOT EXISTS (
              SELECT 1 FROM blobs WHERE cid = blobs_records.blob_cid
            )
            UNION
            SELECT blob_cid FROM space_record_blob
            WHERE blob_cid > %string{cursor}
            AND NOT EXISTS (
              SELECT 1 FROM blobs WHERE cid = space_record_blob.blob_cid
            )
          ) AS missing
        |sql}]

  let list_spaces_with_blob cid =
    [%rapper
      get_many
        {sql| SELECT DISTINCT @string{space} FROM space_record_blob
              WHERE blob_cid = %CID{cid}
              ORDER BY space
              LIMIT %int{limit}
        |sql}]
      ~cid

  let count_blobs =
    [%rapper get_one {sql| SELECT @int{COUNT(*)} FROM blobs |sql}]

  let count_referenced_blobs =
    [%rapper
      get_one
        {sql| SELECT @int{COUNT(DISTINCT blob_cid)} FROM blobs_records
        |sql}]

  let count_imported_blobs =
    [%rapper
      get_one
        {sql| SELECT @int{COUNT(DISTINCT blob_cid)}
              FROM blobs_records
              WHERE EXISTS (
                SELECT 1 FROM blobs WHERE cid = blobs_records.blob_cid
              )
        |sql}]

  let count_missing_blobs =
    [%rapper
      get_one
        {sql| SELECT @int{COUNT(DISTINCT blob_cid)}
              FROM blobs_records
              WHERE blob_cid > %string{cursor}
              AND NOT EXISTS (
                SELECT 1 FROM blobs WHERE cid = blobs_records.blob_cid
              )
        |sql}]

  let put_blob cid mimetype (storage, s3_key) =
    [%rapper
      get_one
        {sql| INSERT INTO blobs (cid, mimetype, storage, s3_key)
              VALUES (%CID{cid}, %string{mimetype}, %string{storage}, %string?{s3_key})
              ON CONFLICT (cid) DO UPDATE SET mimetype = excluded.mimetype,
                storage = excluded.storage, s3_key = excluded.s3_key
              RETURNING @CID{cid}
        |sql}]
      ~cid ~mimetype ~storage ~s3_key

  let delete_blob cid =
    [%rapper
      get_opt
        {sql| DELETE FROM blobs WHERE cid = %CID{cid}
              RETURNING @string{storage}, @string?{s3_key}
        |sql}]
      ~cid

  let list_s3_blobs =
    [%rapper
      get_many
        {sql| SELECT @CID{cid} FROM blobs
              WHERE storage = 's3' AND cid > %string{cursor}
              ORDER BY cid
              LIMIT %int{limit}
        |sql}]

  let list_local_blobs =
    [%rapper
      get_many
        {sql| SELECT @CID{cid} FROM blobs
              WHERE storage = 'local' AND cid > %string{cursor}
              ORDER BY cid
              LIMIT %int{limit}
        |sql}]

  (* also finds what uses blobs that were never uploaded *)
  let get_blob_usage cid =
    [%rapper
      get_one
        {sql| SELECT @string?{mimetype}, @string?{storage}, @string?{s3_key},
                EXISTS (
                  SELECT 1 FROM blobs_records WHERE blob_cid = wanted.cid
                ) AS @int{is_public},
                EXISTS (
                  SELECT 1 FROM space_record_blob WHERE blob_cid = wanted.cid
                ) AS @int{is_in_space},
                EXISTS (
                  SELECT 1 FROM new_upload WHERE cid = wanted.cid
                ) AS @int{is_new_upload}
              FROM (SELECT %CID{cid} AS cid) AS wanted
              LEFT JOIN blobs ON blobs.cid = wanted.cid
        |sql}]
      ~cid

  (* the ones that better_storage has another place for *)
  let list_misplaced_blobs ~has_cdn =
    [%rapper
      get_many
        {sql| SELECT @CID{cid} FROM blobs
              WHERE %int{has_cdn} = 1
              AND storage = 's3'
              AND s3_key IS NOT NULL
              AND EXISTS (
                SELECT 1 FROM blobs_records WHERE blob_cid = blobs.cid
              )
              UNION ALL
              SELECT cid FROM blobs
              WHERE cid IN (
                SELECT blob_cid FROM space_record_blob
                UNION ALL
                SELECT cid FROM new_upload
              )
              AND storage = 's3'
              AND s3_key IS NULL
              AND NOT EXISTS (
                SELECT 1 FROM blobs_records WHERE blob_cid = blobs.cid
              )
        |sql}]
      ~has_cdn:(if has_cdn then 1 else 0)

  (* unused files. their s3_key can't be null, see 007_private_blobs.sql *)

  (* a claim that lasts longer than it can is from when the clock was wrong *)
  let is_claimed ~cid ~storage ~s3_key ~now =
    [%rapper
      get_opt
        {sql| SELECT @int{claimed_until} FROM unused_file
              WHERE cid = %CID{cid}
              AND storage = %string{storage}
              AND s3_key = %string{s3_key}
              AND claimed_until > %int{now}
              AND claimed_until < %int{latest}
        |sql}]
      ~cid ~storage ~s3_key ~now
      ~latest:(now + claim_duration + Util.Time.hour)

  (* for a file that's about to be written *)
  let expect_file =
    [%rapper
      execute
        {sql| INSERT INTO unused_file (cid, storage, s3_key, delete_after)
              VALUES (%CID{cid}, %string{storage}, %string{s3_key}, %int{delete_after})
              ON CONFLICT (cid, storage, s3_key) DO UPDATE SET
                delete_after = excluded.delete_after, claimed_until = 0, attempts = 0
        |sql}]

  (* for a file that a blob's row doesn't point to anymore. something else could be
     about to use it again *)
  let discard_file =
    [%rapper
      execute
        {sql| INSERT INTO unused_file (cid, storage, s3_key, delete_after)
              VALUES (%CID{cid}, %string{storage}, %string{s3_key}, %int{now})
              ON CONFLICT (cid, storage, s3_key) DO UPDATE SET
                delete_after = max(unused_file.delete_after, excluded.delete_after)
        |sql}]

  (* for a written file that turned out not to be needed *)
  let abandon_file =
    [%rapper
      execute
        {sql| UPDATE unused_file SET delete_after = %int{now}
              WHERE cid = %CID{cid}
              AND storage = %string{storage}
              AND s3_key = %string{s3_key}
              AND claimed_until = 0
        |sql}]

  (* returns none if it has been claimed, since the file could be gone then *)
  let use_file =
    [%rapper
      get_opt
        {sql| DELETE FROM unused_file
              WHERE cid = %CID{cid}
              AND storage = %string{storage}
              AND s3_key = %string{s3_key}
              AND claimed_until = 0
              RETURNING @int{delete_after}
        |sql}]

  (* see 007_private_blobs.sql *)
  let mark_backup =
    [%rapper
      execute
        {sql| INSERT INTO backup_mark (id)
              SELECT 1 WHERE EXISTS (SELECT 1 FROM blobs WHERE storage = 's3')
              OR EXISTS (SELECT 1 FROM unused_file WHERE storage = 's3')
              ON CONFLICT DO NOTHING
        |sql}]
      ()

  let get_backup_mark =
    [%rapper get_opt {sql| SELECT @int{id} FROM backup_mark |sql}] ()

  let clear_backup_mark =
    [%rapper execute {sql| DELETE FROM backup_mark |sql}] ()

  (* the longest that a file can have to wait is a lot less than this, unless the
     clock was wrong *)
  let latest_deletion ~now = now + (2 * Util.Time.day)

  (* the earliest time at which there's something to do *)
  let next_unused_file ~has_s3 ~now =
    [%rapper
      get_one
        {sql| SELECT min(
                CASE WHEN delete_after > %int{latest} THEN 0
                ELSE max(delete_after, claimed_until) END
              ) AS @int?{time}
              FROM unused_file
              WHERE storage = 'local' OR %int{has_s3} = 1
        |sql}]
      ~has_s3:(if has_s3 then 1 else 0)
      ~latest:(latest_deletion ~now)

  (* as if they had just been written *)
  let fix_deletion_times ~now =
    [%rapper
      execute
        {sql| UPDATE unused_file SET
                delete_after = %int{delete_after},
                claimed_until = min(claimed_until, 1)
              WHERE delete_after > %int{latest}
        |sql}]
      ~delete_after:(now + Util.Time.hour) ~latest:(latest_deletion ~now)

  let keep_used_files =
    [%rapper
      execute
        {sql| DELETE FROM unused_file
              WHERE delete_after <= %int{now}
              AND EXISTS (
                SELECT 1 FROM blobs
                WHERE blobs.cid = unused_file.cid
                AND blobs.storage = unused_file.storage
                AND (
                  blobs.storage = 'local'
                  OR coalesce(blobs.s3_key, '') = unused_file.s3_key
                )
              )
        |sql}]

  (* also schedules another attempt, for if this one fails *)
  let claim_unused_files ~has_s3 =
    [%rapper
      get_many
        {sql| UPDATE unused_file SET
                claimed_until = %int{claimed_until},
                attempts = attempts + 1,
                delete_after = %int{claimed_until} + 300000 * (1 << min(attempts, 8))
              WHERE (cid, storage, s3_key) IN (
                SELECT cid, storage, s3_key FROM unused_file
                WHERE delete_after <= %int{now}
                AND claimed_until <= %int{now}
                AND (storage = 'local' OR %int{has_s3} = 1)
                ORDER BY delete_after
                LIMIT %int{limit}
              )
              RETURNING @CID{cid}, @string{storage}, @string{s3_key}
        |sql}]
      ~has_s3:(if has_s3 then 1 else 0)

  (* for when a file wasn't deleted, and won't be until the next attempt. it can't
     be used before it's written again, because another attempt could have worked *)
  let release_unused_file =
    [%rapper
      execute
        {sql| UPDATE unused_file SET
                claimed_until = 1,
                delete_after = %int{now} + 300000 * (1 << min(attempts - 1, 8))
              WHERE cid = %CID{cid}
              AND storage = %string{storage}
              AND s3_key = %string{s3_key}
              AND claimed_until = %int{claimed_until}
        |sql}]

  let forget_unused_file =
    [%rapper
      get_opt
        {sql| DELETE FROM unused_file
              WHERE cid = %CID{cid}
              AND storage = %string{storage}
              AND s3_key = %string{s3_key}
              AND claimed_until = %int{claimed_until}
              RETURNING @int{attempts}
        |sql}]

  let has_backfilled_blob_refs =
    [%rapper
      get_opt
        {sql| SELECT @int{id} FROM schema_migrations
              WHERE name = 'backfill_blob_refs'
        |sql}]
      ()

  let delete_blob_refs_for_path path =
    [%rapper
      get_many
        {sql| DELETE FROM blobs_records WHERE record_path = %string{path}
              RETURNING @CID{blob_cid}
        |sql}]
      ~path

  (* until backfill_blob_refs has run, a blob without refs might still be used *)
  let delete_unreferenced_blobs cids =
    [%rapper
      get_many
        {sql| DELETE FROM blobs
              WHERE cid IN (%list{%CID{cids}})
              AND NOT EXISTS (
                  SELECT 1 FROM blobs_records
                  WHERE blob_cid = blobs.cid
              )
              AND NOT EXISTS (
                  SELECT 1 FROM space_record_blob
                  WHERE blob_cid = blobs.cid
              )
              AND NOT EXISTS (
                  SELECT 1 FROM new_upload
                  WHERE new_upload.cid = blobs.cid
              )
              AND EXISTS (
                  SELECT 1 FROM schema_migrations
                  WHERE name = 'backfill_blob_refs'
              )
              RETURNING @CID{cid}, @string{storage}, @string?{s3_key}
        |sql}]
      ~cids

  (* new uploads, see 011_new_uploads.sql *)

  let add_new_upload =
    [%rapper
      execute
        {sql| INSERT INTO new_upload (cid, uploads, uploaded_at)
              VALUES (%CID{cid}, 1, %int{now})
              ON CONFLICT (cid) DO UPDATE SET
                uploads =
                  CASE WHEN uploaded_at <= %int{before} THEN 1 ELSE uploads + 1 END,
                uploaded_at = excluded.uploaded_at
        |sql}]

  (* [used] has the cids, and how many more records use each of them *)
  let use_new_uploads =
    [%rapper
      execute
        {sql| UPDATE new_upload SET
                uploads = uploads - used.records, is_dropped = 0
              FROM (
                SELECT json_extract(value, '$[0]') AS cid,
                  json_extract(value, '$[1]') AS records
                FROM json_each(%string{used})
              ) AS used
              WHERE new_upload.cid = used.cid
        |sql}]

  let forget_used_uploads =
    [%rapper
      execute
        {sql| DELETE FROM new_upload
              WHERE uploads <= 0
              AND cid IN (
                SELECT json_extract(value, '$[0]') FROM json_each(%string{used})
              )
        |sql}]

  (* for blobs that a record doesn't use anymore *)
  let drop_new_uploads cids =
    [%rapper
      execute
        {sql| UPDATE new_upload SET is_dropped = 1
              WHERE cid IN (%list{%CID{cids}})
              AND NOT EXISTS (
                  SELECT 1 FROM blobs_records
                  WHERE blob_cid = new_upload.cid
              )
              AND NOT EXISTS (
                  SELECT 1 FROM space_record_blob
                  WHERE blob_cid = new_upload.cid
              )
        |sql}]
      ~cids

  (* for ones that something other than a new record has started to use since *)
  let keep_used_uploads =
    [%rapper
      execute
        {sql| UPDATE new_upload SET is_dropped = 0
              WHERE is_dropped = 1
              AND EXISTS (
                  SELECT 1 FROM blobs_records
                  WHERE blob_cid = new_upload.cid
              )
        |sql}]
      ()

  let forget_old_uploads =
    [%rapper
      execute
        {sql| DELETE FROM new_upload
              WHERE cid IN (
                SELECT cid FROM new_upload
                WHERE is_dropped = 0 AND uploaded_at <= %int{before}
                LIMIT %int{limit}
              )
        |sql}]

  (* the earliest time that one was uploaded, or zero if that's in the future *)
  let get_oldest_dropped_upload =
    [%rapper
      get_one
        {sql| SELECT min(
                CASE WHEN uploaded_at > %int{now} THEN 0 ELSE uploaded_at END
              ) AS @int?{time}
              FROM new_upload
              WHERE is_dropped = 1
        |sql}]

  let fix_upload_times =
    [%rapper
      execute
        {sql| UPDATE new_upload SET uploaded_at = %int{now}
              WHERE cid IN (
                SELECT cid FROM new_upload
                WHERE is_dropped = 1 AND uploaded_at > %int{now}
                LIMIT %int{limit}
              )
        |sql}]

  let forget_dropped_uploads =
    [%rapper
      get_many
        {sql| DELETE FROM new_upload
              WHERE cid IN (
                SELECT cid FROM new_upload
                WHERE is_dropped = 1 AND uploaded_at <= %int{before}
                LIMIT %int{limit}
              )
              RETURNING @CID{cid}
        |sql}]

  let forget_dropped_upload =
    [%rapper
      get_many
        {sql| DELETE FROM new_upload
              WHERE cid = %CID{cid} AND is_dropped = 1
              RETURNING @CID{cid}
        |sql}]

  let put_pending_event =
    [%rapper
      execute
        {sql| INSERT INTO pending_events (rev, data)
              VALUES (%string{rev}, %Blob{data})
        |sql}]

  let list_pending_events =
    [%rapper
      get_many
        {sql| SELECT @string{rev}, @Blob{data} FROM pending_events ORDER BY rev |sql}]

  let has_pending_events_table =
    [%rapper
      get_one
        {sql| SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'pending_events') AS @bool{found} |sql}]

  let has_pending_events =
    [%rapper
      get_one
        {sql| SELECT EXISTS (SELECT 1 FROM pending_events) AS @bool{found} |sql}]

  let delete_pending_event =
    [%rapper
      execute {sql| DELETE FROM pending_events WHERE rev = %string{rev} |sql}]

  let list_blob_refs path =
    [%rapper
      get_many
        {sql| SELECT @CID{cid} FROM blobs WHERE path LIKE %string{path} |sql}]
      ~path

  let put_blob_ref cid path =
    [%rapper
      execute
        {sql| INSERT INTO blobs_records (blob_cid, record_path) VALUES (
                %CID{cid},
                %string{path}
              )
              ON CONFLICT DO NOTHING
        |sql}]
      ~cid ~path

  (* see Bulk.put_blob_refs *)
  let put_blob_refs =
    [%rapper
      execute
        {sql| INSERT INTO blobs_records (record_path, blob_cid)
              SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]')
              FROM json_each(%string{refs}) WHERE TRUE
              ON CONFLICT DO NOTHING
        |sql}]

  let put_uploaded_blob_refs =
    [%rapper
      execute
        {sql| INSERT INTO blobs_records (record_path, blob_cid)
              SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]')
              FROM json_each(%string{refs})
              WHERE json_extract(value, '$[1]') IN (SELECT cid FROM blobs)
              ON CONFLICT DO NOTHING
        |sql}]

  let clear_blob_refs path cids =
    [%rapper
      execute
        {sql| DELETE FROM blobs_records
              WHERE record_path LIKE %string{path}
              AND blob_cid IN (
                SELECT cid FROM blobs WHERE cid IN (%list{%CID{cids}})
              )
        |sql}]
      ~path ~cids
end

module Bulk = struct
  let chunk_list n lst =
    if n <= 0 then invalid_arg "negative n passed to chunk_list" ;
    let rec take_n acc remaining xs =
      match (remaining, xs) with
      | _, [] ->
          (List.rev acc, [])
      | 0, rest ->
          (List.rev acc, rest)
      | _, x :: xs' ->
          take_n (x :: acc) (remaining - 1) xs'
    in
    let rec go xs =
      match xs with
      | [] ->
          []
      | _ ->
          let chunk, rest = take_n [] n xs in
          chunk :: go rest
    in
    go lst

  (* so many rows are saved at once, or so many bytes of them. what's saved goes into the
     parameters, since every query is kept for as long as its connection is open *)
  let max_rows = 500

  let max_size = 1024 * 1024

  let iter_chunks ~size rows (f : 'a list -> (unit, 'e) Lwt_result.t) :
      (unit, 'e) Lwt_result.t =
    let rec take chunk length total = function
      | row :: rest when length < max_rows && total < max_size ->
          take (row :: chunk) (length + 1) (total + size row) rest
      | rest ->
          (List.rev chunk, rest)
    in
    let rec go rows =
      match take [] 0 0 rows with
      | [], _ ->
          Lwt.return_ok ()
      | chunk, rest ->
          Lwt_result.bind (f chunk) (fun () -> go rest)
    in
    go rows

  (* the rows as json, and their data in one piece. each row has [columns], and then
     where its data starts and how long that is *)
  let pack (rows : (string list * bytes) list) : string * bytes =
    let _, json =
      List.fold_left_map
        (fun start (columns, data) ->
          let length = Bytes.length data in
          let columns = List.map (fun column -> `String column) columns in
          (start + length, `List (columns @ [`Int start; `Int length])) )
        0 rows
    in
    ( Yojson.Safe.to_string (`List json)
    , Bytes.concat Bytes.empty (List.map snd rows) )

  let put_blocks (blocks : (Cid.t * bytes) list) conn =
    iter_chunks blocks
      ~size:(fun (_, data) -> Bytes.length data)
      (fun blocks ->
        let blocks, data =
          pack
            (List.map (fun (cid, data) -> ([Cid.to_string cid], data)) blocks)
        in
        Queries.put_blocks ~blocks ~data conn )

  (* what's at the same path already is replaced *)
  let put_records (records : (string * Cid.t * bytes * string) list) conn =
    iter_chunks records
      ~size:(fun (_, _, data, _) -> Bytes.length data)
      (fun records ->
        let records, data =
          pack
            (List.map
               (fun (path, cid, data, since) ->
                 ([path; Cid.to_string cid; since], data) )
               records )
        in
        Queries.put_records ~records ~data conn )

  let put_blob_refs ?(only_uploaded = false) (refs : (string * Cid.t) list) conn
      =
    let put =
      if only_uploaded then Queries.put_uploaded_blob_refs
      else Queries.put_blob_refs
    in
    iter_chunks refs
      ~size:(fun (path, _) -> String.length path)
      (fun refs ->
        let refs =
          List.map
            (fun (path, cid) ->
              `List [`String path; `String (Cid.to_string cid)] )
            refs
        in
        put ~refs:(Yojson.Safe.to_string (`List refs)) conn )
end

type t = {did: string; db: Util.Sqlite.pool}

let pool_cache : (string, t) Hashtbl.t = Hashtbl.create 64

(* locks for the accounts whose pools are being created. they can take a while to
   be ready, which shouldn't hold up other accounts *)
let connecting = Util.Keyed_lock.create ()

let with_connect_lock did f = Util.Keyed_lock.with_lock connecting did f

let write_locks = Util.Keyed_lock.create ()

let blob_locks = Util.Keyed_lock.create ()

(* everything that writes to an account's store takes turns, so that what a write
   is based on can't change before it's saved. waiting for sqlite's own lock would
   also block one of the few threads that all queries run on, which whoever has the
   lock needs to finish. can't be nested *)
let with_account_lock did f = Util.Keyed_lock.with_lock write_locks did f

let with_write_lock t f = with_account_lock t.did f

(* for changes to a blob's file, which have to agree with its row. the write lock
   can be taken inside of this one, but not the other way around *)
let with_blob_lock t cid f =
  Util.Keyed_lock.with_lock blob_locks (t.did ^ "/" ^ Cid.to_string cid) f

(* like Util.find_blob_refs, but something that only looks like a blob is skipped,
   where Lex.of_cbor would refuse the whole record *)
let find_blobs data : Mist.Blob_ref.t list =
  let rec visit acc (value : Dag_cbor.value) =
    match value with
    | `Map map -> (
      match Mist.Blob_ref.of_ipld value with
      | blob ->
          blob :: acc
      | exception _ ->
          Dag_cbor.String_map.fold (fun _ value acc -> visit acc value) map acc
      )
    | `Array values ->
        Array.fold_left visit acc values
    | _ ->
        acc
  in
  visit [] (Dag_cbor.decode data)

let find_blob_cids data : Cid.t list =
  find_blobs data
  |> List.map (fun ({ref; _} : Mist.Blob_ref.t) -> ref)
  |> List.sort_uniq Cid.compare

(* raw cids are either links or in a string. this is how they start, and how long they
   are *)
let raw_link = ("\x00\x01\x55\x12\x20", 37)

let raw_text = ("bafkrei", 59)

(* what [parse] makes of everything in [data] that starts with [prefix] *)
let find_all (prefix, length) (parse : string -> 'a option) data : 'a list =
  let data = Bytes.unsafe_to_string data in
  let prefix = Str.regexp_string prefix in
  let rec go acc pos =
    match Str.search_forward prefix data pos with
    | start when start + length <= String.length data ->
        let found = parse (String.sub data start length) in
        go (Option.fold found ~none:acc ~some:(fun x -> x :: acc)) (start + 1)
    | _ | (exception Not_found) ->
        acc
  in
  go [] 0

(* every raw cid in [data], whether it's a link or in a string. blobs always have
   raw cids, so this finds the ones in records and blob refs that can't be read *)
let find_raw_cids data : Cid.Set.t =
  let parse f text =
    match f text with Ok cid -> Some cid | Error _ | (exception _) -> None
  in
  find_all raw_link
    (parse (fun link -> Cid.of_bytes (Bytes.of_string link)))
    data
  @ find_all raw_text (parse Cid.of_string) data
  |> Cid.Set.of_list

(* finds the ones of [blobs] that find_raw_cids would. a record can have a lot of other
   cids, and parsing all of them takes long *)
let find_links_to (blobs : Cid.t list) : bytes -> Cid.t list =
  let index key =
    List.to_seq blobs |> Seq.map (fun cid -> (key cid, cid)) |> Hashtbl.of_seq
  in
  (* the last two bits of a cid's last character don't mean anything, but some have
     them anyway *)
  let without_last_bits text =
    let digits = "abcdefghijklmnopqrstuvwxyz234567" in
    let last = String.length text - 1 in
    match String.index_opt digits text.[last] with
    | Some digit ->
        String.sub text 0 last ^ String.make 1 digits.[digit land lnot 3]
    | None ->
        text
  in
  let links = index (fun cid -> Bytes.to_string (Cid.to_bytes cid)) in
  let texts = index (fun cid -> without_last_bits (Cid.to_string cid)) in
  fun data ->
    find_all raw_link (Hashtbl.find_opt links) data
    @ find_all raw_text
        (fun text -> Hashtbl.find_opt texts (without_last_bits text))
        data
    |> List.sort_uniq (fun (a : Cid.t) (b : Cid.t) ->
        Bytes.compare a.bytes b.bytes )

(* calls [f] with a few of the records that could contain a blob at a time, until it had
   all of them *)
let iter_records_with_blobs conn ~(f : (string * bytes) list -> unit Lwt.t) :
    unit Lwt.t =
  let max_limit = 200 in
  let rec go ~limit cursor =
    let$! records =
      Queries.list_records_with_blobs ~cursor ~limit ~max_size:Bulk.max_size
        conn
    in
    match Mist.Util.last records with
    | None ->
        Lwt.return_unit
    | Some (last, _) ->
        let%lwt () = f records in
        (* the query goes through as many as [limit], also if they're too large *)
        go ~limit:(Int.min max_limit (2 * List.length records)) last
  in
  go ~limit:max_limit ""

(* repos imported before december 2025 have no refs for the records they came
   with, and records from before 2025-12-30 have none for blobs inside arrays.
   without them, there's no way to tell the blobs those records use from unused
   ones, so none are private until this has run (see get_public_blob). returns
   whether it's done, now or earlier *)
let backfill_blob_refs db : bool Lwt.t =
  (* a wrong ref only keeps a blob public, but without one, a blob that was fine
     before would be gone. so refs to anything that could be a blob are added too,
     as long as it's one that was uploaded *)
  let refs_of_record (path, data) =
    let to_refs = List.map (fun cid -> (path, cid)) in
    let raw_cids = find_raw_cids data in
    match find_blob_cids data with
    | cids ->
        let others = Cid.Set.diff raw_cids (Cid.Set.of_list cids) in
        (to_refs cids, to_refs (Cid.Set.elements others))
    | exception exn ->
        Logs.warn (fun m ->
            m
              "couldn't read record %s, assuming any raw cids in it are blobs: \
               %s"
              path (Printexc.to_string exn) ) ;
        (to_refs (Cid.Set.elements raw_cids), [])
  in
  let started = ref false in
  try%lwt
    let%lwt () =
      Migrations.run_code_migration db ~id:Migrations.first_code_migration
        ~name:"backfill_blob_refs" (fun conn ->
          started := true ;
          let%lwt () =
            iter_records_with_blobs conn ~f:(fun records ->
                let refs, possible_refs =
                  List.map refs_of_record records |> List.split
                in
                let$! () = Bulk.put_blob_refs (List.concat refs) conn in
                let$! () =
                  Bulk.put_blob_refs ~only_uploaded:true
                    (List.concat possible_refs)
                    conn
                in
                Lwt.return_unit )
          in
          Lwt.return_ok () )
    in
    Lwt.return_true
  with exn ->
    Logs.err (fun m ->
        m "failed to backfill blob refs: %s" (Printexc.to_string exn) ) ;
    let%lwt () =
      if !started then Util.Sqlite.truncate_wal db else Lwt.return_unit
    in
    Lwt.return_false

(* runs [f] in a transaction, once nothing else is writing *)
let write_transaction ?timeout ?to_disk t f =
  with_write_lock t (fun () ->
      Util.Sqlite.transaction ?timeout ?to_disk ~immediate:true t.db f )

(* where the files of blobs are

   private files, and ones that were just uploaded, aren't where a cdn could be
   asked for them. so a blob's file has to move when a public record starts to use
   it, or when only a space still does. the blob is never unavailable meanwhile,
   and its row always says where the file is.

   files that no row points to are in the unused_file table until they're deleted.
   other processes can be using the same store, so none of this can rely on locks
   alone *)

type blob_usage =
  { blob: blob option
  ; is_public: bool  (** used by a record in the public repo *)
  ; is_in_space: bool
  ; is_new_upload: bool  (** for a record that hasn't been made yet *) }

let blob_of_row (cid, mimetype, storage, s3_key) : blob =
  {cid; mimetype; storage= Blob_store.storage_of_row (storage, s3_key)}

let blob_usage cid conn : blob_usage Lwt.t =
  let$! mimetype, storage, s3_key, is_public, is_in_space, is_new_upload =
    Queries.get_blob_usage cid conn
  in
  let blob =
    match (mimetype, storage) with
    | Some mimetype, Some storage ->
        Some (blob_of_row (cid, mimetype, storage, s3_key))
    | _ ->
        None
  in
  Lwt.return
    { blob
    ; is_public= is_public = 1
    ; is_in_space= is_in_space = 1
    ; is_new_upload= is_new_upload = 1 }

let get_blob_usage t cid : blob_usage Lwt.t =
  Util.Sqlite.use_pool t.db (fun conn ->
      let%lwt usage = blob_usage cid conn in
      Lwt.return_ok usage )

(* where a blob's file should be instead, if it's not in the right place. ones that
   nothing uses, or is about to, stay where they are *)
let better_storage t cid : blob_usage -> Blob_store.storage option = function
  | {blob= Some {storage= S3_private _; _}; is_public= true; _}
    when Blob_store.has_cdn () ->
      Some S3
  | {blob= Some {storage= S3; _}; is_public= false; is_in_space; is_new_upload}
    when is_in_space || is_new_upload ->
      Some (Blob_store.new_private_storage ~did:t.did ~cid)
  | _ ->
      None

(* new uploads

   an app uploads a file first, and then makes the record that uses it. the same file can
   have been in use already, and whatever used it can be deleted in between, like when
   someone deletes a post to post it again. so the new_upload table has what was uploaded,
   until records use it that many more times, and a blob isn't deleted while it's in
   there. an app can also upload something and never use it. so once the last record is
   gone, such a blob is only kept for a while.

   what counts is how many more times records use a blob after a change than before, all
   records of the change together. so a record that's edited, or one that moves to another
   path, doesn't use up an upload that's meant for a new record *)

(* in milliseconds. the spec asks for several hours at least, because some apps wait that
   long *)
let new_upload_age = 7 * Util.Time.day

(* rows that are deleted at once *)
let upload_batch = ref 1000

let add_new_upload cid conn : unit Lwt.t =
  let now = Util.Time.now_ms () in
  let before = now - new_upload_age in
  (* old ones don't count anymore. only a few at a time, so that an upload doesn't have to
     wait *)
  let$! () = Queries.forget_old_uploads ~before ~limit:100 conn in
  let$! () = Queries.add_new_upload ~cid ~now ~before conn in
  Lwt.return_unit

(* how many more times records use each blob than before, or fewer, by its cid *)
type ref_changes = (string, int) Hashtbl.t

let new_ref_changes () : ref_changes = Hashtbl.create 16

(* adds how often a record that changed uses each of [refs], its blobs: as often as it has
   them, and at least once. [sign] is 1 for the record after the change, and -1 for the one
   before *)
let count_refs (changes : ref_changes) ~sign data (refs : Cid.t list) : unit =
  if not (List.is_empty refs) then (
    let found = Hashtbl.create 8 in
    ( try
        List.iter
          (fun ({ref; _} : Mist.Blob_ref.t) ->
            let cid = Cid.to_string ref in
            Hashtbl.replace found cid
              (1 + Option.value (Hashtbl.find_opt found cid) ~default:0) )
          (find_blobs data)
      with _ -> () ) ;
    List.sort_uniq Cid.compare refs
    |> List.iter (fun cid ->
        let cid = Cid.to_string cid in
        let count =
          max 1 (Option.value (Hashtbl.find_opt found cid) ~default:0)
        in
        Hashtbl.replace changes cid
          ( (sign * count)
          + Option.value (Hashtbl.find_opt changes cid) ~default:0 ) ) )

(* uses up uploads for the blobs that records use more often now. it's in the same
   transaction as the changes *)
let use_new_uploads (changes : ref_changes) conn : unit Lwt.t =
  let used =
    Hashtbl.fold
      (fun cid count used ->
        if count > 0 then `List [`String cid; `Int count] :: used else used )
      changes []
  in
  if List.is_empty used then Lwt.return_unit
  else
    let used = Yojson.Safe.to_string (`List used) in
    let$! () = Queries.use_new_uploads ~used conn in
    let$! () = Queries.forget_used_uploads ~used conn in
    Lwt.return_unit

(* the columns of unused_file that say which file it is *)
let file_columns storage =
  let storage, s3_key = Blob_store.storage_to_row storage in
  (storage, Option.value s3_key ~default:"")

let storage_of_file (storage, s3_key) =
  Blob_store.storage_of_row (storage, if s3_key = "" then None else Some s3_key)

let discard_file cid storage conn : unit Lwt.t =
  let storage, s3_key = file_columns storage in
  let$! () =
    Queries.discard_file ~cid ~storage ~s3_key ~now:(Util.Time.now_ms ()) conn
  in
  Lwt.return_unit

(* deletes the rows of those of the given blobs that nothing uses, or is about to. meant
   to run inside of a transaction with the write lock; tidy_blobs deletes their files once
   it's committed *)
let delete_unused_blobs cids conn : unit Lwt.t =
  List.sort_uniq Cid.compare cids
  |> Bulk.chunk_list 500
  |> Lwt_list.iter_s (fun cids ->
      let$! () = Queries.drop_new_uploads cids conn in
      let$! blobs = Queries.delete_unreferenced_blobs cids conn in
      Lwt_list.iter_s
        (fun (cid, storage, s3_key) ->
          discard_file cid (Blob_store.storage_of_row (storage, s3_key)) conn )
        blobs )

type write_error = [`Being_deleted | `Failed of string]

let write_error_message : write_error -> string = function
  | `Being_deleted ->
      "an older file in the same place is still being deleted"
  | `Failed e ->
      e

(* writes a file that no row points to yet. start_using_file has to be next, or it
   gets deleted again. needs the blob's lock *)
let write_file t cid storage source : (unit, write_error) Lwt_result.t =
  let storage_column, s3_key = file_columns storage in
  let%lwt is_claimed =
    write_transaction t (fun conn ->
        let now = Util.Time.now_ms () in
        let$! claim =
          Queries.is_claimed ~cid ~storage:storage_column ~s3_key ~now conn
        in
        match (storage, claim) with
        | (S3 | S3_private _), Some _ ->
            Lwt.return_true
        (* local files are deleted in a transaction, which checks its claim *)
        | _ ->
            let$! () =
              Queries.expect_file ~cid ~storage:storage_column ~s3_key
                ~delete_after:(now + Util.Time.hour) conn
            in
            Lwt.return_false )
  in
  if is_claimed then Lwt.return_error `Being_deleted
  else
    Blob_store.put ~did:t.did ~cid ~storage source
    |> Lwt_result.map_error (fun e -> `Failed (Blob_store.error_to_string e))

(* makes a blob's row point to a file that was just written, with the mimetype that
   [decide] returns. if that's none, the file isn't needed anymore. [copied_from] is
   where its contents were, which isn't always where the row said. for
   [is_new_upload], see store_blob. needs the blob's lock *)
let start_using_file ?copied_from ?(is_new_upload = false) t cid storage
    (decide : blob_usage -> string option) :
    [`Saved | `Not_needed | `Lost | `Account_deleted] Lwt.t =
  let storage_column, s3_key = file_columns storage in
  let save ~is_active conn =
    let%lwt usage = blob_usage cid conn in
    match decide usage with
    | None ->
        let$! () =
          Queries.abandon_file ~cid ~storage:storage_column ~s3_key
            ~now:(Util.Time.now_ms ()) conn
        in
        Lwt.return `Not_needed
    | Some mimetype -> (
        let$! file =
          Queries.use_file ~cid ~storage:storage_column ~s3_key conn
        in
        let is_used = function
          | Some (blob : blob) ->
              blob.storage = storage
          | None ->
              false
        in
        match file with
        (* unless another process has written the same file, and already uses it *)
        | None when not (is_used usage.blob) ->
            Lwt.return `Lost
        | _ ->
            let%lwt () =
              Option.to_list copied_from
              @ List.map
                  (fun (old : blob) -> old.storage)
                  (Option.to_list usage.blob)
              |> List.sort_uniq compare
              |> List.filter (( <> ) storage)
              |> Lwt_list.iter_s (fun old -> discard_file cid old conn)
            in
            let$! _ =
              Queries.put_blob cid mimetype
                (Blob_store.storage_to_row storage)
                conn
            in
            let%lwt () =
              if is_new_upload && is_active then add_new_upload cid conn
              else Lwt.return_unit
            in
            Lwt.return `Saved )
  in
  match%lwt
    with_write_lock t (fun () ->
        let%lwt ds = Data_store.connect () in
        match%lwt Data_store.get_actor_by_identifier t.did ds with
        | Some {deactivated_at; _} ->
            Util.Sqlite.transaction ~immediate:true t.db
              (save ~is_active:(deactivated_at = None))
        | None ->
            Lwt.return `Account_deleted )
  with
  | `Account_deleted ->
      (* unused_file is gone too *)
      let%lwt () =
        match%lwt Blob_store.delete ~did:t.did ~cid ~storage with
        | Ok () ->
            Lwt.return_unit
        | Error e ->
            Log.warn (fun log ->
                log "failed to delete blob %s of deleted account %s: %s"
                  (Cid.to_string cid) t.did
                  (Blob_store.error_to_string e) ) ;
            Lwt.return_unit
      in
      (* writing the file created this again. it's only deleted if it's empty *)
      ( try Sys.rmdir (Util.Constants.user_blobs_location t.did)
        with Sys_error _ -> () ) ;
      Lwt.return `Account_deleted
  | result ->
      Lwt.return result

let has_hash (cid : Cid.t) sha256 =
  String.equal sha256 (Bytes.to_string cid.digest.contents)

(* gives all of a file to [write], and closes it. a file can't be moved for longer than it
   takes to send one to s3 *)
let read_all ?(timeout = Blob_store.s3_transfer_timeout) contents write :
    (unit, Blob_store.error) Lwt_result.t =
  let read () =
    Lwt_unix.with_timeout timeout (fun () -> Util.Contents.iter write contents)
  in
  match%lwt Lwt.finalize read contents.close with
  | () ->
      Lwt.return_ok ()
  | exception exn ->
      Lwt.return_error (Blob_store.No_answer (Printexc.to_string exn))

(* whether these are a blob's contents. closes them *)
let check_contents ?timeout cid contents : (bool, Blob_store.error) Lwt_result.t
    =
  let hash = ref Digestif.SHA256.empty in
  read_all ?timeout contents (fun part ->
      hash := Digestif.SHA256.feed_string !hash part ;
      Lwt.return_unit )
  |> Lwt_result.map (fun () ->
      has_hash cid Digestif.SHA256.(to_raw_string (get !hash)) )

(* the same, and writes them to [file] *)
let copy_contents cid contents file : (bool, Blob_store.error) Lwt_result.t =
  read_all contents (fun part ->
      Util.Temp_file.write file (Bytes.unsafe_of_string part) )
  |> Lwt_result.map (fun () -> has_hash cid (Util.Temp_file.sha256 file))

(* for the log *)
let describe_blob t cid =
  Printf.sprintf "blob %s of %s" (Cid.to_string cid) t.did

let fetch_file t ({cid; storage; _} : blob) =
  Blob_store.fetch ~did:t.did ~cid ~storage

type place = (Blob_store.storage option, Blob_store.error) result

(* where else a blob's file is. the database can be wrong about it if it was restored
   from a backup, because the file could have been moved since *)
let look_for_file t (blob : blob) : place Lwt.t =
  let rec first_of = function
    | [] ->
        Lwt.return_ok None
    | storage :: others when storage = blob.storage ->
        first_of others
    | storage :: others -> (
      match%lwt fetch_file t {blob with storage} with
      | Ok (Some contents) -> (
        match%lwt check_contents blob.cid contents with
        | Ok true ->
            Lwt.return_ok (Some storage)
        | Ok false ->
            first_of others
        | Error e ->
            Lwt.return_error e )
      | Ok None | Error (Not_allowed _) ->
          first_of others
      | Error e ->
          Lwt.return_error e )
  in
  match%lwt first_of [Local; S3] with
  | Ok None when Blob_store.has_s3 () -> (
    match%lwt Blob_store.list_private ~did:t.did ~cid:blob.cid with
    | Ok places ->
        first_of places
    | Error e ->
        Lwt.return_error e )
  | place ->
      Lwt.return place

(* what look_for_file found for a file in the last minute, since anyone can ask for a
   public blob over and over *)
let places : (string * string * Blob_store.storage, place Lwt.t) Hashtbl.t =
  Hashtbl.create 16

let place_lifetime = ref 60.

let place_of_file t (blob : blob) : place Lwt.t =
  let key = (t.did, Cid.to_string blob.cid, blob.storage) in
  match Hashtbl.find_opt places key with
  | Some place ->
      place
  | None ->
      (* others can be waiting for it too *)
      let place = Lwt.no_cancel (look_for_file t blob) in
      Hashtbl.replace places key place ;
      Lwt.async (fun () ->
          let%lwt _ = Lwt_result.catch (fun () -> place) in
          let%lwt () = Lwt_unix.sleep !place_lifetime in
          Hashtbl.remove places key ; Lwt.return_unit ) ;
      place

(* for when [fetch_file] may not have found a file. also returns where it is *)
let find_file t (blob : blob)
    (fetched : (Util.Contents.t option, Blob_store.error) result) :
    ( (Util.Contents.t * Blob_store.storage) option
    , Blob_store.error )
    Lwt_result.t =
  let in_storage storage =
    Result.map (Option.map (fun contents -> (contents, storage)))
  in
  match fetched with
  | Ok None | Error (Not_allowed _) -> (
    match%lwt place_of_file t blob with
    | Ok (Some storage) ->
        fetch_file t {blob with storage} >|= in_storage storage
    | Ok None ->
        Lwt.return (in_storage blob.storage fetched)
    | Error e ->
        Lwt.return_error e )
  | Ok (Some _) | Error (Refused _ | No_answer _) ->
      Lwt.return (in_storage blob.storage fetched)

(* limits how many blobs are moved at once *)
let moves = Lwt_pool.create 4 (fun () -> Lwt.return_unit)

(* [choose] says where a blob's file should go, if anywhere *)
let move_blob t cid (choose : blob_usage -> Blob_store.storage option) :
    [`Moved | `Not_needed | `Missing | `Try_again] Lwt.t =
  let failed fmt =
    Printf.ksprintf
      (fun e ->
        Log.warn (fun log ->
            log "failed to move %s: %s" (describe_blob t cid) e ) )
      fmt
  in
  Lwt_pool.use moves
  @@ fun () ->
  with_blob_lock t cid
  @@ fun () ->
  let%lwt usage = get_blob_usage t cid in
  match (usage.blob, choose usage) with
  | None, _ | _, None ->
      Lwt.return `Not_needed
  | Some blob, Some storage -> (
    match%lwt fetch_file t blob >>= find_file t blob with
    | Error e ->
        failed "%s" (Blob_store.error_to_string e) ;
        Lwt.return `Try_again
    | Ok None ->
        failed "its file is missing" ;
        Lwt.return `Missing
    | Ok (Some (contents, copied_from)) -> (
        let move ~is_right source =
          match%lwt is_right with
          | Error e ->
              failed "%s" (Blob_store.error_to_string e) ;
              Lwt.return `Try_again
          | Ok false ->
              failed "its file has the wrong contents" ;
              Lwt.return `Missing
          | Ok true -> (
            match%lwt write_file t cid storage source with
            | Error e ->
                failed "%s" (write_error_message e) ;
                Lwt.return `Try_again
            | Ok () -> (
              match%lwt
                start_using_file ~copied_from t cid storage (fun current ->
                    if current = usage then Some blob.mimetype else None )
              with
              | `Saved ->
                  Lwt.return `Moved
              (* something changed in the meantime *)
              | `Not_needed | `Lost ->
                  Lwt.return `Try_again
              | `Account_deleted ->
                  Lwt.return `Not_needed ) )
        in
        match copied_from with
        | Local ->
            move Local_file ~is_right:(check_contents cid contents)
        | S3 | S3_private _ ->
            Blob_store.with_new_file ~did:t.did (fun file ->
                move (New_file file) ~is_right:(copy_contents cid contents file) )
        ) )

let move_blob_to_s3 t cid =
  move_blob t cid (function
    | {blob= Some {storage= Local; _}; is_public; _}
      when Blob_store.uploads_to_s3 () ->
        if is_public then Some (Blob_store.public_storage ())
        else Some (Blob_store.new_private_storage ~did:t.did ~cid)
    | _ ->
        None )

(* finds a blob's file if it's not where it should be, and writes it again *)
let restore_file t cid =
  move_blob t cid (fun {is_public; _} ->
      if is_public then Some (Blob_store.public_storage ())
      else Some (Blob_store.new_private_storage ~did:t.did ~cid) )

(* there could still be a public file if the database was restored from a backup, and
   the blob was made public after that *)
let discard_public_file t cid : (unit, Blob_store.error) Lwt_result.t =
  match%lwt Blob_store.exists ~did:t.did ~cid ~storage:S3 with
  | Ok true ->
      write_transaction t (fun conn ->
          match%lwt blob_usage cid conn with
          | {blob= Some {storage= S3_private _; _}; is_public= false; _} ->
              discard_file cid S3 conn
          | _ ->
              Lwt.return_unit )
      |> Lwt_result.ok
  | Ok false | Error (Not_allowed _) ->
      Lwt.return_ok ()
  | Error e ->
      Lwt.return_error e

(* makes sure that the file of a blob in s3 is where its row says *)
let rec check_file ?(attempts = 3) t cid :
    [`Fine | `Moved | `Missing | `Failed] Lwt.t =
  let failed e =
    Log.warn (fun log ->
        log "failed to check blob %s of %s: %s" (Cid.to_string cid) t.did
          (Blob_store.error_to_string e) ) ;
    Lwt.return `Failed
  in
  let discard_public_file ~is_public result =
    if is_public then Lwt.return result
    else
      match%lwt discard_public_file t cid with
      | Ok () ->
          Lwt.return result
      | Error e ->
          failed e
  in
  let%lwt usage = get_blob_usage t cid in
  match usage with
  | {blob= None | Some {storage= Local; _}; _} ->
      Lwt.return `Fine
  | {blob= Some {storage; _}; is_public; _} -> (
    match%lwt Blob_store.exists ~did:t.did ~cid ~storage with
    | Ok true ->
        discard_public_file ~is_public `Fine
    | Ok false | Error (Not_allowed _) -> (
        let%lwt current = get_blob_usage t cid in
        (* the server could be moving it right now *)
        if current <> usage && attempts > 1 then
          check_file ~attempts:(attempts - 1) t cid
        else
          match%lwt restore_file t cid with
          | `Moved ->
              discard_public_file ~is_public `Moved
          | `Missing ->
              Lwt.return `Missing
          | `Not_needed ->
              Lwt.return `Fine
          | `Try_again ->
              Lwt.return `Failed )
    | Error e ->
        failed e )

(* before a copy of a database is used as a backup. this is also for the main one *)
let prepare_backup file : unit Lwt.t =
  Util.Sqlite.with_connection (Util.Sqlite.uri_of_file file) (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      let open Caqti_request.Infix in
      let open Lwt_result.Syntax in
      let* () = Util.Sqlite.set_from_backup conn true in
      (* databases that weren't opened by this version don't have the table, but
         they also don't have files that could be moved or deleted later *)
      let* can_be_marked =
        C.find
          (Caqti_type.(unit ->! bool)
             ~oneshot:true
             "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE name = \
              'backup_mark')" )
          ()
      in
      let* () =
        if can_be_marked then Queries.mark_backup conn else Lwt.return_ok ()
      in
      (* the -wal file isn't part of the backup *)
      let* is_busy, _, _ =
        C.find
          (Caqti_type.(unit ->! t3 bool int int)
             ~oneshot:true "PRAGMA wal_checkpoint(TRUNCATE)" )
          ()
      in
      if is_busy then Lwt.fail_with "couldn't finish the copy"
      else Lwt.return_ok () )

(* whether files in s3 have to stay as they are, see 007_private_blobs.sql *)
let is_backup t : bool Lwt.t =
  Util.Sqlite.use_pool t.db Queries.get_backup_mark >|= Option.is_some

let clear_backup_mark t : unit Lwt.t =
  Util.Sqlite.use_pool t.db Queries.clear_backup_mark

let deletions = Lwt_pool.create 16 (fun () -> Lwt.return_unit)

let delete_claimed_file t ~is_backup ~claimed_until (cid, storage_column, s3_key)
    : unit Lwt.t =
  let storage = storage_of_file (storage_column, s3_key) in
  (* false if another process has started to use it again *)
  let forget conn =
    let$! file =
      Queries.forget_unused_file ~cid ~storage:storage_column ~s3_key
        ~claimed_until conn
    in
    Lwt.return (Option.is_some file)
  in
  let try_again_soon conn =
    let$! () =
      Queries.release_unused_file ~cid ~storage:storage_column ~s3_key
        ~claimed_until ~now:(Util.Time.now_ms ()) conn
    in
    Lwt.return_unit
  in
  let failed e =
    Log.warn (fun log ->
        log "failed to delete an old file of blob %s of %s: %s"
          (Cid.to_string cid) t.did e )
  in
  let delete () = Blob_store.delete ~did:t.did ~cid ~storage in
  let delete_file () =
    match storage with
    | Local ->
        write_transaction t (fun conn ->
            if%lwt forget conn then
              match%lwt delete () with
              | Ok () ->
                  Lwt.return_unit
              | Error e ->
                  Lwt.fail_with (Blob_store.error_to_string e)
            else Lwt.return_unit )
    | S3 | S3_private _ ->
        Lwt_pool.use deletions (fun () ->
            let time_left = claimed_until - Util.Time.now_ms () in
            if time_left < claim_duration / 2 then
              (* after waiting for others. it's tried again later *)
              Lwt.return_unit
            else
              match%lwt delete () with
              | Ok () ->
                  let%lwt _ = write_transaction t forget in
                  Lwt.return_unit
              | Error (Not_allowed e | Refused e) ->
                  failed e ;
                  write_transaction t try_again_soon
              | Error (No_answer e) ->
                  failed e ; Lwt.return_unit )
  in
  (* if the database was restored from a backup, the blob's row can be wrong about
     where its file is, and this could be the only one *)
  let is_needed () =
    match%lwt get_blob_usage t cid with
    | {blob= Some blob; _} ->
        Blob_store.exists ~did:t.did ~cid ~storage:blob.storage
        |> Lwt_result.map not
    | {blob= None; _} ->
        Lwt.return_ok false
  in
  try%lwt
    match%lwt Lwt_pool.use deletions is_needed with
    | Ok false ->
        delete_file ()
    | Ok true | Error (Not_allowed _) ->
        let%lwt () = write_transaction t try_again_soon in
        if is_backup then Lwt.return_unit else restore_file t cid >|= ignore
    | Error e ->
        failed (Blob_store.error_to_string e) ;
        write_transaction t try_again_soon
  with exn ->
    failed (Printexc.to_string exn) ;
    Lwt.return_unit

(* returns the time at which there's something else to delete *)
let rec delete_unused_files t ~is_backup : int option Lwt.t =
  let has_s3 = Blob_store.has_s3 () && not is_backup in
  let now = Util.Time.now_ms () in
  match%lwt
    Util.Sqlite.use_pool t.db @@ Queries.next_unused_file ~has_s3 ~now
  with
  | Some time when time <= now ->
      let claimed_until = now + claim_duration in
      (* on disk, because a row that comes back after a power cut would point to a
         file that's gone *)
      let%lwt files =
        write_transaction ~to_disk:true t (fun conn ->
            let$! () = Queries.fix_deletion_times ~now conn in
            let$! () = Queries.keep_used_files ~now conn in
            let$! files =
              Queries.claim_unused_files ~has_s3 ~now ~claimed_until ~limit:50
                conn
            in
            Lwt.return files )
      in
      let%lwt () =
        Lwt_list.iter_p (delete_claimed_file t ~is_backup ~claimed_until) files
      in
      delete_unused_files t ~is_backup
  | time ->
      Lwt.return time

(* the blobs that were only kept for a new record, which was never made. returns the time at
   which there are others *)
let rec delete_old_uploads t : int option Lwt.t =
  let now = Util.Time.now_ms () in
  match%lwt
    Util.Sqlite.use_pool t.db @@ Queries.get_oldest_dropped_upload ~now
  with
  | Some time when time + new_upload_age <= now ->
      let limit = !upload_batch in
      let%lwt () =
        write_transaction t (fun conn ->
            let$! () = Queries.fix_upload_times ~now ~limit conn in
            let$! cids =
              Queries.forget_dropped_uploads ~before:(now - new_upload_age)
                ~limit conn
            in
            delete_unused_blobs cids conn )
      in
      delete_old_uploads t
  | time ->
      Lwt.return (Option.map (( + ) new_upload_age) time)

type tidying =
  { store: t
  ; mutable blobs: Cid.Set.t  (** might have to move *)
  ; failed_moves: (string, int * int) Hashtbl.t
        (** when the blobs that are only kept for a new record first couldn't be moved,
            and how often since, by cid *)
  ; mutable all_blobs: bool
  ; mutable is_requested: bool
  ; requested: unit Lwt_condition.t
  ; mutable is_waiting: bool  (** for the time of the next deletion or retry *)
  ; waiting: unit Lwt_condition.t }

(* the accounts that have something to do or to wait for *)
let tidying : (string, tidying) Hashtbl.t = Hashtbl.create 64

(* in seconds, doubles with every failure *)
let tidy_retry_delay = ref 5.

(* whether a blob is only kept for a new record, at the place where the cdn has it *)
let is_dropped_on_cdn : blob_usage -> bool = function
  | { blob= Some {storage= S3; _}
    ; is_public= false
    ; is_in_space= false
    ; is_new_upload= true } ->
      Blob_store.has_cdn ()
  | _ ->
      false

(* how long, in milliseconds, and how often such a blob can fail to move away from there.
   after that, it's deleted instead: nobody should be able to see it. a tidy pass can come
   right after another, and s3 can be slow for a moment *)
let max_failed_move_time = ref (10 * 60 * 1000)

let max_failed_moves = 3

(* deletes such a blob, unless something has used it or moved it meanwhile *)
let forget_dropped_upload t cid : unit Lwt.t =
  with_blob_lock t cid
  @@ fun () ->
  write_transaction t (fun conn ->
      let%lwt usage = blob_usage cid conn in
      if not (is_dropped_on_cdn usage) then Lwt.return_unit
      else
        let$! cids = Queries.forget_dropped_upload ~cid conn in
        if not (List.is_empty cids) then
          Log.warn (fun log ->
              log
                "deleted %s, which was only kept for a new record, because it \
                 couldn't be moved away from where the cdn has it"
                (describe_blob t cid) ) ;
        delete_unused_blobs cids conn )

(* moves the blobs that are in the wrong place, and returns the ones to try again *)
let move_blobs t ~all ~failed cids : Cid.Set.t Lwt.t =
  let%lwt misplaced =
    if all && Blob_store.has_s3 () then
      Util.Sqlite.use_pool t.db
      @@ Queries.list_misplaced_blobs ~has_cdn:(Blob_store.has_cdn ())
    else Lwt.return []
  in
  let should_retry cid =
    let key = Cid.to_string cid in
    let%lwt usage = get_blob_usage t cid in
    let%lwt result =
      if Option.is_none (better_storage t cid usage) then Lwt.return `Not_needed
      else move_blob t cid (better_storage t cid)
    in
    match result with
    | `Try_again when is_dropped_on_cdn usage ->
        let now = Util.Time.now_ms () in
        let since, failures =
          Option.value (Hashtbl.find_opt failed key) ~default:(now, 0)
        in
        let failures = failures + 1 in
        if failures < max_failed_moves || now - since < !max_failed_move_time
        then (
          Hashtbl.replace failed key (since, failures) ;
          Lwt.return_true )
        else (
          Hashtbl.remove failed key ;
          let%lwt () = forget_dropped_upload t cid in
          Lwt.return_false )
    | `Try_again ->
        Lwt.return_true
    | `Moved | `Not_needed | `Missing ->
        Hashtbl.remove failed key ; Lwt.return_false
  in
  (* a few at once. files that were moved are deleted at their old place in between,
     because with a cdn that's where everybody can see them *)
  Cid.Set.union cids (Cid.Set.of_list misplaced)
  |> Cid.Set.elements |> Bulk.chunk_list 4
  |> Lwt_list.fold_left_s
       (fun (retry, is_first) cids ->
         let%lwt _ =
           if is_first then Lwt.return_none
           else delete_unused_files t ~is_backup:false
         in
         let%lwt failures = Lwt_list.filter_p should_retry cids in
         Lwt.return (List.rev_append failures retry, false) )
       ([], true)
  >|= fun (retry, _) -> Cid.Set.of_list retry

let rec tidy state ~retry ~failures : unit Lwt.t =
  let t = state.store in
  let all = state.all_blobs in
  let cids = Cid.Set.union retry state.blobs in
  state.is_requested <- false ;
  state.all_blobs <- false ;
  state.blobs <- Cid.Set.empty ;
  let%lwt retry, has_failed, next_deletions =
    try%lwt
      let%lwt next_old_upload = delete_old_uploads t in
      let%lwt is_backup = is_backup t in
      let%lwt retry =
        if is_backup then Lwt.return Cid.Set.empty
        else move_blobs t ~all ~failed:state.failed_moves cids
      in
      let%lwt next_unused_file = delete_unused_files t ~is_backup in
      let%lwt _ =
        if all then Blob_store.delete_old_temp_files ~did:t.did
        else Lwt.return_ok ()
      in
      Lwt.return
        ( retry
        , not (Cid.Set.is_empty retry)
        , List.filter_map Fun.id [next_old_upload; next_unused_file] )
    with exn ->
      (* the account could be gone, or the disk could be full *)
      Log.warn (fun log ->
          log "failed to tidy the blobs of %s: %s" t.did
            (Printexc.to_string exn) ) ;
      if all then state.all_blobs <- true ;
      Lwt.return (cids, true, [])
  in
  let failures = if has_failed then failures + 1 else 0 in
  let delays =
    ( if has_failed then
        [Float.min 600. (!tidy_retry_delay *. (2. ** float (failures - 1)))]
      else [] )
    @ List.map
        (fun time -> Float.max 0.1 (float (time - Util.Time.now_ms ()) /. 1000.))
        next_deletions
  in
  let is_current table value =
    match Hashtbl.find_opt table t.did with
    | Some current ->
        current == value
    | None ->
        false
  in
  let%lwt () =
    if state.is_requested || List.is_empty delays then Lwt.return_unit
    else (
      state.is_waiting <- true ;
      Lwt_condition.broadcast state.waiting () ;
      let%lwt () =
        Lwt.pick
          [ Lwt_unix.sleep (List.fold_left Float.min Float.infinity delays)
          ; Lwt_condition.wait state.requested ]
      in
      state.is_waiting <- false ;
      Lwt.return_unit )
  in
  if
    (state.is_requested || not (List.is_empty delays))
    && is_current tidying state && is_current pool_cache t
  then tidy state ~retry ~failures
  else (
    if is_current tidying state then Hashtbl.remove tidying t.did ;
    state.is_waiting <- true ;
    Lwt_condition.broadcast state.waiting () ;
    Lwt.return_unit )

(* moves and deletes the files of blobs where that's needed, in the background.
   [cids] are ones that something started or stopped using *)
let tidy_blobs ?(all = false) ?(cids = []) t : unit =
  let state, is_new =
    match Hashtbl.find_opt tidying t.did with
    | Some state when state.store == t ->
        (state, false)
    | _ ->
        let state =
          { store= t
          ; blobs= Cid.Set.empty
          ; failed_moves= Hashtbl.create 4
          ; all_blobs= false
          ; is_requested= false
          ; requested= Lwt_condition.create ()
          ; is_waiting= false
          ; waiting= Lwt_condition.create () }
        in
        Hashtbl.replace tidying t.did state ;
        (state, true)
  in
  state.is_requested <- true ;
  if all then state.all_blobs <- true ;
  if Blob_store.has_s3 () then
    state.blobs <- Cid.Set.union state.blobs (Cid.Set.of_list cids) ;
  if is_new then
    Lwt.async (fun () -> tidy state ~retry:Cid.Set.empty ~failures:0)
  else Lwt_condition.signal state.requested ()

(* waits until there's nothing left for tidy_blobs to do right now *)
let rec wait_for_tidying t : unit Lwt.t =
  match Hashtbl.find_opt tidying t.did with
  | Some state
    when state.store == t && (state.is_requested || not state.is_waiting) ->
      let%lwt () = Lwt_condition.wait state.waiting in
      wait_for_tidying t
  | _ ->
      Lwt.return_unit

(* for when the database is closed. what it's doing right now is finished first *)
let stop_tidying t : unit =
  match Hashtbl.find_opt tidying t.did with
  | Some state when state.store == t ->
      Hashtbl.remove tidying t.did ;
      Lwt_condition.signal state.requested ()
  | _ ->
      ()

let backfill_retry_delay = ref 5.

(* a failure only leaves unused blobs public, which is better than making the
   account unavailable, so keep trying while the account is in use *)
let rec retry_backfill ~delay t : unit Lwt.t =
  let%lwt () = Lwt_unix.sleep delay in
  match Hashtbl.find_opt pool_cache t.did with
  | Some current when current == t ->
      if%lwt with_write_lock t (fun () -> backfill_blob_refs t.db) then
        Lwt.return_unit
      else retry_backfill ~delay:(Float.min 600. (delay *. 2.)) t
  | _ ->
      Lwt.return_unit

(* a did becomes part of a file name. the only percent-encoded character dids need
   is the colon before a did:web's port *)
(* most filesystems have a limit of 255 bytes. sqlite adds .db-journal *)
let max_did_length = 244

(* whether we can have an account with this did *)
let is_supported_did did =
  let rec is_safe i =
    match did.[i] with
    | exception Invalid_argument _ ->
        true
    | 'a' .. 'z' | 'A' .. 'Z' | '0' .. '9' | '.' | '_' | ':' | '-' ->
        is_safe (i + 1)
    | '%' -> (
      match String.sub did i 3 |> String.uppercase_ascii with
      | "%3A" ->
          is_safe (i + 3)
      | _ | (exception Invalid_argument _) ->
          false )
    | _ ->
        false
  in
  String.length did <= max_did_length && Util.Syntax.is_did did && is_safe 0

let db_location did =
  if is_supported_did did then Util.Constants.user_db_location did
  else Errors.invalid_request "invalid did"

(* an open database takes about three files. so these take a third of what the process
   can have open, which is often 1,024, but only 256 on macos *)
let max_open_databases =
  let max_files =
    match Core_unix.RLimit.(get num_file_descriptors).cur with
    | Limit files ->
        Int64.to_int (Int64.min files 1000L)
    | Infinity ->
        1000
  in
  Int.max 10 (max_files / 10)

let open_databases =
  Util.Closable.create_group ~max_open:max_open_databases ~max_idle:60. ()

(* waits for everyone who's using the database. if that takes longer, it's closed later *)
let close_soon ?because db : unit Lwt.t =
  Lwt.choose [Util.Sqlite.close ?because db; Lwt_unix.sleep 5.]

let repo_not_found =
  Errors.InvalidRequestError
    ("RepoNotFound", "your princess is in another castle")

(* logs what's wrong with an account's database, and returns what whoever needs it gets
   instead *)
let unusable did exn : exn =
  match exn with
  (* that's from here *)
  | Errors.InternalServerError _ | Lwt.Canceled ->
      exn
  | _ ->
      let reason =
        match exn with Failure reason -> reason | _ -> Printexc.to_string exn
      in
      Log.err (fun log -> log "the database of %s can't be used: %s" did reason) ;
      Errors.InternalServerError
        ("InternalServerError", "the account's database can't be used")

(* raises RepoNotFound if there's no database, unless the account is active, which
   means that something happened to it. see [unusable] *)
let connect_exn ~is_migration did : t Lwt.t =
  let location = db_location did in
  let file = Util.Constants.user_db_filepath did in
  let%lwt () =
    if Sys.file_exists file then Lwt.return_unit
    else
      let%lwt ds = Data_store.connect () in
      match%lwt Data_store.get_actor_by_identifier did ds with
      | Some {deactivated_at= None; _} ->
          raise (unusable did (Failure (file ^ " is missing")))
      | _ ->
          raise repo_not_found
  in
  let%lwt db =
    Util.Sqlite.connect ~group:open_databases ~on_unusable:(unusable did)
      ~write:true location
  in
  let t = {did; db} in
  match%lwt
    Util.Sqlite.keep_open db (fun () ->
        let%lwt () = Migrations.run_migrations User_store db in
        let%lwt backfilled = backfill_blob_refs db in
        let%lwt is_backup = is_backup t in
        Lwt.return (backfilled, is_backup) )
  with
  | backfilled, is_backup ->
      Hashtbl.replace pool_cache did t ;
      tidy_blobs ~all:true t ;
      if is_backup && Blob_store.has_s3 () && not is_migration then
        Log.warn (fun log ->
            log
              "the database of %s is from a backup. its files in S3 won't be \
               moved or deleted until you run migrate-blobs"
              did ) ;
      if not backfilled then
        Lwt.async (fun () -> retry_backfill ~delay:!backfill_retry_delay t) ;
      Lwt.return t
  | exception exn ->
      let%lwt () = close_soon db in
      raise (unusable did exn)

(* [is_migration] is for migrate-blobs, which doesn't have to say that it has to be
   used *)
let connect ?create ?(is_migration = false) did : t Lwt.t =
  match Hashtbl.find_opt pool_cache did with
  | Some cached ->
      Lwt.return cached
  | None ->
      with_connect_lock did (fun () ->
          (* pool might've been initialized while we were waiting for the mutex *)
          match Hashtbl.find_opt pool_cache did with
          | Some cached ->
              Lwt.return cached
          | None ->
              let file = Util.Constants.user_db_filepath did in
              (* the pool itself can't create it. otherwise something that still
                 uses the pool after the account was deleted would bring it back *)
              if create = Some true then Util.mkfile_p file ~perm:0o644 ;
              connect_exn ~is_migration did )

(* runs [f], which can delete the account's database. a pool that stayed open would
   go on using the deleted file, and lose what's written to it if the account ever
   comes back *)
let with_closed did f =
  with_connect_lock did (fun () ->
      match Hashtbl.find_opt pool_cache did with
      | None ->
          f ()
      | Some t ->
          Hashtbl.remove pool_cache did ;
          stop_tidying t ;
          let%lwt () = close_soon ~because:repo_not_found t.db in
          f () )

let delete_files did =
  let db_file = Util.Constants.user_db_filepath did in
  List.iter
    (fun file -> try Sys.remove file with Sys_error _ -> ())
    [db_file; db_file ^ "-wal"; db_file ^ "-shm"]

let connect_readonly ?group ?create did =
  (* runs the migrations, which can't be done without writing *)
  let%lwt t = connect ?create did in
  let%lwt db =
    Util.Sqlite.connect ?group ~on_unusable:(unusable did) ~write:false
      (db_location did)
  in
  try%lwt
    let%lwt () =
      (* macos can only open it like this while it's open for writing too *)
      Util.Sqlite.(keep_open t.db (fun () -> keep_open db Lwt.return))
    in
    Lwt.return {did; db}
  with exn ->
    let%lwt () = close_soon db in
    Lwt.reraise exn

type reader = {store: t; reads_from: t; mutable users: int}

(* downloads can take as long as their clients want them to, so their connections are
   closed while nobody needs them. a connection takes two files *)
let open_readers =
  Util.Closable.create_group ~max_open:(max_open_databases / 2) ~max_idle:10. ()

let readers : (string, reader) Hashtbl.t = Hashtbl.create 64

let reader_locks = Util.Keyed_lock.create ()

(* a read-only store for a download of the whole repo, which would hold up
   everything else if it used the account's only connection, and what closes it.
   simultaneous downloads share it: sqlite can't close a database's files while it
   has other connections, so if each had its own, all of them would stay open *)
let open_reader did : (t * (unit -> unit Lwt.t)) Lwt.t =
  let with_lock f = Util.Keyed_lock.with_lock reader_locks did f in
  let close reader () =
    with_lock (fun () ->
        reader.users <- reader.users - 1 ;
        if reader.users > 0 then Lwt.return_unit
        else (
          ( match Hashtbl.find_opt readers did with
          | Some current when current == reader ->
              Hashtbl.remove readers did
          | _ ->
              () ) ;
          (* a query that someone gave up on can still be running *)
          close_soon reader.store.db ) )
  in
  with_lock (fun () ->
      let%lwt current = connect did in
      match Hashtbl.find_opt readers did with
      (* or it reads from a database that has been deleted since *)
      | Some reader when reader.reads_from == current ->
          reader.users <- reader.users + 1 ;
          Lwt.return (reader.store, close reader)
      | _ ->
          let%lwt store = connect_readonly ~group:open_readers did in
          let reader = {store; reads_from= current; users= 1} in
          Hashtbl.replace readers did reader ;
          Lwt.return (store, close reader) )

(* [f] can read from [store], also if that's from [open_reader] and its connection was
   closed since. after the account was deleted, that isn't possible anymore, and it
   raises RepoNotFound *)
let with_open_reader store (f : unit -> 'a Lwt.t) : 'a Lwt.t =
  let f () = Util.Sqlite.keep_open store.db f in
  match Hashtbl.find_opt readers store.did with
  | Some reader when reader.store == store && not (Util.Sqlite.is_open store.db)
    ->
      (* like in connect_readonly *)
      Util.Sqlite.keep_open reader.reads_from.db f
  | _ ->
      f ()

(* a connection that keeps seeing the database as it is now, and what closes it. while
   it's open, sqlite can't start its wal over, which grows with every write *)
let open_snapshot t : (Caqti_lwt.connection * (unit -> unit Lwt.t)) Lwt.t =
  let%lwt conn, close =
    (* like in connect_readonly *)
    Util.Sqlite.keep_open t.db (fun () ->
        try%lwt Util.Sqlite.open_connection (db_location t.did)
        with exn -> raise (unusable t.did exn) )
  in
  let module C = (val conn : Caqti_lwt.CONNECTION) in
  match%lwt C.start () with
  | Ok () ->
      Lwt.return (conn, close)
  | Error e ->
      let%lwt () = close () in
      raise (Caqti_error.Exn e)

(* mst blocks; implements Writable_blockstore *)

let get_bytes t cid : Blob.t option Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.get_block cid
  >|= function Some {data; _} -> Some data | None -> None

let get_blocks t cids : Block_map.with_missing Lwt.t =
  if List.is_empty cids then
    Lwt.return ({blocks= Block_map.empty; missing= []} : Block_map.with_missing)
  else
    let%lwt blocks = Util.Sqlite.use_pool t.db @@ Queries.get_blocks cids in
    let found_map =
      List.fold_left
        (fun acc ({cid; data} : block) -> Block_map.set cid data acc)
        Block_map.empty blocks
    in
    Lwt.return
      (List.fold_left
         (fun (acc : Block_map.with_missing) cid ->
           match Block_map.get cid found_map with
           | Some data ->
               {acc with blocks= Block_map.set cid data acc.blocks}
           | None ->
               {acc with missing= cid :: acc.missing} )
         {blocks= Block_map.empty; missing= []}
         cids )

let has t cid : bool Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.has_block cid
  >|= function Some _ -> true | None -> false

let put_block t cid block : (bool, exn) Lwt_result.t =
  Lwt_result.catch
  @@ fun () ->
  match%lwt Util.Sqlite.use_pool t.db @@ Queries.put_block cid block with
  | Some _ ->
      Lwt.return true
  | None ->
      Lwt.return false

let put_many t bm : (int, exn) Lwt_result.t =
  let entries = Block_map.entries bm in
  if List.is_empty entries then Lwt.return_ok 0
  else
    Lwt_result.catch (fun () ->
        let%lwt () =
          Util.Sqlite.use_pool t.db (fun conn -> Bulk.put_blocks entries conn)
        in
        Lwt.return (List.length entries) )

let delete_block t cid : (bool, exn) Lwt_result.t =
  Lwt_result.catch
  @@ fun () ->
  Util.Sqlite.use_pool t.db @@ Queries.delete_block cid >|= fun _ -> true

let delete_many t cids : (int, exn) Lwt_result.t =
  Lwt_result.catch
  @@ fun () ->
  Util.Sqlite.use_pool t.db @@ Queries.delete_blocks cids >|= List.length

(* mst misc *)

let count_blocks t : int Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.count_blocks ()

(* repo commit *)

let decode_commit (cid, data) : Cid.t * signed_commit =
  ( cid
  , data |> Dag_cbor.decode_to_yojson |> signed_commit_of_yojson
    |> Result.get_ok )

let get_commit t : (Cid.t * signed_commit) option Lwt.t =
  let%lwt commit = Util.Sqlite.use_pool t.db Queries.get_commit in
  Lwt.return @@ Option.map decode_commit commit

(* why the server can't use the files of an account's database, if they're the
   problem. someone has to change them then *)
let find_file_problem did : string option =
  let file = Util.Constants.user_db_filepath did in
  let check path =
    match Unix.stat path with
    | {st_kind= S_REG; _} -> (
      match Unix.access path [R_OK; W_OK] with
      | () ->
          None
      | exception Unix.Unix_error ((EACCES | EPERM), _, _) ->
          Some (path ^ " can't be read and written")
      | exception Unix.Unix_error _ ->
          None )
    | _ ->
        Some (path ^ " isn't a file")
    | exception Unix.Unix_error _ ->
        None
  in
  List.find_map check [file; file ^ "-wal"; file ^ "-shm"]

let has_file did =
  is_supported_did did && Sys.file_exists (Util.Constants.user_db_filepath did)

(* runs [f] with a connection to an account's database, for looking at many accounts. with
   [connect], databases that are being used would be closed to make room for the others.
   [f] can't rely on any table being there: the server might have stopped before the
   database was set up, or hasn't updated it yet.

   returns an error if the database can't be read until someone repairs it. it fails if
   there's another problem, which might be gone the next time *)
let peek did (f : Caqti_lwt.connection -> ('a, Caqti_error.t) Lwt_result.t) :
    ('a, string) Lwt_result.t =
  let read_file () =
    let uri =
      Uri.add_query_params' (db_location did)
        [("create", "false"); ("write", "true")]
    in
    Util.Sqlite.with_connection uri f
  in
  try%lwt
    match%lwt
      (* so that the account isn't deleted and created again until it's closed. closing
         deletes the -wal file, which would be the one of the new database *)
      with_connect_lock did (fun () ->
          match (find_file_problem did, Hashtbl.find_opt pool_cache did) with
          | Some problem, _ ->
              Lwt.return_error problem
          | None, Some t when Util.Sqlite.is_open t.db ->
              (* others can use it for a while first, and nobody has to wait for the
                 lock until then *)
              Lwt.return_ok
                (`Reading (Util.Sqlite.use_pool ~on_unusable:Fun.id t.db f))
          | None, _ ->
              let%lwt result = read_file () in
              Lwt.return_ok (`Read result) )
    with
    | Ok (`Reading result) ->
        Lwt.map Result.ok result
    | Ok (`Read result) ->
        Lwt.return_ok result
    | Error problem ->
        Lwt.return_error problem
  with exn when Util.Sqlite.is_unusable exn ->
    Lwt.return_error
      (Option.value
         (Util.Sqlite.explain_error exn)
         ~default:(Printexc.to_string exn) )

(* the latest commit. none if there's no repo, or if it can't be read until someone
   repairs it. fails like [peek] does *)
let peek_commit did : (Cid.t * signed_commit) option Lwt.t =
  let get_commit conn =
    let open Lwt_result.Syntax in
    let* tables = Queries.count_tables ~name:"repo_commit" conn in
    if tables = 0 then Lwt.return_ok None else Queries.get_commit conn
  in
  let skip_empty () =
    Log.warn (fun log -> log "%s isn't listed, because it has no repo" did) ;
    Lwt.return_none
  in
  let skip_broken problem =
    Log.err (fun log -> log "%s isn't listed: %s" did problem) ;
    Lwt.return_none
  in
  if not (has_file did) then skip_empty ()
  else
    match%lwt peek did get_commit with
    | Ok None ->
        skip_empty ()
    | Ok (Some commit) -> (
      match decode_commit commit with
      | commit ->
          Lwt.return_some commit
      | exception _ ->
          skip_broken "its commit is damaged" )
    | Error problem ->
        skip_broken problem
    (* it was just deleted *)
    | exception _ when not (has_file did) ->
        skip_empty ()

(* records *)

(* the time at which blobs that were only kept for a new record are deleted is only known
   while the account's database is open. they're hidden until then. so after a restart,
   this looks for accounts where that time has passed: an hour after the start, and then
   once a day *)
let delete_old_uploads_of did : unit Lwt.t =
  let now = Util.Time.now_ms () in
  match%lwt
    (* the file can be gone, or be deleted meanwhile *)
    try%lwt
      peek did (fun conn ->
          let open Lwt_result.Syntax in
          let* tables = Queries.count_tables ~name:"new_upload" conn in
          if tables = 0 then Lwt.return_ok None
          else Queries.get_oldest_dropped_upload ~now conn )
    with _ when not (has_file did) -> Lwt.return_ok None
  with
  | Ok (Some time) when time + new_upload_age <= now ->
      let%lwt t = connect did in
      tidy_blobs t ; Lwt.return_unit
  | Ok _ ->
      Lwt.return_unit
  | Error _ when not (has_file did) ->
      Lwt.return_unit
  | Error e ->
      failwith e

let delete_old_uploads_everywhere db : unit Lwt.t =
  let%lwt dids = Data_store.list_dids db in
  Lwt_list.iter_s
    (fun did ->
      let started = Unix.gettimeofday () in
      let%lwt () =
        try%lwt delete_old_uploads_of did
        with exn ->
          Log.warn (fun log ->
              log "couldn't look for blobs of %s that can be deleted: %s" did
                (Printexc.to_string exn) ) ;
          Lwt.return_unit
      in
      (* so that this only takes up a small part of the time *)
      Lwt_unix.sleep
        (Float.min 1.
           (Float.max 0.001 (10. *. (Unix.gettimeofday () -. started))) ) )
    dids

let start_upload_checks db : unit =
  let rec loop delay =
    let%lwt () = Lwt_unix.sleep delay in
    let%lwt () =
      try%lwt delete_old_uploads_everywhere db
      with exn ->
        Log.warn (fun log ->
            log "couldn't look for blobs that can be deleted: %s"
              (Printexc.to_string exn) ) ;
        Lwt.return_unit
    in
    loop (24. *. 60. *. 60.)
  in
  Lwt.async (fun () -> loop (60. *. 60.))

let get_record t path : record option Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.get_record ~path
  >|= Option.map (fun (cid, data, since) ->
      {path; cid; value= Lex.of_cbor data; since} )

let get_record_cid t path : Cid.t option Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.get_record_cid ~path

let get_all_record_cids t : (string * Cid.t) list Lwt.t =
  Util.Sqlite.use_pool t.db Queries.get_all_record_cids

let get_records_by_cids t cids : (Cid.t * Blob.t) list Lwt.t =
  if List.is_empty cids then Lwt.return []
  else
    Util.Sqlite.use_pool t.db @@ Queries.get_records_by_cids cids
    >|= List.map (fun ({cid; data} : block) -> (cid, data))

exception Enough

(* reads as many of the blocks of [cids], in their order, as fit into [max_size] bytes, but
   always the first one that's there. ones that it didn't get to have no data, and ones that
   aren't there are left out *)
let get_that_fit query cids ~max_size conn :
    (Blob.t option Cid.Map.t, Caqti_error.t) Lwt_result.t =
  let size = ref 0 and next = ref 0 and found = ref [] in
  (* called in another thread, for one row after the other *)
  let add (place, data) () =
    if place < !next then failwith "blocks aren't in order" ;
    next := place ;
    size := !size + String.length data ;
    if !size > max_size && not (List.is_empty !found) then raise Enough ;
    found := (place, data) :: !found ;
    next := place + 1 ;
    if !size >= max_size then raise Enough
  in
  let read () =
    let module C = (val conn : Caqti_lwt.CONNECTION) in
    match%lwt C.fold query add (Queries.json_of_cids cids) () with
    | Ok () ->
        next := max_int ;
        Lwt.return_ok ()
    | Error e ->
        Lwt.return_error e
    | exception Enough ->
        Lwt.return_ok ()
  in
  if List.is_empty cids then Lwt.return_ok Cid.Map.empty
  else
    let$! () = read () in
    let cids = Array.of_list cids in
    let blocks =
      List.fold_left
        (fun blocks (place, data) ->
          Cid.Map.add cids.(place) (Some (Bytes.unsafe_of_string data)) blocks )
        Cid.Map.empty !found
    in
    let add_unread blocks place cid =
      if place < !next || Cid.Map.mem cid blocks then blocks
      else Cid.Map.add cid None blocks
    in
    Lwt.return_ok (Seq.fold_lefti add_unread blocks (Array.to_seq cids))

let get_nodes_that_fit t cids ~max_size : Block_map.with_missing Lwt.t =
  let%lwt found =
    Util.Sqlite.use_pool t.db
    @@ get_that_fit Queries.get_blocks_in_order cids ~max_size
  in
  let blocks =
    Cid.Map.fold
      (fun cid data blocks ->
        match data with
        | Some data ->
            Block_map.set cid data blocks
        | None ->
            blocks )
      found Block_map.empty
  in
  let missing = List.filter (fun cid -> not (Cid.Map.mem cid found)) cids in
  Lwt.return ({blocks; missing} : Block_map.with_missing)

(* records, and also nodes, with a limit of [max_size] for each of both *)
let get_blocks_that_fit t cids ~max_size : Blob.t option Cid.Map.t Lwt.t =
  (* both at once, so that it only has to wait once for the connection *)
  Util.Sqlite.use_pool t.db (fun conn ->
      let$! records =
        get_that_fit Queries.get_records_in_order cids ~max_size conn
      in
      let$! nodes =
        let cids =
          List.filter (fun cid -> not (Cid.Map.mem cid records)) cids
        in
        get_that_fit Queries.get_blocks_in_order cids ~max_size conn
      in
      Lwt.return_ok (Cid.Map.union (fun _ data _ -> Some data) records nodes) )

let list_missing_blocks t cids : Cid.t list Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.list_missing_blocks cids

(* the paths of the records on a page, and since when each has been there *)
let list_records ?(limit = 100) ?(cursor = "") ?(reverse = false) collection
    conn : ((string * Tid.t) list, Caqti_error.t) Lwt_result.t =
  let list =
    if reverse then Queries.list_records_reverse else Queries.list_records
  in
  list ~collection ~limit ~cursor conn

(* in bytes. records can be up to 1 MB now, but could be larger in repos that were imported
   from elsewhere *)
let max_record_size = 10 * 1024 * 1024

(* the first of the records that [query] is for: as many as fit into [max_size] bytes
   together, and the first [always] of them even if they don't, though never one with
   more than [max_record_size] bytes *)
let read_until_full conn query parameters ~always ~max_size :
    (stored_record list, Caqti_error.t) Lwt_result.t =
  let rows = ref 0 and size = ref 0 in
  let fits : Cid.t option * bytes option -> bool = function
    | Some _, None when !rows >= always ->
        false
    | _, data ->
        incr rows ;
        size := !size + Option.fold data ~none:0 ~some:Bytes.length ;
        !rows <= always || !size <= max_size
  in
  Util.Sqlite.take_while conn query
    ((always, max_record_size, max_size), parameters)
    ~f:fits
  |> Lwt_result.map
       (List.map (function
         | Some cid, Some data ->
             Stored {cid; data}
         | Some _, None ->
             Too_large
         | None, _ ->
             Not_found ))

(* the first of the records at [paths], as they're stored *)
let read_records ?(always = 0) ~max_size paths conn :
    (stored_record list, Caqti_error.t) Lwt_result.t =
  List.map (fun path -> `String path) paths
  |> (fun paths -> Yojson.Safe.to_string (`List paths))
  |> read_until_full conn Queries.read_records ~always ~max_size

(* a record as it's stored. none if it's more than [max_size] bytes, or isn't there *)
let get_small_record t path ~max_size : bytes option Lwt.t =
  match%lwt Util.Sqlite.use_pool t.db (read_records [path] ~max_size) with
  | [Stored {data; _}] ->
      Lwt.return_some data
  | _ ->
      Lwt.return_none

let count_records t : int Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.count_records ()

let list_collections t : string list Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.list_collections

(* this and the next one only change the row, which leaves the repo out of step.
   see commit_changes *)
let put_record t record path : (Cid.t * bytes) Lwt.t =
  let cid, data = Lex.to_cbor_block record in
  let since = Tid.now () in
  let%lwt () =
    Util.Sqlite.use_pool t.db @@ Queries.put_record ~path ~cid ~data ~since
  in
  Lwt.return (cid, data)

let put_record_raw t ~path ~cid ~data ~since : unit Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.put_record ~path ~cid ~data ~since

(* blobs *)

let get_blob_metadata t cid : blob option Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.get_blob ~cid >|= Option.map blob_of_row

(* whoever gets its contents has to close them *)
let rec open_blob ?(attempts = 3) t cid : open_blob option Lwt.t =
  match%lwt get_blob_metadata t cid with
  | None ->
      Lwt.return_none
  | Some ({mimetype; storage; _} as blob) -> (
    match%lwt fetch_file t blob with
    | Ok (Some contents) ->
        Lwt.return_some {cid; mimetype; contents; storage}
    | fetched -> (
      match%lwt get_blob_metadata t cid with
      | Some moved when moved.storage <> storage && attempts > 1 ->
          open_blob ~attempts:(attempts - 1) t cid
      | _ -> (
          let failed e =
            Log.err (fun log ->
                log "failed to read %s: %s" (describe_blob t cid) e ) ;
            Lwt.return_none
          in
          match%lwt find_file t blob fetched with
          | Ok (Some (contents, storage)) ->
              Lwt.return_some {cid; mimetype; contents; storage}
          | Ok None ->
              failed "its file is missing"
          | Error e ->
              failed (Blob_store.error_to_string e) ) ) )

(* only for ones that can't be large. none if it's larger than [max_size] *)
let get_blob ?(max_size = max_int) t cid : blob_with_contents option Lwt.t =
  match%lwt open_blob t cid with
  | None ->
      Lwt.return_none
  | Some {mimetype; contents; storage; _} ->
      Lwt.finalize
        (fun () ->
          if contents.size > max_size then Lwt.return_none
          else
            let%lwt data = Util.Contents.to_bytes contents in
            Lwt.return_some {cid; mimetype; data; storage} )
        contents.close

(* like get_blob_metadata, but only finds blobs that a record in the public repo
   refers to. use this for anything served without auth *)
let get_public_blob_metadata t cid : blob option Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.get_public_blob ~cid
  >|= Option.map blob_of_row

(* includes blobs that have been uploaded but aren't used by any record *)
let list_blobs t ~limit ~cursor : Cid.t list Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.list_blobs ~limit ~cursor

let list_public_blobs ?since t ~limit ~cursor : Cid.t list Lwt.t =
  Util.Sqlite.use_pool t.db
  @@
  match since with
  | Some since ->
      Queries.list_public_blobs_since ~limit ~cursor ~since
  | None ->
      Queries.list_public_blobs ~limit ~cursor

let list_missing_blobs ?(limit = 500) ?(cursor = "") t :
    (string * Cid.t) list Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.list_missing_blobs ~limit ~cursor

(* what the first records that use a blob say it is. they can say anything *)
let get_declared_mimetype t cid : string option Lwt.t =
  let is_valid mimetype =
    String.contains mimetype '/'
    && String.length mimetype <= 255
    && String.for_all (fun c -> c >= ' ' && c <= '~' && c <> '*') mimetype
  in
  let get_type data =
    match find_blobs data with
    | blobs ->
        List.find_map
          (fun ({ref; mime_type; _} : Mist.Blob_ref.t) ->
            if Cid.equal ref cid && is_valid mime_type then Some mime_type
            else None )
          blobs
    | exception _ ->
        None
  in
  Util.Sqlite.use_pool t.db @@ Queries.list_records_with_blob ~cid
  |> Lwt.map (List.find_map get_type)

let count_blobs t : int Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.count_blobs ()

let count_referenced_blobs t : int Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.count_referenced_blobs ()

let count_imported_blobs t : int Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.count_imported_blobs ()

let count_missing_blobs ?(cursor = "") t : int Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.count_missing_blobs ~cursor

(* like the two above, but with what the account's repos in spaces use, for moving it *)

let list_all_missing_blobs ?(cursor = "") t ~limit : Cid.t list Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.list_all_missing_blobs ~limit ~cursor

let count_all_missing_blobs ?(cursor = "") t : int Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.count_all_missing_blobs ~cursor

(* where another server has a blob. none if a record in the public repo uses it, since
   that's where everyone can get it *)
let list_spaces_with_blob t cid ~limit : string list Lwt.t =
  let%lwt {is_public; _} = get_blob_usage t cid in
  if is_public then Lwt.return_nil
  else Util.Sqlite.use_pool t.db @@ Queries.list_spaces_with_blob cid ~limit

(* [is_new_upload] is whether it was uploaded for a new record, and not because the account
   is moving here with its records. another tool that moves it uploads its files like an
   app does, but the account isn't active yet then.

   the write lock is only held while the row is saved, so that a slow upload doesn't hold
   up other writes *)
let store_blob ~is_new_upload t cid mimetype (file : Util.Temp_file.t) :
    unit Lwt.t =
  let rec go ?storage attempts =
    let%lwt usage = get_blob_usage t cid in
    let storage =
      match (storage, usage) with
      | Some storage, _ ->
          storage
      | None, {is_public= true; _} ->
          Blob_store.public_storage ()
      | None, {blob= Some {storage= S3_private _ as current; _}; _}
        when Blob_store.uploads_to_s3 () ->
          current
      | None, _ ->
          Blob_store.new_private_storage ~did:t.did ~cid
    in
    match%lwt write_file t cid storage (New_file file) with
    | Error `Being_deleted when attempts > 1 ->
        go
          ~storage:(Blob_store.new_private_storage ~did:t.did ~cid)
          (attempts - 1)
    | Error e ->
        failwith ("failed to store blob: " ^ write_error_message e)
    | Ok () -> (
      match%lwt
        start_using_file ~is_new_upload t cid storage (fun _ -> Some mimetype)
      with
      | `Lost when attempts > 1 ->
          go (attempts - 1)
      | `Lost | `Not_needed ->
          failwith "failed to store blob: its file was deleted"
      | `Account_deleted ->
          Errors.invalid_request ~name:"RepoNotFound" "the account was deleted"
      | `Saved ->
          Lwt.return_unit )
  in
  let%lwt () = with_blob_lock t cid (fun () -> go 3) in
  tidy_blobs ~cids:[cid] t ; Lwt.return_unit

(* for small ones, which are in memory already *)
let put_blob ?(is_new_upload = true) t cid mimetype data : Cid.t Lwt.t =
  Blob_store.with_new_file ~did:t.did (fun file ->
      let%lwt () = Util.Temp_file.write file data in
      let%lwt () = store_blob ~is_new_upload t cid mimetype file in
      Lwt.return cid )

let add_dropped_blobs cids conn : unit Lwt.t =
  Bulk.chunk_list 500 cids
  |> Lwt_list.iter_s (fun cids ->
      let$! () = Queries.add_dropped_blobs cids conn in
      Lwt.return_unit )

(* the ones that lost their last record when the repo was replaced. only for active
   accounts *)
let delete_dropped_blobs_in_transaction conn : unit Lwt.t =
  let$! cids = Queries.list_dropped_blobs conn in
  let%lwt () = delete_unused_blobs cids conn in
  let$! () = Queries.clear_dropped_blobs conn in
  Lwt.return_unit

(* if it fails, that's no reason to fail what it's a part of *)
let delete_dropped_blobs t : unit Lwt.t =
  try%lwt
    match%lwt Util.Sqlite.use_pool t.db Queries.list_dropped_blobs with
    | [] ->
        Lwt.return_unit
    | _ ->
        let%lwt () = write_transaction t delete_dropped_blobs_in_transaction in
        tidy_blobs t ; Lwt.return_unit
  with exn ->
    Log.warn (fun log ->
        log "failed to delete unused blobs of %s: %s" t.did
          (Printexc.to_string exn) ) ;
    Lwt.return_unit

(* even if something still uses it *)
let delete_blob t cid : unit Lwt.t =
  let%lwt () =
    write_transaction t (fun conn ->
        let$! row = Queries.delete_blob cid conn in
        match row with
        | Some row ->
            discard_file cid (Blob_store.storage_of_row row) conn
        | None ->
            Lwt.return_unit )
  in
  tidy_blobs t ; Lwt.return_unit

let list_blob_refs t path : Cid.t list Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.list_blob_refs path

let put_blob_ref t path cid : unit Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.put_blob_ref path cid

let put_blob_refs t path cids : (unit, exn) Lwt_result.t =
  if List.is_empty cids then Lwt.return_ok ()
  else
    Lwt_result.map (fun _ -> ())
    @@ Util.Sqlite.multi_query t.db
         (List.map (fun cid -> Queries.put_blob_ref cid path) cids)

let clear_blob_refs t path cids : unit Lwt.t =
  if List.is_empty cids then Lwt.return_unit
  else Util.Sqlite.use_pool t.db @@ Queries.clear_blob_refs path cids

let list_s3_blobs t ~limit ~cursor : Cid.t list Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.list_s3_blobs ~limit ~cursor

let list_local_blobs t ~limit ~cursor : Cid.t list Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.list_local_blobs ~limit ~cursor

(* changes to the repo *)

(* events of commits that are saved, but maybe not in the firehose yet. that's in
   another database, so if one is only added once its commit is saved, it could
   get lost in between. by rev, so the oldest is first *)
let list_pending_events t : (string * bytes) list Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.list_pending_events ()

let delete_pending_event t rev : unit Lwt.t =
  Util.Sqlite.use_pool t.db @@ Queries.delete_pending_event ~rev

(* only looks into the file if the store isn't open yet, so that it's cheap enough
   to do for every account. the lock is because connect fails if it has to change a
   new file while this has it open *)
let has_pending_events did : bool Lwt.t =
  with_connect_lock did
  @@ fun () ->
  match Hashtbl.find_opt pool_cache did with
  | Some t ->
      let%lwt events = list_pending_events t in
      Lwt.return (not (List.is_empty events))
  | None ->
      let location = db_location did in
      if not (Sys.file_exists (Util.Constants.user_db_filepath did)) then
        Lwt.return_false
      else
        Util.Sqlite.with_connection
          (Uri.add_query_param' location ("create", "false"))
          (fun conn ->
            let$! is_migrated = Queries.has_pending_events_table () conn in
            if is_migrated then Queries.has_pending_events () conn
            else Lwt.return_ok false )

type record_change =
  | Put of {cid: Cid.t; data: bytes; since: Tid.t; blobs: Cid.t list}
  | Remove

(* for everyone who's reading the repo as it was before its records at [paths] are
   replaced. has to be done before that's committed, or they wouldn't find them *)
let keep_replaced_records t paths conn : unit Lwt.t =
  let$! records = Queries.list_record_sizes paths conn in
  (* there's no limit on how much can be deleted at once. this doesn't read more than
     what can be kept *)
  let _, cids =
    List.fold_left
      (fun (size, cids) (cid, length) ->
        if size + length > !Replaced_records.max_repo_size then (size, cids)
        else (size + length, cid :: cids) )
      (0, []) records
  in
  let$! records = Queries.get_records_by_cids cids conn in
  Replaced_records.add t.did
    (List.map (fun ({cid; data} : block) -> (cid, data)) records) ;
  Lwt.return_unit

(* moves the repo from the commit [expected] to [commit], along with everything
   that has to agree with it, or changes nothing at all. needs the write lock.
   returns false if the repo isn't at [expected], which only happens when another
   process has written to it. [event] is what the firehose has to be told about it,
   see list_pending_events *)
let commit_changes ?(replace_mst = false) ?event t ~(expected : Cid.t option)
    ~commit:(commit_cid, commit_data) ~(blocks : (Cid.t * bytes) list)
    ~(records : (string * record_change) list) : bool Lwt.t =
  let committed = ref false in
  let changed_blobs = ref [] and ref_changes = new_ref_changes () in
  let%lwt () =
    Replaced_records.while_writing t.did
    @@ fun ~keep ->
    Util.Sqlite.use_pool ~timeout:600. t.db (fun conn ->
        Util.Sqlite.transact ~immediate:true conn (fun () ->
            let$! current = Queries.get_commit conn in
            if not (Option.equal Cid.equal (Option.map fst current) expected)
            then Lwt.return_ok ()
            else
              let$! () =
                if replace_mst then Queries.clear_mst conn else Lwt.return_ok ()
              in
              let$! () = Bulk.put_blocks blocks conn in
              let%lwt () =
                if keep then keep_replaced_records t (List.map fst records) conn
                else Lwt.return_unit
              in
              let%lwt unused =
                Lwt_list.fold_left_s
                  (fun unused (path, change) ->
                    let$! old_blobs =
                      Queries.delete_blob_refs_for_path path conn
                    in
                    let%lwt () =
                      if List.is_empty old_blobs then Lwt.return_unit
                      else
                        let$! old = Queries.get_record ~path conn in
                        let data =
                          Option.fold old ~none:Bytes.empty
                            ~some:(fun (_, data, _) -> data )
                        in
                        count_refs ref_changes ~sign:(-1) data old_blobs ;
                        Lwt.return_unit
                    in
                    let%lwt () =
                      match change with
                      | Put {cid; data; since; blobs} ->
                          changed_blobs := List.rev_append blobs !changed_blobs ;
                          let$! () =
                            Queries.put_record ~path ~cid ~data ~since conn
                          in
                          (* some refs are to blobs that are only linked to, see
                             backfill_blob_refs *)
                          let linked =
                            if List.is_empty old_blobs then []
                            else
                              let raw_cids = find_raw_cids data in
                              List.filter
                                (fun blob -> Cid.Set.mem blob raw_cids)
                                old_blobs
                          in
                          (* like before, where they were counted too *)
                          count_refs ref_changes ~sign:1 data (blobs @ linked) ;
                          Lwt_list.iter_s
                            (fun blob ->
                              let$! () = Queries.put_blob_ref blob path conn in
                              Lwt.return_unit )
                            (blobs @ linked)
                      | Remove ->
                          let$! () = Queries.delete_record path conn in
                          Lwt.return_unit
                    in
                    Lwt.return (List.rev_append old_blobs unused) )
                  [] records
              in
              (* a blob can move from one record to another, so this has to wait
                 until all of the refs are up to date *)
              let%lwt () = use_new_uploads ref_changes conn in
              let%lwt () = delete_unused_blobs unused conn in
              changed_blobs := List.rev_append unused !changed_blobs ;
              let$! () = Queries.put_commit commit_cid commit_data conn in
              let$! () =
                match event with
                | Some (rev, data) ->
                    Queries.put_pending_event ~rev ~data conn
                | None ->
                    Lwt.return_ok ()
              in
              committed := true ;
              Lwt.return_ok () ) )
  in
  if !committed && not (List.is_empty !changed_blobs) then
    tidy_blobs t ~cids:!changed_blobs ;
  Lwt.return !committed
