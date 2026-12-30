(* a repo that's being imported, until it replaces the one that's here.

   it can be too large for the memory, and its blocks can be in any order. so they go into
   a database of their own, which also has everything else that needs to be known about
   them. nothing here takes up more memory for a larger repo *)

open Util.Rapper
open Util.Syntax

type t =
  { conn: Caqti_lwt.connection
  ; pause: unit -> unit Lwt.t
  ; mutable blocks: int  (** also the id of the last one *)
  ; mutable received: int  (** in bytes, like everything below *)
  ; mutable has_blob_refs: bool
  ; mutable records_size: int  (** with their paths *)
  ; mutable refs_size: int  (** the paths and cids of the records' blobs *)
  ; mutable saved_size: int
        (** about what all of it takes up once it's saved *) }

type record = {path: string; cid: Cid.t; data: bytes; blobs: Cid.t list}

(* there isn't enough space on the disk, which says nothing about the repo *)
exception Not_enough_space

(* for people, if it isn't the repo's fault *)
let explain_error = function
  | Not_enough_space ->
      "this server doesn't have enough disk space for the repository right now"
  | exn ->
      Util.Sqlite.explain_error exn
      |> Option.value ~default:(Printexc.to_string exn)

let mb = 1024 * 1024

(* for a whole repo, and for all of its records, and what's saved about their blobs.
   records that are the same are only sent once, but each of them counts here *)
let max_size = ref Env.max_repo_import_size

(* records can be up to 1 MB. ones that were made here can be larger, but not larger than
   this *)
let max_block_size = Util.Http.max_record_size

(* with its cid *)
let max_section_size = max_block_size + 64

(* nodes and commits are decoded, which takes up much more memory. a node usually has
   about four records, and this is enough for more than two thousand *)
let max_node_size = mb / 4

let max_commit_size = 64 * 1024

(* there's a layer for every two zeros that the hash of a key can start with, and it has
   256 bits *)
let max_depth = 128

(* what always has to stay free *)
let spare_space = 100 * mb

(* so many bytes are read or written at once, or so many rows *)
let batch_size = mb

let batch_length = 1000

(* the data comes last, or sqlite would have to go through it to get to the other
   columns. all cids are bytes here, which are a lot shorter *)
let tables =
  [ {| CREATE TABLE block (
         id INTEGER PRIMARY KEY,
         cid BLOB NOT NULL,
         blobs INTEGER NOT NULL,
         -- why it can't be a record, if it can't
         error TEXT,
         data BLOB NOT NULL
       ) |}
  ; {| CREATE TABLE blob_ref (
         block INTEGER NOT NULL,
         cid BLOB NOT NULL,
         PRIMARY KEY (block, cid)
       ) WITHOUT ROWID |}
  ; (* the tree's, each one after the node that links to it *)
    {| CREATE TABLE node (
         id INTEGER PRIMARY KEY,
         block INTEGER NOT NULL UNIQUE,
         depth INTEGER NOT NULL,
         -- the key that comes before all of its keys
         previous TEXT NOT NULL
       ) |}
  ; {| CREATE TABLE record (
         path TEXT NOT NULL PRIMARY KEY,
         block INTEGER NOT NULL,
         size INTEGER NOT NULL
       ) WITHOUT ROWID |}
  ]

(* only once all blocks are there, since that's a lot faster *)
let index = "CREATE INDEX block_cid_idx ON block (cid)"

(* what that takes up for each block, with the files that it's sorted in *)
let index_space = 150

module Queries = struct
  (* each one is [start, length, blobs, error]. that's where its data is, right after
     the cid *)
  let put_blocks =
    [%rapper
      execute
        {sql| INSERT INTO block (id, cid, blobs, error, data)
              SELECT %int{first} + key,
                substr(%Octets{data}, json_extract(value, '$[0]') - 35, 36),
                json_extract(value, '$[2]'), json_extract(value, '$[3]'),
                substr(%Octets{data}, json_extract(value, '$[0]') + 1,
                  json_extract(value, '$[1]'))
              FROM json_each(%string{blocks})
        |sql}]

  (* the blocks, in the same order as the cids *)
  let put_blob_refs =
    [%rapper
      execute
        {sql| INSERT INTO blob_ref (block, cid)
              SELECT value, substr(%Octets{cids}, key * 36 + 1, 36)
              FROM json_each(%string{blocks})
        |sql}]

  (* takes the cids, and where each one starts. returns a row for each one, in the same
     order. if a block was sent more than once, it's the first one *)
  let find_blocks =
    [%rapper
      get_many
        {sql| SELECT @int?{block.id}, @int?{length(block.data)},
                @int?{block.blobs}, @string?{block.error}
              FROM json_each(%string{positions}) AS wanted
              LEFT JOIN block ON block.id = (
                SELECT found.id FROM block AS found
                WHERE found.cid = substr(%Octets{cids}, wanted.value, 36)
                ORDER BY found.id
                LIMIT 1
              )
              ORDER BY wanted.key
        |sql}]

  let get_blocks =
    [%rapper
      get_many
        {sql| SELECT @int{id}, @Octets{cid}, @Octets{data} FROM block
              WHERE id IN (SELECT value FROM json_each(%string{ids}))
        |sql}]

  let get_blob_refs =
    [%rapper
      get_many
        {sql| SELECT @int{block}, @Octets{cid} FROM blob_ref
              WHERE block IN (SELECT value FROM json_each(%string{ids}))
        |sql}]

  let put_nodes =
    [%rapper
      execute
        {sql| INSERT INTO node (block, depth, previous)
              SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]'),
                json_extract(value, '$[2]')
              FROM json_each(%string{nodes}) WHERE TRUE
              ON CONFLICT DO NOTHING
        |sql}]

  let list_nodes =
    [%rapper
      get_many
        {sql| SELECT @int{node.id}, @int{node.block}, @int{node.depth},
                @string{node.previous}, @int{length(block.data)}
              FROM node JOIN block ON block.id = node.block
              WHERE node.id > %int{after}
              ORDER BY node.id
              LIMIT %int{limit}
        |sql}]

  let put_records =
    [%rapper
      execute
        {sql| INSERT INTO record (path, block, size)
              SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]'),
                json_extract(value, '$[2]')
              FROM json_each(%string{records}) WHERE TRUE
              ON CONFLICT (path) DO UPDATE SET block = excluded.block, size = excluded.size
        |sql}]

  let list_records =
    [%rapper
      get_many
        {sql| SELECT @string{path}, @int{block}, @int{size} FROM record
              WHERE path > %string{after}
              ORDER BY path
              LIMIT %int{limit}
        |sql}]

  let count_records =
    [%rapper get_one {sql| SELECT @int{COUNT(*)} FROM record |sql}] ()
end

(* how much of a repo is kept in the memory while it arrives, which can take hours *)
let cache_size = "PRAGMA cache_size=-1024"

let to_json rows = Yojson.Safe.to_string (`List rows)

let ints_to_json ints = to_json (List.map (fun n -> `Int n) ints)

(* all of them are in 36 bytes. one without a digest is shorter. no block can have it, but
   a blob in a record can *)
let pack_cids (cids : Cid.t list) : bytes =
  let packed = Bytes.make (36 * List.length cids) '\000' in
  List.iteri
    (fun i ({bytes; _} : Cid.t) ->
      Bytes.blit bytes 0 packed (36 * i) (Bytes.length bytes) )
    cids ;
  packed

let unpack_cid (bytes : bytes) : Cid.t =
  Cid.decode (Bytes.sub bytes 0 (4 + Bytes.get_uint8 bytes 3))

let execute conn query =
  let module C = (val conn : Caqti_lwt.CONNECTION) in
  let$! () =
    C.exec
      Caqti_request.Infix.(Caqti_type.(unit ->. unit) ~oneshot:true query)
      ()
  in
  Lwt.return_unit

(* how much more each of the repos that are being saved right now needs *)
let reservations : (unit -> int) list ref = ref []

(* fails if there isn't enough for [size] more *)
let check_space ?(spare = spare_space) size =
  let reserved =
    List.fold_left (fun total needed -> total + needed ()) 0 !reservations
  in
  let needed = size + reserved + spare in
  let free = Util.free_space Util.Constants.data_dir in
  if free < needed then (
    Logs.err (fun m ->
        m
          "there isn't enough disk space for importing a repo: %d MB are free, \
           %d MB are needed"
          (free / mb) (needed / mb) ) ;
    raise Not_enough_space )

let with_new (f : t -> 'a Lwt.t) : 'a Lwt.t =
  check_space 0 ;
  Util.Sqlite.with_temporary (fun conn ->
      let%lwt () = Lwt_list.iter_s (execute conn) (cache_size :: tables) in
      f
        { conn
        ; pause= Util.make_pauses ()
        ; blocks= 0
        ; received= 0
        ; has_blob_refs= false
        ; records_size= 0
        ; refs_size= 0
        ; saved_size= 0 } )

(* receiving its blocks *)

let too_large () =
  Printf.ksprintf failwith
    "the repository is larger than the %d MB that this PDS allows"
    (!max_size / mb)

let put_blocks t (blocks : (Cid.t * bytes * (Cid.t list, string) result) list) =
  let first = t.blocks + 1 in
  let _, rows =
    List.fold_left_map
      (fun stop ((cid : Cid.t), data, blobs) ->
        let start = stop + Bytes.length cid.bytes in
        let length = Bytes.length data in
        let blob_count, error =
          match blobs with
          | Ok blobs ->
              (List.length blobs, `Null)
          | Error reason ->
              (0, `String reason)
        in
        (start + length, `List [`Int start; `Int length; `Int blob_count; error]) )
      0 blocks
  in
  let$! () =
    Queries.put_blocks ~first ~blocks:(to_json rows)
      ~data:
        ( List.concat_map
            (fun ((cid : Cid.t), data, _) -> [cid.bytes; data])
            blocks
        |> Bytes.concat Bytes.empty )
      t.conn
  in
  t.blocks <- t.blocks + List.length blocks ;
  let refs =
    List.mapi
      (fun i (_, _, blobs) ->
        Result.value blobs ~default:[] |> List.map (fun cid -> (first + i, cid)) )
      blocks
    |> List.concat
  in
  if List.is_empty refs then Lwt.return_unit
  else (
    t.has_blob_refs <- true ;
    let blocks, cids = List.split refs in
    let$! () =
      Queries.put_blob_refs ~blocks:(ints_to_json blocks) ~cids:(pack_cids cids)
        t.conn
    in
    Lwt.return_unit )

(* fails if a block isn't what its cid says *)
let receive t (blocks : (Cid.t * bytes) Lwt_seq.t) : unit Lwt.t =
  let check (cid, data) =
    let%lwt () = t.pause () in
    let ({codec; bytes; _} : Cid.t) = cid in
    t.received <- t.received + Bytes.length bytes + Bytes.length data ;
    if t.received > !max_size then too_large () ;
    if not (Cid.equal (Cid.create codec data) cid) then
      failwith ("CAR block does not match cid " ^ Cid.to_string cid) ;
    (* it's only known later which blocks are records *)
    let blobs =
      try Ok (Mist.Lex.blob_cids_of_cbor data)
      with Failure reason | Invalid_argument reason -> Error reason
    in
    Lwt.return (cid, data, blobs)
  in
  let%lwt () =
    Lwt_seq.map_s check blocks
    |> Util.in_batches ~max_length:batch_length ~max_size:batch_size
         ~size:(fun (_, data, _) -> Bytes.length data )
    |> Lwt_seq.iter_s (fun blocks -> check_space 0 ; put_blocks t blocks)
  in
  check_space (t.blocks * index_space) ;
  (* the rest is only for one or two repos at a time *)
  let%lwt () = execute t.conn "PRAGMA cache_size=-16384" in
  execute t.conn index

type block = {id: int; size: int; blob_count: int; error: string option}

(* none for the ones that weren't sent *)
let find_blocks t cids : block option list Lwt.t =
  let$! rows =
    Queries.find_blocks t.conn ~cids:(pack_cids cids)
      ~positions:(ints_to_json (List.mapi (fun i _ -> (36 * i) + 1) cids))
  in
  let to_block = function
    | Some id, Some size, Some blob_count, error ->
        Some {id; size; blob_count; error}
    | _ ->
        None
  in
  Lwt.return (List.map to_block rows)

let get_blocks t ids : (int, Cid.t * bytes) Hashtbl.t Lwt.t =
  let$! rows = Queries.get_blocks ~ids:(ints_to_json ids) t.conn in
  List.to_seq rows
  |> Seq.map (fun (id, cid, data) -> (id, (Cid.decode cid, data)))
  |> Hashtbl.of_seq |> Lwt.return

let get_commit t cid : bytes Lwt.t =
  match%lwt find_blocks t [cid] with
  | [Some {id; size; _}] when size <= max_commit_size ->
      let%lwt blocks = get_blocks t [id] in
      Lwt.return (snd (Hashtbl.find blocks id))
  | [Some _] ->
      failwith "invalid commit: it's too large"
  | _ ->
      failwith "commit block not found in CAR"

(* calls [f] with as many rows at once as [max_size] allows, or with one that's larger.
   [list] gets the ones after a key. [f] can add rows to the end *)
let iter_batches ~list ~key ~size ~max_size ~first f : unit Lwt.t =
  let rec take batch total = function
    | row :: rest when List.is_empty batch || total + size row <= max_size ->
        take (row :: batch) (total + size row) rest
    | rest ->
        (List.rev batch, rest)
  in
  let rec go_through = function
    | [] ->
        Lwt.return_unit
    | rows ->
        let batch, rest = take [] 0 rows in
        let%lwt () = f batch in
        go_through rest
  in
  let rec go after =
    let$! rows = list ~after ~limit:batch_length in
    match Mist.Util.last rows with
    | None ->
        Lwt.return_unit
    | Some last ->
        let%lwt () = go_through rows in
        go (key last)
  in
  go first

(* checking the tree *)

let assert_found ~what cid = function
  | Some block ->
      block
  | None ->
      failwith (Printf.sprintf "missing %s block: %s" what (Cid.to_string cid))

(* sqlite's pages have 4 KB. what's too long for the one it's in continues in others,
   which it doesn't share. returns what's left of it, and the size of the others *)
let split_long ~max_length length =
  if length <= max_length then (length, 0)
  else
    let rest = 489 + ((length - 489) mod 4092) in
    let rest = if rest > max_length then 489 else rest in
    (rest, (length - rest + 4091) / 4092 * 4096)

(* about what a row takes up in a table. they're added at the end, so its pages have as
   many as they can *)
let row_size length =
  let length, others = split_long ~max_length:4061 length in
  (4096 / (4088 / (length + 10))) + others

(* the same for an index, whose pages always have some space left *)
let index_entry_size length =
  let length, others = split_long ~max_length:1002 (length + 10) in
  (length * 4 / 3) + others

let cid_size = 59

(* everything is in the tables of user_store.ml, with cids as text *)
let saved_node_size size =
  row_size (cid_size + size) + index_entry_size cid_size

let saved_record_size ~path_size size =
  let rev_size = 13 in
  row_size (path_size + cid_size + rev_size + size)
  + index_entry_size path_size + index_entry_size cid_size
  + index_entry_size rev_size

let saved_blob_ref_size ~path_size =
  row_size (path_size + cid_size) + (2 * index_entry_size (path_size + cid_size))

let put_nodes t nodes : unit Lwt.t =
  let rows =
    List.map
      (fun (cid, found, depth, previous) ->
        let {id; size; _} = assert_found ~what:"mst node" cid found in
        if size > max_node_size then failwith "an mst node is too large" ;
        if depth > max_depth then failwith "the mst is too deep" ;
        t.saved_size <- t.saved_size + saved_node_size size ;
        `List [`Int id; `Int depth; `String previous] )
      nodes
  in
  (* one that's there already has the same records *)
  let$! () = Queries.put_nodes ~nodes:(to_json rows) t.conn in
  Lwt.return_unit

let put_records t records : unit Lwt.t =
  let rows =
    List.map
      (fun (cid, found, path) ->
        let {id; size; blob_count; error} =
          assert_found ~what:"record" cid found
        in
        Option.iter
          (fun reason -> failwith (Printf.sprintf "%s: %s" path reason))
          error ;
        let path_size = String.length path in
        t.records_size <- t.records_size + size + path_size ;
        t.refs_size <- t.refs_size + (blob_count * (path_size + cid_size)) ;
        t.saved_size <-
          t.saved_size
          + saved_record_size ~path_size size
          + (blob_count * saved_blob_ref_size ~path_size) ;
        `List [`String path; `Int id; `Int size] )
      records
  in
  if t.records_size > !max_size || t.refs_size > !max_size then too_large () ;
  check_space 0 ;
  let$! () = Queries.put_records ~records:(to_json rows) t.conn in
  Lwt.return_unit

(* finds all nodes and records of the tree, and fails if some of it is missing *)
let read_tree t root : unit Lwt.t =
  let put_links links =
    let%lwt found = find_blocks t (List.map (fun (cid, _) -> cid) links) in
    let nodes, records =
      List.combine links found
      |> List.partition_map (fun ((cid, link), found) ->
          match link with
          | `Node (depth, previous) ->
              Left (cid, found, depth, previous)
          | `Record path ->
              Right (cid, found, path) )
    in
    let%lwt () = put_nodes t nodes in
    put_records t records
  in
  let%lwt () = put_links [(root, `Node (0, ""))] in
  iter_batches ~first:0 ~max_size:(batch_size / 4)
    ~list:(fun ~after ~limit -> Queries.list_nodes ~after ~limit t.conn)
    ~key:(fun (id, _, _, _, _) -> id)
    ~size:(fun (_, _, _, _, size) -> size)
    (fun nodes ->
      let%lwt blocks =
        get_blocks t (List.map (fun (_, block, _, _, _) -> block) nodes)
      in
      (* in the order of the keys, so that they're saved in that order *)
      Lwt_seq.of_list nodes
      |> Lwt_seq.flat_map (fun (_, block, depth, previous, _) ->
          let _, data = Hashtbl.find blocks block in
          Mist.Mst.read_links ~previous data
          |> List.map (function
            | Mist.Mst.Subtree {cid; previous} ->
                (cid, `Node (depth + 1, previous))
            | Record {key; cid} ->
                (cid, `Record key) )
          |> Lwt_seq.of_list )
      |> Lwt_seq.map_s (fun link ->
          let%lwt () = t.pause () in
          Lwt.return link )
      |> Util.in_batches ~max_length:batch_length ~max_size:batch_length
           ~size:(fun _ -> 1 )
      |> Lwt_seq.iter_s put_links )

let count_records t : int Lwt.t =
  let$! count = Queries.count_records t.conn in
  Lwt.return count

(* saving it *)

let file_size path =
  match Unix.stat path with
  | {st_size; _} ->
      st_size
  | exception Unix.Unix_error _ ->
      0

(* fails if there isn't enough space for saving the repo in [db], and keeps it for this one
   while [f] runs. everything is written twice, first to the wal, and then from there to
   the database *)
let with_space t ~db (f : unit -> 'a Lwt.t) : 'a Lwt.t =
  let size = 2 * t.saved_size in
  check_space size ;
  let size_before = file_size db in
  let needed () =
    let in_wal = file_size (db ^ "-wal") in
    let in_db = Int.max 0 (file_size db - size_before) in
    (* [size] is only about right, but what's in the wal has to fit into the database *)
    Int.max 0 (Int.max (size - in_wal) in_wal - in_db)
  in
  reservations := needed :: !reservations ;
  Lwt.finalize f (fun () ->
      reservations := List.filter (( != ) needed) !reservations ;
      Lwt.return_unit )

(* fails if there isn't enough space for going on inside of [with_space]. if it was only
   noticed after the transaction, the wal would stay, and nothing could be written
   anymore. what others have written meanwhile is no reason to stop yet *)
let check_space_left () = check_space ~spare:(spare_space / 2) 0

(* calls [f] with a few nodes at a time *)
let iter_nodes t (f : (Cid.t * bytes) list -> unit Lwt.t) : unit Lwt.t =
  iter_batches ~first:0 ~max_size:batch_size
    ~list:(fun ~after ~limit -> Queries.list_nodes ~after ~limit t.conn)
    ~key:(fun (id, _, _, _, _) -> id)
    ~size:(fun (_, _, _, _, size) -> size)
    (fun nodes ->
      let ids = List.map (fun (_, block, _, _, _) -> block) nodes in
      let%lwt blocks = get_blocks t ids in
      let%lwt () = f (List.map (Hashtbl.find blocks) ids) in
      t.pause () )

(* the same for the records, in the order of their paths *)
let iter_records t (f : record list -> unit Lwt.t) : unit Lwt.t =
  iter_batches ~first:"" ~max_size:batch_size
    ~list:(fun ~after ~limit -> Queries.list_records ~after ~limit t.conn)
    ~key:(fun (path, _, _) -> path)
    ~size:(fun (_, _, size) -> size)
    (fun records ->
      let ids = List.map (fun (_, block, _) -> block) records in
      let%lwt blocks = get_blocks t ids in
      let%lwt refs =
        if t.has_blob_refs then
          let$! refs = Queries.get_blob_refs ~ids:(ints_to_json ids) t.conn in
          Lwt.return refs
        else Lwt.return_nil
      in
      let blobs = Hashtbl.create 16 in
      List.iter
        (fun (block, cid) -> Hashtbl.add blobs block (unpack_cid cid))
        refs ;
      let%lwt () =
        f
          (List.map
             (fun (path, block, _) ->
               let cid, data = Hashtbl.find blocks block in
               {path; cid; data; blobs= Hashtbl.find_all blobs block} )
             records )
      in
      t.pause () )
