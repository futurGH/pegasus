open Storage
module String_map = Dag_cbor.String_map

type node_raw =
  { (* link to lower level left subtree with all keys sorting before this node *)
    l: Cid.t option
  ; (* ordered list of entries in this node *)
    e: entry_raw list }

and entry_raw =
  { (* length of prefix shared with previous path *)
    p: int
  ; (* remainder of path for this entry, after the first p characters *)
    k: bytes
  ; (* link to the CBOR record data for this entry *)
    v: Cid.t
  ; (* link to lower level right subtree with all keys sorting after this entry, but before the next entry *)
    t: Cid.t option }

let encode_entry_raw entry : Dag_cbor.value =
  `Map
    (String_map.of_list
       [ ("p", `Integer (Int64.of_int entry.p))
       ; ("k", `Bytes entry.k)
       ; ("v", `Link entry.v)
       ; ("t", match entry.t with Some t -> `Link t | None -> `Null) ] )

let encode_node_raw node : Dag_cbor.value =
  `Map
    (String_map.of_list
       [ ("l", match node.l with Some l -> `Link l | None -> `Null)
       ; ("e", `Array (Array.of_list (List.map encode_entry_raw node.e))) ] )

(* decodes a node from cbor bytes *)
let decode_block_raw b : node_raw =
  match Dag_cbor.decode b with
  | `Map node ->
      if not (String_map.mem "e" node) then
        raise (Invalid_argument "mst node missing 'e'") ;
      let l =
        if String_map.mem "l" node then
          match String_map.find "l" node with `Link l -> Some l | _ -> None
        else None
      in
      let e_array =
        match String_map.find "e" node with `Array e -> e | _ -> [||]
      in
      let e =
        Array.to_list
        @@ Array.map
             (fun (entry : Dag_cbor.value) ->
               match entry with
               | `Map entry ->
                   { p=
                       ( entry |> String_map.find "p"
                       |> function
                       | `Integer p ->
                           Int64.to_int p
                       | _ ->
                           raise (Invalid_argument "mst entry missing 'p'") )
                   ; k=
                       ( entry |> String_map.find "k"
                       |> function
                       | `Bytes k ->
                           k
                       | _ ->
                           raise (Invalid_argument "mst entry missing 'k'") )
                   ; v=
                       ( entry |> String_map.find "v"
                       |> function
                       | `Link v ->
                           v
                       | _ ->
                           raise (Invalid_argument "mst entry missing 'v'") )
                   ; t=
                       ( entry |> String_map.find "t"
                       |> function `Link t -> Some t | _ -> None ) }
               | _ ->
                   raise (Invalid_argument "non-map mst entry") )
             e_array
      in
      {l; e}
  | _ ->
      raise (Invalid_argument "invalid block")

(* items yielded by ordered stream; either an mst node block or a record cid *)
type ordered_item = Node of Cid.t * bytes | Leaf of Cid.t

(* how far an ordered stream has got: the nodes that it's in, the innermost one first,
   and how many of the subtrees and records in each one it's done with *)
type position = (Cid.t * int) list

type stream_item =
  { item: ordered_item
  ; after: position
  ; held: unit -> int
        (** about how many bytes it takes to keep the rest of the stream in memory *)
  }

(* a node that's part of the tree isn't in the blockstore *)
exception Missing_node of Cid.t

let () =
  Printexc.register_printer (function
    | Missing_node cid ->
        Some ("missing mst node block: " ^ Cid.to_string cid)
    | _ ->
        None )

type node =
  { layer: int
  ; mutable left: node option Lwt.t Lazy.t
  ; mutable entries: entry list }

and entry =
  {layer: int; key: string; value: Cid.t; right: node option Lwt.t Lazy.t}

type node_or_entry = Node of node | Entry of entry

let ( >>? ) lazy_opt_lwt f =
  let%lwt result = Lazy.force lazy_opt_lwt in
  f result

type block_walk_item =
  | Walk_node of Cid.t * string
  | Walk_leaf of string * Cid.t

(* walk an in-memory CAR block map once, yielding canonical key order while also
   collecting the MST blocks *)
let blocks_and_leaves_from_blocks ?(strict = false) (blocks : Block_map.t)
    (root : Cid.t) : (Cid.t * bytes) list * (string * Cid.t) list =
  let leaves_rev = ref [] in
  let nodes_rev = ref [] in
  let visited = Hashtbl.create 128 in
  let stack = Stack.create () in
  Stack.push (Walk_node (root, "")) stack ;
  while not (Stack.is_empty stack) do
    match Stack.pop stack with
    | Walk_leaf (key, cid) ->
        leaves_rev := (key, cid) :: !leaves_rev
    | Walk_node (cid, prefix) ->
        if not (Hashtbl.mem visited cid) then (
          Hashtbl.add visited cid () ;
          match Block_map.get cid blocks with
          | None ->
              if strict then
                failwith ("missing mst node block: " ^ Cid.to_string cid)
          | Some bytes -> (
            try
              let node = decode_block_raw bytes in
              nodes_rev := (cid, bytes) :: !nodes_rev ;
              (* build the reverse of [leaf; right subtree; ...]
                 pushing it in list order makes the stack visit entries
                 in ascending order *)
              let last_key = ref prefix in
              let entry_tasks_rev = ref [] in
              List.iter
                (fun (entry : entry_raw) ->
                  let key_prefix =
                    if entry.p = 0 then ""
                    else if entry.p <= String.length !last_key then
                      String.sub !last_key 0 entry.p
                    else !last_key
                  in
                  let full_key = key_prefix ^ Bytes.to_string entry.k in
                  last_key := full_key ;
                  entry_tasks_rev :=
                    match entry.t with
                    | Some right_cid ->
                        Walk_node (right_cid, full_key)
                        :: Walk_leaf (full_key, entry.v)
                        :: !entry_tasks_rev
                    | None ->
                        Walk_leaf (full_key, entry.v) :: !entry_tasks_rev )
                node.e ;
              List.iter (fun item -> Stack.push item stack) !entry_tasks_rev ;
              Option.iter
                (fun left_cid -> Stack.push (Walk_node (left_cid, prefix)) stack)
                node.l
            with Invalid_argument _ when not strict -> () ) )
  done ;
  (List.rev !nodes_rev, List.rev !leaves_rev)

(* extracts leaves from a block map in canonical key order *)
let leaves_from_blocks (blocks : Block_map.t) (root : Cid.t) :
    (string * Cid.t) list =
  snd (blocks_and_leaves_from_blocks blocks root)

(* extracts just mst node cids (non-leaf blocks) from a block map *)
let mst_node_cids_from_blocks (blocks : Block_map.t) (root : Cid.t) : Cid.t list
    =
  blocks_and_leaves_from_blocks blocks root |> fst |> List.map fst

module type Intf = sig
  module Store : Writable_blockstore

  type t = {blockstore: Store.t; root: Cid.t}

  val create : Store.t -> Cid.t -> t

  val retrieve_node_raw : t -> Cid.t -> node_raw option Lwt.t

  val retrieve_node : ?layer_hint:int -> t -> Cid.t -> node option Lwt.t

  val retrieve_node_lazy :
    layer_hint:int -> t -> Cid.t -> node option Lwt.t lazy_t

  val get_node_height : ?layer_hint:int -> t -> node_raw -> int Lwt.t

  val traverse : t -> (string -> Cid.t -> unit) -> unit Lwt.t

  val build_map : t -> Cid.t String_map.t Lwt.t

  val to_blocks_stream : t -> (Cid.t * bytes) Lwt_seq.t

  val to_ordered_stream :
       ?on_missing:(Cid.t -> unit Lwt.t)
    -> ?get_blocks:(Cid.t list -> Block_map.with_missing Lwt.t)
    -> ?after:position
    -> t
    -> stream_item Lwt_seq.t

  val serialize : t -> node -> (Cid.t * bytes, exn) Lwt_result.t

  val find_with_path :
    t -> string -> (Cid.t option * (Cid.t * bytes) list) Lwt.t

  val proof_for_keys : t -> Cid.t -> string list -> Block_map.t Lwt.t

  val leaf_count : t -> int Lwt.t

  val layer : t -> int Lwt.t

  val all_nodes : t -> (Cid.t * bytes) list Lwt.t

  val create_empty : Store.t -> (t, exn) Lwt_result.t

  val of_assoc : Store.t -> (string * Cid.t) list -> t Lwt.t

  val add : t -> string -> Cid.t -> t Lwt.t

  val delete : t -> string -> t Lwt.t

  val add_rebuild : t -> string -> Cid.t -> t Lwt.t

  val delete_rebuild : t -> string -> t Lwt.t

  val collect_nodes_and_leaves :
    t -> ((Cid.t * bytes) list * Cid.Set.t * Cid.Set.t) Lwt.t

  val leaves_of_node : node -> (string * Cid.t) list Lwt.t

  val leaves_of_root : t -> (string * Cid.t) list Lwt.t

  val get_min_key : t -> Cid.t -> string option Lwt.t

  val get_max_key : t -> Cid.t -> string option Lwt.t

  val equal : t -> t -> bool Lwt.t
end

module Make (Store : Writable_blockstore) : Intf with module Store = Store =
struct
  module Store = Store

  type bs = Store.t

  type t = {blockstore: bs; root: Cid.t}

  let create blockstore root = {blockstore; root}

  let entries_are_sorted (entries : entry list) : bool =
    let rec aux prev_key = function
      | [] ->
          true
      | e :: tl ->
          if String.compare prev_key e.key <= 0 then aux e.key tl else false
    in
    match entries with [] -> true | e :: tl -> aux e.key tl

  (* we try to batch reads from the blockstore when possible
     200 seems like a sane upper limit for that *)
  let batch_size = 200

  let take_n n lst =
    if n <= 0 then ([], lst)
    else
      let rec loop acc remaining xs =
        match (remaining, xs) with
        | 0, _ ->
            (List.rev acc, xs)
        | _, [] ->
            (List.rev acc, [])
        | _, x :: xs' ->
            loop (x :: acc) (remaining - 1) xs'
      in
      loop [] n lst

  let get_blocks_exn (t : t) (cids : Cid.t list) : Block_map.t Lwt.t =
    if List.is_empty cids then Lwt.return Block_map.empty
    else
      let%lwt bm = Store.get_blocks t.blockstore cids in
      match bm.missing with
      | [] ->
          Lwt.return bm.blocks
      | missing :: _ ->
          failwith ("missing mst node block: " ^ Cid.to_string missing)

  (* retrieves a raw node by cid *)
  let retrieve_node_raw t cid : node_raw option Lwt.t =
    match%lwt Store.get_bytes t.blockstore cid with
    | Some bytes ->
        bytes |> decode_block_raw |> Lwt.return_some
    | None ->
        Lwt.return_none

  (* returns the layer of a node, using hint if provided *)
  let rec get_node_height ?layer_hint t node : int Lwt.t =
    match layer_hint with
    | Some layer ->
        Lwt.return layer
    | None -> (
      match (node.l, node.e) with
      | None, [] ->
          Lwt.return 0
      | Some left, [] -> (
        match%lwt retrieve_node_raw t left with
        | Some node ->
            let%lwt height = get_node_height t node in
            Lwt.return (height + 1)
        | None ->
            failwith ("couldn't find node " ^ Cid.to_string left) )
      | _, leaf :: _ -> (
        match leaf.p with
        | 0 ->
            Lwt.return (Util.leading_zeros_on_hash (Bytes.to_string leaf.k))
        | _ ->
            failwith "first node entry has nonzero p value" ) )

  (* hydrates a raw node *)
  let rec hydrate_node ?layer_hint t node_raw : node Lwt.t =
    let%lwt layer = get_node_height ?layer_hint t node_raw in
    let child_layer = layer - 1 in
    let left =
      match node_raw.l with
      | Some l ->
          retrieve_node_lazy ~layer_hint:child_layer t l
      | None ->
          lazy Lwt.return_none
    in
    let last_key = ref "" in
    let entries =
      List.map
        (fun entry ->
          let prefix =
            if entry.p = 0 then ""
            else if !last_key = "" then ""
            else String.sub !last_key 0 entry.p
          in
          let path = String.concat "" [prefix; Bytes.to_string entry.k] in
          Util.ensure_valid_key path ;
          last_key := path ;
          let right =
            match entry.t with
            | Some r ->
                retrieve_node_lazy ~layer_hint:child_layer t r
            | None ->
                lazy Lwt.return_none
          in
          ({layer; key= path; value= entry.v; right} : entry) )
        node_raw.e
    in
    Lwt.return {layer; left; entries}

  (* retrieves & hydrates a node by cid *)
  and retrieve_node ?layer_hint t cid : node option Lwt.t =
    match%lwt retrieve_node_raw t cid with
    | Some raw ->
        hydrate_node ?layer_hint t raw |> Lwt.map Option.some
    | None ->
        Lwt.return_none

  and retrieve_node_lazy ~layer_hint t cid =
    lazy (retrieve_node ~layer_hint t cid)

  (* calls fn with each entry's key and cid *)
  let traverse t fn : unit Lwt.t =
    let rec traverse node =
      let%lwt () =
        let%lwt left = Lazy.force node.left in
        match left with Some l -> traverse l | None -> Lwt.return_unit
      in
      let%lwt () =
        Lwt_list.iter_s
          (fun (entry : entry) ->
            fn entry.key entry.value ;
            let%lwt right = Lazy.force entry.right in
            match right with Some r -> traverse r | None -> Lwt.return_unit )
          node.entries
      in
      Lwt.return_unit
    in
    match%lwt retrieve_node t t.root with
    | Some root ->
        traverse root
    | None ->
        failwith "root cid not found in repo store"

  (* returns a map of key -> cid *)
  let build_map t : Cid.t String_map.t Lwt.t =
    let map = ref String_map.empty in
    let visited = Hashtbl.create 128 in
    let rec loop queue =
      match queue with
      | [] ->
          Lwt.return !map
      | _ ->
          let batch, rest = take_n batch_size queue in
          let to_fetch =
            List.filter (fun (cid, _) -> not (Hashtbl.mem visited cid)) batch
          in
          let%lwt blocks = get_blocks_exn t (List.map fst to_fetch) in
          let next_queue =
            List.fold_left
              (fun queue (cid, prefix) ->
                if Hashtbl.mem visited cid then queue
                else
                  let bytes = Block_map.get cid blocks |> Option.get in
                  let raw = decode_block_raw bytes in
                  let last_key = ref prefix in
                  let next_pairs =
                    List.fold_left
                      (fun acc (e : entry_raw) ->
                        let key_prefix =
                          if e.p = 0 then ""
                          else if e.p <= String.length !last_key then
                            String.sub !last_key 0 e.p
                          else !last_key
                        in
                        let full_key = key_prefix ^ Bytes.to_string e.k in
                        Util.ensure_valid_key full_key ;
                        last_key := full_key ;
                        map := String_map.add full_key e.v !map ;
                        match e.t with
                        | Some r ->
                            (r, full_key) :: acc
                        | None ->
                            acc )
                      (match raw.l with Some l -> [(l, prefix)] | None -> [])
                      raw.e
                  in
                  Hashtbl.add visited cid () ;
                  List.rev_append next_pairs queue )
              rest batch
          in
          loop next_queue
    in
    loop [(t.root, "")]

  (* returns all non-leaf mst node blocks in order for a car stream
     leaf cids can be obtained via collect_nodes_and_leaves or leaves_of_root *)
  let to_blocks_stream t : (Cid.t * bytes) Lwt_seq.t =
    (* (next cids to fetch list, fetched (cid * bytes) list) *)
    let init_state = ([t.root], []) in
    let rec step (next, fetched) =
      match fetched with
      (* node has been fetched, can now be yielded *)
      | (cid, bytes) :: rest ->
          Lwt.return_some ((cid, bytes), (next, rest))
      (* need to fetch next nodes *)
      | [] ->
          if List.is_empty next then Lwt.return_none
          else
            (* go ahead and fetch the next nodes *)
            let%lwt bm = Store.get_blocks t.blockstore next in
            if bm.missing <> [] then failwith "missing mst nodes" ;
            let fetched', next' =
              List.fold_left
                (fun (acc, nxt) cid ->
                  let bytes =
                    (* we should be safe to do this since we just got the cids from the blockmap *)
                    Block_map.get cid bm.blocks |> Option.get
                  in
                  let node = decode_block_raw bytes in
                  let nxt' =
                    List.fold_left
                      (* node.entries.map(e => e.right) *)
                      (fun n e -> match e.t with Some c -> c :: n | None -> n )
                      (* start with [node.left, ...nxt] if node has a left subtree *)
                      (* next' looks like [..., n_2.r_2, n_2.l, n_1.r_n, ..., n_1.r_1, n_1.l]) *)
                      ( match node.l with
                      | Some l ->
                          l :: nxt
                      | None ->
                          nxt )
                      node.e
                  in
                  (* prepending then reversing is O(2n), appending each time is O(n^2) *)
                  ((cid, bytes) :: acc, nxt') )
                ([], []) next
            in
            step (List.rev next', List.rev fetched')
    in
    Lwt_seq.unfold_lwt step init_state

  (* depth-first pre-order as per sync 1.1, yields cid references in place of leaf nodes
     for each node: node block, left subtree, then for each entry: record, right subtree.
     leaves out nodes that aren't in the blockstore, once [on_missing] has returned.

     each item comes with the position after it, and a stream that starts [after] that
     has the rest. so nothing else has to be kept to go on later, but then the nodes that
     it's in are read again, and a single one can have all records of a repo.

     [get_blocks] can leave out some of the blocks without saying that they're missing,
     but not the first one that it finds *)
  let to_ordered_stream ?(on_missing = fun _ -> Lwt.return_unit) ?get_blocks
      ?after t : stream_item Lwt_seq.t =
    let get_blocks =
      Option.value get_blocks ~default:(Store.get_blocks t.blockstore)
    in
    let items_of bytes =
      let node = decode_block_raw bytes in
      let subtree cid rest =
        match cid with Some cid -> `Node cid :: rest | None -> rest
      in
      subtree node.l
        (List.fold_right
           (fun (e : entry_raw) rest -> `Leaf e.v :: subtree e.t rest)
           node.e [] )
    in
    (* the stack has the nodes that it's in, with their sizes, how many of their items
       are done, and the rest of them, or none if they have to be read again *)
    let push (cid, size) ~finished items stack =
      if List.is_empty items then stack
      else ((cid, size), finished, Some items) :: stack
    in
    let stream_item item stack cache : stream_item =
      let after =
        List.map (fun ((cid, _), finished, _) -> (cid, finished)) stack
      in
      let held () =
        (* an entry takes up to 5 times as much as before it was decoded *)
        List.fold_left
          (fun sum ((_, size), _, _) -> sum + (5 * size))
          (Block_map.byte_size cache)
          stack
      in
      {item; after; held}
    in
    (* returns none if it's missing. also reads the ones that are needed next, but
       doesn't look for them past too many records *)
    let rec read cid stack cache missing =
      match Block_map.get cid cache with
      | Some bytes ->
          Lwt.return (Some bytes, Block_map.remove cid cache, missing)
      | None when Cid.Set.mem cid missing ->
          Lwt.return (None, cache, missing)
      | None ->
          let next =
            List.to_seq stack
            |> Seq.concat_map (fun (_, _, items) ->
                List.to_seq (Option.value items ~default:[]) )
            |> Seq.take (10 * batch_size)
            |> Seq.filter_map (function
              | `Node next
                when not
                       ( Cid.equal next cid || Cid.Set.mem next missing
                       || Block_map.has next cache ) ->
                  Some next
              | _ ->
                  None )
            |> Seq.take (batch_size - 1)
            |> List.of_seq
          in
          let%lwt bm = get_blocks (cid :: next) in
          let%lwt () = Lwt_list.iter_s on_missing bm.missing in
          let cache =
            List.fold_left
              (fun cache (cid, bytes) -> Block_map.set cid bytes cache)
              cache
              (Block_map.entries bm.blocks)
          in
          let missing =
            List.fold_left
              (fun missing cid -> Cid.Set.add cid missing)
              missing bm.missing
          in
          read cid stack cache missing
    in
    let rec step (stack, cache, missing) =
      match stack with
      | [] ->
          Lwt.return_none
      | (_, _, Some []) :: rest ->
          step (rest, cache, missing)
      | ((cid, _), finished, None) :: rest -> (
        match%lwt read cid rest cache missing with
        | None, cache, missing ->
            step (rest, cache, missing)
        | Some bytes, cache, missing ->
            let items = List.drop finished (items_of bytes) in
            let stack = push (cid, Bytes.length bytes) ~finished items rest in
            step (stack, cache, missing) )
      | (parent, finished, Some (`Leaf cid :: items)) :: rest ->
          let stack = push parent ~finished:(finished + 1) items rest in
          Lwt.return_some
            (stream_item (Leaf cid) stack cache, (stack, cache, missing))
      | (parent, finished, Some (`Node cid :: items)) :: rest -> (
          let stack = push parent ~finished:(finished + 1) items rest in
          match%lwt read cid stack cache missing with
          | None, cache, missing ->
              step (stack, cache, missing)
          | Some bytes, cache, missing ->
              let stack =
                push
                  (cid, Bytes.length bytes)
                  ~finished:0 (items_of bytes) stack
              in
              Lwt.return_some
                ( stream_item (Node (cid, bytes)) stack cache
                , (stack, cache, missing) ) )
    in
    let stack =
      match after with
      | Some position ->
          List.map (fun (cid, finished) -> ((cid, 0), finished, None)) position
      | None ->
          (* as if there were a node around the whole tree *)
          push (t.root, 0) ~finished:0 [`Node t.root] []
    in
    Lwt_seq.unfold_lwt step (stack, Block_map.empty, Cid.Set.empty)

  (* produces a cid and cbor-encoded bytes for a given tree *)
  let serialize t node : (Cid.t * bytes, exn) Lwt_result.t =
    let rec aux node : (Cid.t * bytes) Lwt.t =
      let entries =
        if entries_are_sorted node.entries then node.entries
        else
          List.sort
            (fun (a : entry) b -> String.compare a.key b.key)
            node.entries
      in
      let%lwt left =
        node.left
        >>? function
        | Some l ->
            let%lwt cid, _ = aux l in
            Lwt.return_some cid
        | None ->
            Lwt.return_none
      in
      let last_key = ref "" in
      let%lwt mst_entries =
        Lwt_list.map_s
          (fun entry ->
            let%lwt right =
              entry.right
              >>? function
              | Some r ->
                  let%lwt cid, _ = aux r in
                  Lwt.return_some cid
              | None ->
                  Lwt.return_none
            in
            let prefix_len = Util.shared_prefix_length !last_key entry.key in
            last_key := entry.key ;
            Lwt.return
              { k=
                  Bytes.of_string
                    (String.sub entry.key prefix_len
                       (String.length entry.key - prefix_len) )
              ; p= prefix_len
              ; v= entry.value
              ; t= right } )
          entries
      in
      let encoded =
        Dag_cbor.encode (encode_node_raw {l= left; e= mst_entries})
      in
      let cid = Cid.create Dcbor encoded in
      match%lwt Store.put_block t.blockstore cid encoded with
      | Ok _ ->
          Lwt.return (cid, encoded)
      | Error e ->
          raise e
    in
    try%lwt Lwt.map Result.ok (aux node) with e -> Lwt.return_error e

  (* raw-node helpers for covering proofs: operate on stored bytes, not re-serialization *)
  type interleaved_entry =
    | Tree of Cid.t
    | Leaf of string * Cid.t * Cid.t option

  (* returns a list of a node's entries' keys *)
  let node_entry_keys raw : string list =
    let last_key = ref "" in
    List.map
      (fun (e : entry_raw) ->
        let prefix = if e.p = 0 then "" else String.sub !last_key 0 e.p in
        let k = prefix ^ Bytes.to_string e.k in
        last_key := k ;
        k )
      raw.e

  (* returns a list of interleaved nodes & entries; needed for covering proofs *)
  let interleave_raw raw keys : interleaved_entry list =
    let start = match raw.l with Some l -> [Tree l] | None -> [] in
    let rec aux acc es ks =
      match (es, ks) with
      | [], [] ->
          acc
      | e :: etl, k :: ktl ->
          let acc' = Leaf (k, e.v, e.t) :: acc in
          let acc'' =
            match e.t with Some t -> Tree t :: acc' | None -> acc'
          in
          aux acc'' etl ktl
      | _ ->
          acc
    in
    aux start raw.e keys |> List.rev

  (* returns the index of the first leaf entry with a key greater than or equal to the given key *)
  let find_gte_leaf_index key entries : int =
    let rec aux i = function
      | [] ->
          i
      | Leaf (k, _, _) :: tl ->
          if k >= key then i else aux (i + 1) tl
      | Tree _ :: tl ->
          aux (i + 1) tl
    in
    aux 0 entries

  (* the value of a key, and the nodes on the way to it from the root down. they
     prove that the tree has this value, or that it doesn't have the key *)
  let find_with_path t key : (Cid.t option * (Cid.t * bytes) list) Lwt.t =
    let rec go cid path =
      match%lwt Store.get_bytes t.blockstore cid with
      | None ->
          Lwt.fail (Missing_node cid)
      | Some bytes -> (
          let node = decode_block_raw bytes in
          let path = (cid, bytes) :: path in
          (* [subtree] is the one before the next entry *)
          let rec find subtree entries keys =
            match (entries, keys) with
            | entry :: _, entry_key :: _ when entry_key = key ->
                `Value entry.v
            | entry :: entries, entry_key :: keys when entry_key < key ->
                find entry.t entries keys
            | _ ->
                `In subtree
          in
          match find node.l node.e (node_entry_keys node) with
          | `Value value ->
              Lwt.return (Some value, List.rev path)
          | `In (Some subtree) ->
              go subtree path
          | `In None ->
              Lwt.return (None, List.rev path) )
    in
    go t.root []

  (* returns all mst nodes needed to invert operations on the given keys, given the resulting mst
     besides the path to each key, this includes the nodes bordering it on either side; inverting
     a create merges the subtrees to the left & right of the key, so their edges have to be known *)
  let proof_for_keys t cid keys : Block_map.t Lwt.t =
    if List.is_empty keys then Lwt.return Block_map.empty
    else
      let keys = List.sort_uniq String.compare keys in
      let cache = ref Block_map.empty in
      let missing = ref Cid.Set.empty in
      let node_cache = Hashtbl.create 32 in
      let acc = ref Block_map.empty in
      let add_block cid bytes =
        if not (Block_map.has cid !acc) then acc := Block_map.set cid bytes !acc
      in
      let get_bytes_cached cid =
        match Block_map.get cid !cache with
        | Some bytes ->
            Lwt.return_some bytes
        | None ->
            if Cid.Set.mem cid !missing then Lwt.return_none
            else
              let%lwt bytes_opt = Store.get_bytes t.blockstore cid in
              ( match bytes_opt with
              | Some bytes ->
                  cache := Block_map.set cid bytes !cache
              | None ->
                  missing := Cid.Set.add cid !missing ) ;
              Lwt.return bytes_opt
      in
      let get_node_cached cid =
        match Hashtbl.find_opt node_cache cid with
        | Some node ->
            Lwt.return_some node
        | None -> (
          match%lwt get_bytes_cached cid with
          | None ->
              Lwt.return_none
          | Some bytes ->
              let raw = decode_block_raw bytes in
              let seq = interleave_raw raw (node_entry_keys raw) in
              let node = (bytes, seq) in
              Hashtbl.add node_cache cid node ;
              Lwt.return_some node )
      in
      let add_leaf cid_opt =
        match cid_opt with
        | None ->
            Lwt.return_unit
        | Some leaf_cid -> (
          match%lwt get_bytes_cached leaf_cid with
          | Some bytes ->
              add_block leaf_cid bytes ; Lwt.return_unit
          | None ->
              Lwt.return_unit )
      in
      let rec add_edge side = function
        | Some (Tree cid) -> (
          match%lwt get_node_cached cid with
          (* consumers reject proofs with empty nodes in them, which can be left over from older
             versions *)
          | None | Some (_, []) ->
              Lwt.return_unit
          | Some (bytes, seq) ->
              add_block cid bytes ;
              let next =
                match side with
                | `Leftmost ->
                    List.nth_opt seq 0
                | `Rightmost ->
                    List.nth_opt (List.rev seq) 0
              in
              add_edge side next )
        | _ ->
            Lwt.return_unit
      in
      let rec proof_for_key_cached cid key =
        match%lwt get_node_cached cid with
        | None ->
            Lwt.return_unit
        | Some (bytes, seq) -> (
            add_block cid bytes ;
            let index = find_gte_leaf_index key seq in
            match List.nth_opt seq index with
            | Some (Leaf (k, _, _)) when k = key ->
                let left =
                  if index > 0 then List.nth_opt seq (index - 1) else None
                in
                let right = List.nth_opt seq (index + 1) in
                let%lwt () = add_edge `Rightmost left in
                add_edge `Leftmost right
            | Some (Leaf (_k, v_right, _)) -> (
                let prev =
                  if index - 1 >= 0 then List.nth_opt seq (index - 1) else None
                in
                match prev with
                | Some (Tree c) ->
                    proof_for_key_cached c key
                | _ ->
                    let left_leaf =
                      match prev with
                      | Some (Leaf (_, v_left, _)) ->
                          Some v_left
                      | _ ->
                          None
                    in
                    let%lwt () = add_leaf left_leaf in
                    add_leaf (Some v_right) )
            | Some (Tree c) ->
                proof_for_key_cached c key
            | None -> (
                let prev =
                  if index - 1 >= 0 then List.nth_opt seq (index - 1) else None
                in
                match prev with
                | Some (Tree c) ->
                    proof_for_key_cached c key
                | _ ->
                    let left_leaf =
                      match prev with
                      | Some (Leaf (_, v_left, _)) ->
                          Some v_left
                      | _ ->
                          None
                    in
                    let right_leaf =
                      match List.nth_opt seq index with
                      | Some (Leaf (_, v_right, _)) ->
                          Some v_right
                      | _ ->
                          None
                    in
                    let%lwt () = add_leaf left_leaf in
                    add_leaf right_leaf ) )
      in
      let%lwt () = Lwt_list.iter_s (proof_for_key_cached cid) keys in
      Lwt.return !acc

  (* collects all node blocks (cid, bytes) and all leaf cids reachable from root
     only traverses nodes; doesn't fetch leaf blocks
     returns (nodes, visited, leaves) *)
  let collect_nodes_and_leaves t :
      ((Cid.t * bytes) list * Cid.Set.t * Cid.Set.t) Lwt.t =
    let rec loop queue visited nodes leaves =
      match queue with
      | [] ->
          Lwt.return (nodes, visited, leaves)
      | _ ->
          let batch, rest = take_n batch_size queue in
          let to_fetch =
            List.filter (fun cid -> not (Cid.Set.mem cid visited)) batch
          in
          let%lwt blocks = get_blocks_exn t to_fetch in
          let visited', nodes', leaves', next_queue =
            List.fold_left
              (fun (visited, nodes, leaves, queue) cid ->
                if Cid.Set.mem cid visited then (visited, nodes, leaves, queue)
                else
                  let bytes = Block_map.get cid blocks |> Option.get in
                  let raw = decode_block_raw bytes in
                  let next_cids =
                    let acc = match raw.l with Some l -> [l] | None -> [] in
                    List.fold_left
                      (fun acc e ->
                        match e.t with Some r -> r :: acc | None -> acc )
                      acc raw.e
                  in
                  let leaves' =
                    List.fold_left (fun s e -> Cid.Set.add e.v s) leaves raw.e
                  in
                  let visited' = Cid.Set.add cid visited in
                  ( visited'
                  , (cid, bytes) :: nodes
                  , leaves'
                  , List.rev_append next_cids queue ) )
              (visited, nodes, leaves, rest)
              batch
          in
          loop next_queue visited' nodes' leaves'
    in
    loop [t.root] Cid.Set.empty [] Cid.Set.empty

  (* list of all leaves belonging to a node and its children, ordered by key *)
  let rec leaves_of_node n : (string * Cid.t) list Lwt.t =
    let%lwt left_leaves =
      n.left >>? function Some l -> leaves_of_node l | None -> Lwt.return []
    in
    let entries =
      if entries_are_sorted n.entries then n.entries
      else
        List.sort
          (fun (a : entry) (b : entry) -> String.compare a.key b.key)
          n.entries
    in
    let%lwt entry_sublists =
      Lwt_list.map_s
        (fun e ->
          let%lwt right_leaves =
            e.right
            >>? function Some r -> leaves_of_node r | None -> Lwt.return []
          in
          Lwt.return ((e.key, e.value) :: right_leaves) )
        entries
    in
    Lwt.return (left_leaves @ List.concat entry_sublists)

  (* list of all leaves in the mst *)
  let leaves_of_root t : (string * Cid.t) list Lwt.t =
    match%lwt retrieve_node t t.root with
    | None ->
        failwith "root cid not found in repo store"
    | Some root ->
        leaves_of_node root

  (* returns a count of all leaves in the mst *)
  let leaf_count t : int Lwt.t =
    let rec loop queue visited acc =
      match queue with
      | [] ->
          Lwt.return acc
      | _ ->
          let batch, rest = take_n batch_size queue in
          let to_fetch =
            List.filter (fun cid -> not (Cid.Set.mem cid visited)) batch
          in
          let%lwt blocks = get_blocks_exn t to_fetch in
          let visited', acc', next_queue =
            List.fold_left
              (fun (visited, acc, queue) cid ->
                if Cid.Set.mem cid visited then (visited, acc, queue)
                else
                  let bytes = Block_map.get cid blocks |> Option.get in
                  let raw = decode_block_raw bytes in
                  let next_cids =
                    let acc = match raw.l with Some l -> [l] | None -> [] in
                    List.fold_left
                      (fun acc e ->
                        match e.t with Some r -> r :: acc | None -> acc )
                      acc raw.e
                  in
                  let visited' = Cid.Set.add cid visited in
                  ( visited'
                  , acc + List.length raw.e
                  , List.rev_append next_cids queue ) )
              (visited, acc, rest) batch
          in
          loop next_queue visited' acc'
    in
    loop [t.root] Cid.Set.empty 0

  (* returns height of mst root *)
  let layer t : int Lwt.t =
    match%lwt retrieve_node t t.root with
    | None ->
        failwith "root cid not found in repo store"
    | Some root ->
        Lwt.return root.layer

  (* returns all nodes sorted by cid *)
  let all_nodes t : (Cid.t * bytes) list Lwt.t =
    let visited = Hashtbl.create 128 in
    let rec loop queue nodes =
      match queue with
      | [] ->
          Lwt.return nodes
      | _ ->
          let batch, rest = take_n batch_size queue in
          let to_fetch =
            List.filter (fun cid -> not (Hashtbl.mem visited cid)) batch
          in
          let%lwt blocks = get_blocks_exn t to_fetch in
          let nodes', next_queue =
            List.fold_left
              (fun (nodes, queue) cid ->
                if Hashtbl.mem visited cid then (nodes, queue)
                else
                  let bytes = Block_map.get cid blocks |> Option.get in
                  let raw = decode_block_raw bytes in
                  let next_cids =
                    let acc = match raw.l with Some l -> [l] | None -> [] in
                    List.fold_left
                      (fun acc e ->
                        match e.t with Some r -> r :: acc | None -> acc )
                      acc raw.e
                  in
                  Hashtbl.add visited cid () ;
                  ((cid, bytes) :: nodes, List.rev_append next_cids queue) )
              (nodes, rest) batch
          in
          loop next_queue nodes'
    in
    let%lwt nodes = loop [t.root] [] in
    let sorted =
      nodes
      |> List.map (fun (cid, bytes) -> (Cid.to_string cid, cid, bytes))
      |> List.sort (fun (a, _, _) (b, _, _) -> String.compare a b)
      |> List.map (fun (_, cid, bytes) -> (cid, bytes))
    in
    Lwt.return sorted

  (* creates and persists an empty mst *)
  let create_empty blockstore : (t, exn) Lwt_result.t =
    let encoded = Dag_cbor.encode (encode_node_raw {l= None; e= []}) in
    let cid = Cid.create Dcbor encoded in
    Lwt_result.bind (Store.put_block blockstore cid encoded) (fun _ ->
        Lwt.return_ok {blockstore; root= cid} )

  (* helper to propagate put_block errors *)
  let put_block_exn blockstore cid encoded =
    match%lwt Store.put_block blockstore cid encoded with
    | Ok _ ->
        Lwt.return_unit
    | Error e ->
        raise e

  (* builds and persists a canonical mst from sorted leaves *)
  let of_assoc blockstore assoc : t Lwt.t =
    let sorted =
      List.sort (fun (k1, _) (k2, _) -> String.compare k1 k2) assoc
    in
    List.iter (fun (k, _) -> Util.ensure_valid_key k) sorted ;
    (* hash every key once *)
    let with_layers =
      List.map (fun (k, v) -> (k, v, Util.leading_zeros_on_hash k)) sorted
    in
    (* stage the canonical tree and persist it in one blockstore batch
       for an SQLite store this avoids a pool checkout and autocommit per MST node *)
    let pending = ref Block_map.empty in
    let stage raw =
      let encoded = Dag_cbor.encode (encode_node_raw raw) in
      let cid = Cid.create Dcbor encoded in
      pending := Block_map.set cid encoded !pending ;
      cid
    in
    (* build_from_sorted returns (cid, layer) for the subtree it creates *)
    let rec build_from_sorted (pairs : (string * Cid.t * int) list) :
        Cid.t * int =
      match pairs with
      | [] ->
          (stage {l= None; e= []}, 0)
      | _ ->
          let root_layer =
            List.fold_left (fun acc (_, _, layer) -> max acc layer) 0 pairs
          in
          let left_group, on_layer, right_groups =
            let left_group = ref [] in
            let current_group = ref [] in
            let on_layer_rev = ref [] in
            let groups_rev = ref [] in
            let seen_on = ref false in
            List.iter
              (fun (k, v, lz) ->
                if lz = root_layer then (
                  if not !seen_on then left_group := List.rev !current_group
                  else groups_rev := List.rev !current_group :: !groups_rev ;
                  current_group := [] ;
                  on_layer_rev := (k, v, lz) :: !on_layer_rev ;
                  seen_on := true )
                else current_group := (k, v, lz) :: !current_group )
              pairs ;
            let on_layer = List.rev !on_layer_rev in
            let right_groups =
              if not !seen_on then []
              else List.rev (List.rev !current_group :: !groups_rev)
            in
            (!left_group, on_layer, right_groups)
          in
          let l_cid =
            match left_group with
            | [] ->
                None
            | lst ->
                (* persist left subtree and wrap up to root_layer - 1 *)
                let cid, child_layer = build_from_sorted lst in
                let rec wrap cid layer =
                  if layer >= root_layer - 1 then cid
                  else
                    let cid' = stage {l= Some cid; e= []} in
                    wrap cid' (layer + 1)
                in
                Some (wrap cid child_layer)
          in
          let t_links =
            List.map
              (fun grp ->
                match grp with
                | [] ->
                    None
                | lst ->
                    (* persist child subtree and wrap up to root_layer - 1 *)
                    let cid, child_layer = build_from_sorted lst in
                    let rec wrap cid layer =
                      if layer >= root_layer - 1 then cid
                      else
                        let cid' = stage {l= Some cid; e= []} in
                        wrap cid' (layer + 1)
                    in
                    Some (wrap cid child_layer) )
              right_groups
          in
          let entries_raw =
            let last_key = ref "" in
            List.map2
              (fun (k, v, _) t ->
                let p = Util.shared_prefix_length !last_key k in
                let k_suffix =
                  String.sub k p (String.length k - p) |> Bytes.of_string
                in
                last_key := k ;
                ({p; k= k_suffix; v; t} : entry_raw) )
              on_layer t_links
          in
          let node_raw = {l= l_cid; e= entries_raw} in
          (stage node_raw, root_layer)
    in
    let root, _ = build_from_sorted with_layers in
    match%lwt Store.put_many blockstore !pending with
    | Ok _ ->
        Lwt.return {blockstore; root}
    | Error e ->
        raise e

  (* insert or replace an entry, constructing a new canonical mst from scratch *)
  let add_rebuild t key cid : t Lwt.t =
    Util.ensure_valid_key key ;
    let%lwt leaves = leaves_of_root t in
    let without = List.filter (fun (k, _) -> k <> key) leaves in
    of_assoc t.blockstore ((key, cid) :: without)

  (* delete an entry, constructing a new canonical mst from scratch *)
  let delete_rebuild t key : t Lwt.t =
    Util.ensure_valid_key key ;
    let%lwt leaves = leaves_of_root t in
    let remaining = List.filter (fun (k, _) -> k <> key) leaves in
    of_assoc t.blockstore remaining

  (* persist a raw node and return its cid *)
  let persist_node_raw (blockstore : bs) (raw : node_raw) : Cid.t Lwt.t =
    let encoded = Dag_cbor.encode (encode_node_raw raw) in
    let cid = Cid.create Dcbor encoded in
    let%lwt () = put_block_exn blockstore cid encoded in
    Lwt.return cid

  (* decompress entry keys from a raw node *)
  let decompress_keys (raw : node_raw) : string list =
    let last_key = ref "" in
    List.map
      (fun (e : entry_raw) ->
        let prefix = if e.p = 0 then "" else String.sub !last_key 0 e.p in
        let k = prefix ^ Bytes.to_string e.k in
        last_key := k ;
        k )
      raw.e

  (* compress a list of (key, value, right) tuples into an entry_raw list *)
  let compress_entries (entries : (string * Cid.t * Cid.t option) list) :
      entry_raw list =
    let last_key = ref "" in
    List.map
      (fun (k, v, t) ->
        let p = Util.shared_prefix_length !last_key k in
        let k_suffix =
          String.sub k p (String.length k - p) |> Bytes.of_string
        in
        last_key := k ;
        {p; k= k_suffix; v; t} )
      entries

  (* wrap a subtree cid up to target layer with empty intermediate nodes *)
  let rec wrap_to_layer (blockstore : bs) (cid : Cid.t) (from_layer : int)
      (to_layer : int) : Cid.t Lwt.t =
    if from_layer >= to_layer then Lwt.return cid
    else
      let raw = {l= Some cid; e= []} in
      let%lwt wrapped_cid = persist_node_raw blockstore raw in
      wrap_to_layer blockstore wrapped_cid (from_layer + 1) to_layer

  (* collect all leaves from a subtree; the result is used to rebuild that subtree, so a missing
     node has to be an error, or everything below it would be dropped *)
  let rec collect_subtree_leaves (t : t) (cid : Cid.t) :
      (string * Cid.t) list Lwt.t =
    let collect = function
      | Some cid ->
          collect_subtree_leaves t cid
      | None ->
          Lwt.return []
    in
    match%lwt retrieve_node_raw t cid with
    | None ->
        failwith ("couldn't find node " ^ Cid.to_string cid)
    | Some raw ->
        let%lwt left_leaves = collect raw.l in
        let%lwt entry_leaves =
          Lwt_list.map_s
            (fun (k, (e : entry_raw)) ->
              let%lwt right_leaves = collect e.t in
              Lwt.return ((k, e.v) :: right_leaves) )
            (List.combine (decompress_keys raw) raw.e)
        in
        Lwt.return (left_leaves @ List.concat entry_leaves)

  (* returns the minimum key in a subtree by following the leftmost path *)
  let rec get_min_key (t : t) (cid : Cid.t) : string option Lwt.t =
    match%lwt retrieve_node_raw t cid with
    | None ->
        Lwt.return_none
    | Some raw -> (
      match raw.l with
      | Some left_cid ->
          get_min_key t left_cid
      | None -> (
        match raw.e with
        | [] ->
            Lwt.return_none
        | first :: _ ->
            Lwt.return_some (Bytes.to_string first.k) ) )

  (* returns the maximum key in a subtree by following the rightmost path *)
  let rec get_max_key (t : t) (cid : Cid.t) : string option Lwt.t =
    match%lwt retrieve_node_raw t cid with
    | None ->
        Lwt.return_none
    | Some raw -> (
        let keys = decompress_keys raw in
        match List.rev (List.combine keys raw.e) with
        | [] -> (
          match raw.l with
          | Some left_cid ->
              get_max_key t left_cid
          | None ->
              Lwt.return_none )
        | (last_key, last_entry) :: _ -> (
          match last_entry.t with
          | Some right_cid ->
              get_max_key t right_cid
          | None ->
              Lwt.return_some last_key ) )

  (* rebuild a subtree from leaves
     returns (root_cid option, actual_layer) *)
  let rebuild_subtree (blockstore : bs) (leaves : (string * Cid.t) list) :
      (Cid.t option * int) Lwt.t =
    match leaves with
    | [] ->
        Lwt.return (None, 0)
    | _ -> (
        let%lwt result = of_assoc blockstore leaves in
        let t' = {blockstore; root= result.root} in
        match%lwt retrieve_node_raw t' result.root with
        | Some raw ->
            let%lwt layer = get_node_height t' raw in
            Lwt.return (Some result.root, layer)
        | None ->
            Lwt.return (Some result.root, 0) )

  (* find the position where a key would be located in a node's entries *)
  type position =
    | PLeft
    | PEntry of int (* key matches entry at index *)
    | PRight of int (* key belongs in right subtree of entry at index *)

  let find_position (keys : string list) (key : string) : position =
    let rec aux i = function
      | [] -> (
        match i with 0 -> PLeft | _ -> PRight (i - 1) )
      | k :: rest ->
          if key = k then PEntry i
          else if key < k then if i = 0 then PLeft else PRight (i - 1)
          else aux (i + 1) rest
    in
    aux 0 keys

  let rec add_incremental_raw (t : t) (root_cid : Cid.t) (key : string)
      (value : Cid.t) (key_layer : int) : Cid.t Lwt.t =
    match%lwt retrieve_node_raw t root_cid with
    | None ->
        failwith ("couldn't find node " ^ Cid.to_string root_cid)
    | Some raw ->
        let%lwt root_layer = get_node_height t raw in
        if key_layer > root_layer then
          add_above_root t root_cid root_layer key value key_layer
        else if key_layer = root_layer then
          add_at_level t raw root_layer key value
        else add_below_level t raw root_layer key value key_layer

  and add_above_root (t : t) (old_root_cid : Cid.t) (old_root_layer : int)
      (key : string) (value : Cid.t) (key_layer : int) : Cid.t Lwt.t =
    (* wrap old root up to key_layer - 1 *)
    let%lwt wrapped_old =
      wrap_to_layer t.blockstore old_root_cid old_root_layer (key_layer - 1)
    in
    (* check boundary keys to determine position *)
    let%lwt min_key = get_min_key t old_root_cid in
    let%lwt max_key = get_max_key t old_root_cid in
    (* a bound is missing if that edge of the tree ends in an empty node, which older versions
       could leave behind; rebuild from the leaves then, since nothing is known about that side *)
    let all_less, all_greater =
      match (min_key, max_key) with
      | Some mn, Some mx ->
          (mx < key, mn > key)
      | _ ->
          (false, false)
    in
    if all_less then
      (* all old keys < new key: old tree is left, new entry has no right *)
      let entries = compress_entries [(key, value, None)] in
      persist_node_raw t.blockstore {l= Some wrapped_old; e= entries}
    else if all_greater then
      (* all old keys > new key: new entry first with old tree as right *)
      let entries = compress_entries [(key, value, Some wrapped_old)] in
      persist_node_raw t.blockstore {l= None; e= entries}
    else
      (* key is in the middle: need to split; collect all leaves *)
      let%lwt old_leaves = collect_subtree_leaves t old_root_cid in
      let left_leaves = List.filter (fun (k, _) -> k < key) old_leaves in
      let right_leaves = List.filter (fun (k, _) -> k > key) old_leaves in
      let%lwt left_cid, left_layer = rebuild_subtree t.blockstore left_leaves in
      let%lwt left_wrapped =
        match left_cid with
        | Some cid ->
            let%lwt wrapped =
              wrap_to_layer t.blockstore cid left_layer (key_layer - 1)
            in
            Lwt.return_some wrapped
        | None ->
            Lwt.return_none
      in
      let%lwt right_cid, right_layer =
        rebuild_subtree t.blockstore right_leaves
      in
      let%lwt right_wrapped =
        match right_cid with
        | Some cid ->
            let%lwt wrapped =
              wrap_to_layer t.blockstore cid right_layer (key_layer - 1)
            in
            Lwt.return_some wrapped
        | None ->
            Lwt.return_none
      in
      let entries = compress_entries [(key, value, right_wrapped)] in
      persist_node_raw t.blockstore {l= left_wrapped; e= entries}

  and add_at_level (t : t) (raw : node_raw) (layer : int) (key : string)
      (value : Cid.t) : Cid.t Lwt.t =
    let keys = decompress_keys raw in
    let pos = find_position keys key in
    match pos with
    | PEntry i ->
        (* key already exists, just update value *)
        let entries =
          List.mapi (fun j e -> if j = i then {e with v= value} else e) raw.e
        in
        persist_node_raw t.blockstore {raw with e= entries}
    | PLeft ->
        (* key goes before all entries, but at same layer it becomes an entry *)
        (* need to check if there's a left subtree to handle *)
        let%lwt new_left, new_right =
          match raw.l with
          | None ->
              Lwt.return (None, None)
          | Some left_cid ->
              (* collect leaves from left subtree and split around the new key *)
              let%lwt left_leaves = collect_subtree_leaves t left_cid in
              let new_left_leaves =
                List.filter (fun (k, _) -> k < key) left_leaves
              in
              let new_right_leaves =
                List.filter (fun (k, _) -> k > key) left_leaves
              in
              let%lwt new_left_cid, new_left_layer =
                rebuild_subtree t.blockstore new_left_leaves
              in
              let%lwt new_left_wrapped =
                match new_left_cid with
                | Some cid ->
                    let%lwt w =
                      wrap_to_layer t.blockstore cid new_left_layer (layer - 1)
                    in
                    Lwt.return_some w
                | None ->
                    Lwt.return_none
              in
              let%lwt new_right_cid, new_right_layer =
                rebuild_subtree t.blockstore new_right_leaves
              in
              let%lwt new_right_wrapped =
                match new_right_cid with
                | Some cid ->
                    let%lwt w =
                      wrap_to_layer t.blockstore cid new_right_layer (layer - 1)
                    in
                    Lwt.return_some w
                | None ->
                    Lwt.return_none
              in
              Lwt.return (new_left_wrapped, new_right_wrapped)
        in
        let old_entries = List.map2 (fun k e -> (k, e.v, e.t)) keys raw.e in
        let first_entry = (key, value, new_right) in
        let new_entries = compress_entries (first_entry :: old_entries) in
        persist_node_raw t.blockstore {l= new_left; e= new_entries}
    | PRight i ->
        (* key goes after entry i, before entry i+1 *)
        let entry_i = List.nth raw.e i in
        let%lwt new_right_for_i, new_right_for_key =
          match entry_i.t with
          | None ->
              Lwt.return (None, None)
          | Some right_cid ->
              let%lwt right_leaves = collect_subtree_leaves t right_cid in
              let stays_right =
                List.filter (fun (k, _) -> k < key) right_leaves
              in
              let goes_to_new =
                List.filter (fun (k, _) -> k > key) right_leaves
              in
              let%lwt stays_cid, stays_layer =
                rebuild_subtree t.blockstore stays_right
              in
              let%lwt stays_wrapped =
                match stays_cid with
                | Some cid ->
                    let%lwt w =
                      wrap_to_layer t.blockstore cid stays_layer (layer - 1)
                    in
                    Lwt.return_some w
                | None ->
                    Lwt.return_none
              in
              let%lwt goes_cid, goes_layer =
                rebuild_subtree t.blockstore goes_to_new
              in
              let%lwt goes_wrapped =
                match goes_cid with
                | Some cid ->
                    let%lwt w =
                      wrap_to_layer t.blockstore cid goes_layer (layer - 1)
                    in
                    Lwt.return_some w
                | None ->
                    Lwt.return_none
              in
              Lwt.return (stays_wrapped, goes_wrapped)
        in
        let old_entries = List.map2 (fun k e -> (k, e.v, e.t)) keys raw.e in
        let new_entries =
          List.mapi
            (fun j (k, v, r) ->
              if j = i then (k, v, new_right_for_i)
              else if j = i + 1 then (k, v, r)
              else (k, v, r) )
            old_entries
        in
        let rec insert_after idx acc = function
          | [] ->
              List.rev ((key, value, new_right_for_key) :: acc)
          | hd :: tl ->
              if idx = i then
                List.rev_append acc (hd :: (key, value, new_right_for_key) :: tl)
              else insert_after (idx + 1) (hd :: acc) tl
        in
        let final_entries = insert_after 0 [] new_entries in
        let compressed = compress_entries final_entries in
        persist_node_raw t.blockstore {raw with e= compressed}

  and add_below_level (t : t) (raw : node_raw) (root_layer : int) (key : string)
      (value : Cid.t) (key_layer : int) : Cid.t Lwt.t =
    let keys = decompress_keys raw in
    let pos = find_position keys key in
    match pos with
    | PEntry i ->
        let entries =
          List.mapi (fun j e -> if j = i then {e with v= value} else e) raw.e
        in
        persist_node_raw t.blockstore {raw with e= entries}
    | PLeft -> (
      match raw.l with
      | None ->
          (* create a left subtree with just this entry *)
          let%lwt new_left_cid, new_left_layer =
            rebuild_subtree t.blockstore [(key, value)]
          in
          let%lwt new_left =
            match new_left_cid with
            | Some cid ->
                let%lwt w =
                  wrap_to_layer t.blockstore cid new_left_layer (root_layer - 1)
                in
                Lwt.return_some w
            | None ->
                Lwt.return_none
          in
          persist_node_raw t.blockstore {raw with l= new_left}
      | Some left_cid ->
          (* recurse into left subtree *)
          let%lwt new_left_cid =
            add_incremental_raw t left_cid key value key_layer
          in
          (* check if tree grew *)
          let%lwt new_left_raw_opt = retrieve_node_raw t new_left_cid in
          let%lwt new_left_layer =
            match new_left_raw_opt with
            | Some r ->
                get_node_height t r
            | None ->
                Lwt.return 0
          in
          if new_left_layer >= root_layer then
            (* left subtree grew to our level or above, need to merge *)
            let%lwt left_leaves = collect_subtree_leaves t new_left_cid in
            let%lwt my_entries =
              Lwt_list.map_s
                (fun (k, e) ->
                  let%lwt right_leaves =
                    match e.t with
                    | Some cid ->
                        collect_subtree_leaves t cid
                    | None ->
                        Lwt.return []
                  in
                  Lwt.return ((k, e.v) :: right_leaves) )
                (List.combine keys raw.e)
            in
            let all_leaves = left_leaves @ List.concat my_entries in
            let%lwt result = of_assoc t.blockstore all_leaves in
            Lwt.return result.root
          else
            (* wrap if needed and update *)
            let%lwt wrapped =
              wrap_to_layer t.blockstore new_left_cid new_left_layer
                (root_layer - 1)
            in
            persist_node_raw t.blockstore {raw with l= Some wrapped} )
    | PRight i -> (
        let entry_i = List.nth raw.e i in
        match entry_i.t with
        | None ->
            (* create a right subtree with just this entry *)
            let%lwt new_right_cid, new_right_layer =
              rebuild_subtree t.blockstore [(key, value)]
            in
            let%lwt new_right =
              match new_right_cid with
              | Some cid ->
                  let%lwt w =
                    wrap_to_layer t.blockstore cid new_right_layer
                      (root_layer - 1)
                  in
                  Lwt.return_some w
              | None ->
                  Lwt.return_none
            in
            let entries =
              List.mapi
                (fun j e -> if j = i then {e with t= new_right} else e)
                raw.e
            in
            persist_node_raw t.blockstore {raw with e= entries}
        | Some right_cid ->
            (* recurse into right subtree *)
            let%lwt new_right_cid =
              add_incremental_raw t right_cid key value key_layer
            in
            (* check if layer changed *)
            let%lwt new_right_raw_opt = retrieve_node_raw t new_right_cid in
            let%lwt new_right_layer =
              match new_right_raw_opt with
              | Some r ->
                  get_node_height t r
              | None ->
                  Lwt.return 0
            in
            if new_right_layer >= root_layer then
              let%lwt pre_leaves =
                match raw.l with
                | Some cid ->
                    collect_subtree_leaves t cid
                | None ->
                    Lwt.return []
              in
              let%lwt entry_leaves =
                Lwt_list.mapi_s
                  (fun j (k, e) ->
                    let%lwt right_leaves =
                      if j = i then collect_subtree_leaves t new_right_cid
                      else
                        match e.t with
                        | Some cid ->
                            collect_subtree_leaves t cid
                        | None ->
                            Lwt.return []
                    in
                    Lwt.return ((k, e.v) :: right_leaves) )
                  (List.combine keys raw.e)
              in
              let all_leaves = pre_leaves @ List.concat entry_leaves in
              let%lwt result = of_assoc t.blockstore all_leaves in
              Lwt.return result.root
            else
              (* wrap if needed and update *)
              let%lwt wrapped =
                wrap_to_layer t.blockstore new_right_cid new_right_layer
                  (root_layer - 1)
              in
              let entries =
                List.mapi
                  (fun j e -> if j = i then {e with t= Some wrapped} else e)
                  raw.e
              in
              persist_node_raw t.blockstore {raw with e= entries} )

  (* insert or replace an entry *)
  let add (t : t) (key : string) (value : Cid.t) : t Lwt.t =
    Util.ensure_valid_key key ;
    let key_layer = Util.leading_zeros_on_hash key in
    match%lwt retrieve_node_raw t t.root with
    | None ->
        failwith "root cid not found"
    | Some raw when raw.l = None && raw.e = [] ->
        let entries = compress_entries [(key, value, None)] in
        let%lwt new_root =
          persist_node_raw t.blockstore {l= None; e= entries}
        in
        Lwt.return {t with root= new_root}
    | Some _ ->
        let%lwt new_root = add_incremental_raw t t.root key value key_layer in
        Lwt.return {t with root= new_root}

  (* delete an entry
     returns (new_cid option, layer) where layer is the layer of the returned subtree
     None means the subtree is now empty *)
  let rec delete_incremental_raw (t : t) (root_cid : Cid.t) (key : string)
      (key_layer : int) : (Cid.t * int) option Lwt.t =
    match%lwt retrieve_node_raw t root_cid with
    | None ->
        failwith ("couldn't find node " ^ Cid.to_string root_cid)
    | Some raw ->
        let%lwt root_layer = get_node_height t raw in
        if key_layer > root_layer then
          (* key can't exist above root *)
          Lwt.return_some (root_cid, root_layer)
        else if key_layer = root_layer then
          delete_at_level t raw root_cid root_layer key
        else delete_below_level t raw root_cid root_layer key key_layer

  (* delete entry at current level
     returns (cid, layer) or None if empty *)
  and delete_at_level (t : t) (raw : node_raw) (node_cid : Cid.t) (layer : int)
      (key : string) : (Cid.t * int) option Lwt.t =
    let keys = decompress_keys raw in
    let pos = find_position keys key in
    match pos with
    | PEntry i ->
        let entry_i = List.nth raw.e i in
        (* merge adjacent subtrees *)
        let%lwt left_leaves =
          if i = 0 then
            match raw.l with
            | Some cid ->
                collect_subtree_leaves t cid
            | None ->
                Lwt.return []
          else
            let prev_entry = List.nth raw.e (i - 1) in
            match prev_entry.t with
            | Some cid ->
                collect_subtree_leaves t cid
            | None ->
                Lwt.return []
        in
        let%lwt right_leaves =
          match entry_i.t with
          | Some cid ->
              collect_subtree_leaves t cid
          | None ->
              Lwt.return []
        in
        let merged_leaves = left_leaves @ right_leaves in
        let remaining_entries =
          List.filteri (fun j _ -> j <> i) (List.combine keys raw.e)
        in
        if remaining_entries = [] then
          match merged_leaves with
          | [] ->
              Lwt.return_none
          | _ ->
              let%lwt result = of_assoc t.blockstore merged_leaves in
              let%lwt result_layer =
                match%lwt retrieve_node_raw t result.root with
                | Some r ->
                    get_node_height t r
                | None ->
                    Lwt.return 0
              in
              Lwt.return_some (result.root, result_layer)
        else
          let%lwt merged_cid_opt, merged_layer =
            rebuild_subtree t.blockstore merged_leaves
          in
          let%lwt merged_wrapped =
            match merged_cid_opt with
            | Some cid ->
                let%lwt w =
                  wrap_to_layer t.blockstore cid merged_layer (layer - 1)
                in
                Lwt.return_some w
            | None ->
                Lwt.return_none
          in
          let new_left, entries_tuples =
            if i = 0 then
              let entries =
                List.map (fun (k, e) -> (k, e.v, e.t)) remaining_entries
              in
              (merged_wrapped, entries)
            else
              let entries =
                List.mapi
                  (fun j (k, e) ->
                    if j = i - 1 then (k, e.v, merged_wrapped) else (k, e.v, e.t) )
                  remaining_entries
              in
              (raw.l, entries)
          in
          let compressed = compress_entries entries_tuples in
          let%lwt new_cid =
            persist_node_raw t.blockstore {l= new_left; e= compressed}
          in
          Lwt.return_some (new_cid, layer)
    | PLeft | PRight _ ->
        (* key not at this level -> doesn't exist *)
        Lwt.return_some (node_cid, layer)

  (* delete in a subtree, wrapping if subtree layer changes *)
  and delete_below_level (t : t) (raw : node_raw) (root_cid : Cid.t)
      (root_layer : int) (key : string) (key_layer : int) :
      (Cid.t * int) option Lwt.t =
    let keys = decompress_keys raw in
    let pos = find_position keys key in
    match pos with
    | PEntry _ ->
        (* key layer < root layer -> key doesn't exist *)
        Lwt.return_some (root_cid, root_layer)
    | PLeft -> (
      match raw.l with
      | None ->
          (* key doesn't exist *)
          Lwt.return_some (root_cid, root_layer)
      | Some left_cid -> (
          let%lwt result = delete_incremental_raw t left_cid key key_layer in
          match result with
          | None when raw.e = [] ->
              (* this node only existed to link to the subtree *)
              Lwt.return_none
          | None ->
              (* subtree became empty *)
              let%lwt cid = persist_node_raw t.blockstore {raw with l= None} in
              Lwt.return_some (cid, root_layer)
          | Some (new_left_cid, new_left_layer) ->
              if Cid.equal new_left_cid left_cid then
                Lwt.return_some (root_cid, root_layer)
              else
                (* wrap if layer changed *)
                let%lwt wrapped =
                  wrap_to_layer t.blockstore new_left_cid new_left_layer
                    (root_layer - 1)
                in
                let%lwt cid =
                  persist_node_raw t.blockstore {raw with l= Some wrapped}
                in
                Lwt.return_some (cid, root_layer) ) )
    | PRight i -> (
        let entry_i = List.nth raw.e i in
        match entry_i.t with
        | None ->
            (* no right subtree -> key doesn't exist *)
            Lwt.return_some (root_cid, root_layer)
        | Some right_cid -> (
            let%lwt result = delete_incremental_raw t right_cid key key_layer in
            match result with
            | None ->
                (* subtree became empty *)
                let entries =
                  List.mapi
                    (fun j e -> if j = i then {e with t= None} else e)
                    raw.e
                in
                let%lwt cid =
                  persist_node_raw t.blockstore {raw with e= entries}
                in
                Lwt.return_some (cid, root_layer)
            | Some (new_right_cid, new_right_layer) ->
                if Cid.equal new_right_cid right_cid then
                  Lwt.return_some (root_cid, root_layer)
                else
                  (* wrap if layer changed *)
                  let%lwt wrapped =
                    wrap_to_layer t.blockstore new_right_cid new_right_layer
                      (root_layer - 1)
                  in
                  let entries =
                    List.mapi
                      (fun j e -> if j = i then {e with t= Some wrapped} else e)
                      raw.e
                  in
                  let%lwt cid =
                    persist_node_raw t.blockstore {raw with e= entries}
                  in
                  Lwt.return_some (cid, root_layer) ) )

  (* delete an entry *)
  let delete (t : t) (key : string) : t Lwt.t =
    Util.ensure_valid_key key ;
    let key_layer = Util.leading_zeros_on_hash key in
    match%lwt delete_incremental_raw t t.root key key_layer with
    | None -> (
      (* Tree became empty *)
      match%lwt
        create_empty t.blockstore
      with
      | Ok empty ->
          Lwt.return empty
      | Error e ->
          raise e )
    | Some (new_root, _layer) ->
        Lwt.return {t with root= new_root}

  (* checks that two msts are identical by recursively comparing their entries *)
  let equal (t1 : t) (t2 : t) : bool Lwt.t =
    if Cid.equal t1.root t2.root then Lwt.return_true
    else
      let rec nodes_equal (n1 : node) (n2 : node) : bool Lwt.t =
        if n1.layer <> n2.layer then Lwt.return false
        else if List.length n1.entries <> List.length n2.entries then
          Lwt.return false
        else
          let%lwt left_equal =
            n1.left
            >>? function
            | Some l1 -> (
                n2.left
                >>? function
                | Some l2 ->
                    nodes_equal l1 l2
                | None ->
                    Lwt.return false )
            | None -> (
                n2.left
                >>? function
                | Some _ ->
                    Lwt.return false
                | None ->
                    Lwt.return true )
          in
          if not left_equal then Lwt.return false
          else
            let rec entries_equal (e1s : entry list) (e2s : entry list) =
              match (e1s, e2s) with
              | [], [] ->
                  Lwt.return true
              | e1 :: rest1, e2 :: rest2 ->
                  if
                    e1.layer <> e2.layer || e1.key <> e2.key
                    || not (Cid.equal e1.value e2.value)
                  then Lwt.return false
                  else
                    let%lwt right_equal =
                      e1.right
                      >>? function
                      | Some r1 -> (
                          e2.right
                          >>? function
                          | Some r2 ->
                              nodes_equal r1 r2
                          | None ->
                              Lwt.return false )
                      | None -> (
                          e2.right
                          >>? function
                          | Some _ ->
                              Lwt.return false
                          | None ->
                              Lwt.return true )
                    in
                    if not right_equal then Lwt.return false
                    else entries_equal rest1 rest2
              | _ ->
                  Lwt.return false
            in
            entries_equal n1.entries n2.entries
      in
      match%lwt
        Lwt.all [retrieve_node t1 t1.root; retrieve_node t2 t2.root]
      with
      | [Some r1; Some r2] ->
          nodes_equal r1 r2
      | [None; None] ->
          Lwt.return true
      | _ ->
          Lwt.return false
end
