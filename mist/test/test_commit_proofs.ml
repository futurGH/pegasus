(* checks that the blocks included in a commit are enough to undo its operations, as described in
   https://github.com/bluesky-social/proposals/tree/main/0006-sync-iteration#commit-validation-mst-operation-inversion *)
open Mist
module Mem_mst = Mst.Make (Storage.Memory_blockstore)
module Block_map = Storage.Block_map

(* an mst that's loaded from a partial set of blocks one node at a time, the way a relay does it;
   Mst.add and Mst.delete can't be used here because they read whole subtrees *)
module Partial_mst = struct
  exception Missing_block of Cid.t

  type node = {layer: int; items: item list}

  and item = Leaf of string * Cid.t | Tree of subtree

  and subtree = Stored of Cid.t | Loaded of node

  let load blocks layer cid =
    let bytes =
      match Block_map.get cid blocks with
      | Some bytes ->
          bytes
      | None ->
          raise (Missing_block cid)
    in
    let raw = Mst.decode_block_raw bytes in
    let tree = function Some cid -> [Tree (Stored cid)] | None -> [] in
    let _, entries =
      List.fold_left_map
        (fun last_key (e : Mst.entry_raw) ->
          let key = String.sub last_key 0 e.p ^ Bytes.to_string e.k in
          (key, Leaf (key, e.v) :: tree e.t) )
        "" raw.e
    in
    {layer; items= tree raw.l @ List.concat entries}

  let force blocks layer = function
    | Loaded node ->
        node
    | Stored cid ->
        load blocks layer cid

  let load_root blocks cid =
    let node = load blocks 0 cid in
    let layer =
      List.find_map
        (function
          | Leaf (key, _) ->
              Some (Util.leading_zeros_on_hash key)
          | Tree _ ->
              None )
        node.items
    in
    {node with layer= Option.value layer ~default:0}

  let tree node = if node.items = [] then [] else [Tree (Loaded node)]

  (* items before the key, the key's value if it's in this node, and items after the key *)
  let partition key items =
    let rec aux before = function
      | Leaf (k, v) :: tl when k = key ->
          (List.rev before, Some v, tl)
      | Leaf (k, _) :: _ as after when k > key ->
          (List.rev before, None, after)
      | hd :: tl ->
          aux (hd :: before) tl
      | [] ->
          (List.rev before, None, [])
    in
    aux [] items

  (* splits off a trailing subtree, which is the one that would contain the key *)
  let pop_tree before =
    match List.rev before with
    | Tree t :: tl ->
        (List.rev tl, Some t)
    | _ ->
        (before, None)

  let rec merge blocks layer left right =
    match (pop_tree left, right) with
    | (left, Some l), Tree r :: right ->
        let l = force blocks (layer - 1) l in
        let r = force blocks (layer - 1) r in
        let items = merge blocks (layer - 1) l.items r.items in
        left @ (Tree (Loaded {layer= layer - 1; items}) :: right)
    | _ ->
        left @ right

  let rec split blocks key node =
    let before, _, after = partition key node.items in
    match pop_tree before with
    | before, Some t ->
        let l, r = split blocks key (force blocks (node.layer - 1) t) in
        ({node with items= before @ tree l}, {node with items= tree r @ after})
    | before, None ->
        ({node with items= before}, {node with items= after})

  let rec wrap layer node =
    if node.layer >= layer || node.items = [] then {node with layer}
    else wrap layer {layer= node.layer + 1; items= tree node}

  let rec put blocks key value node =
    let key_layer = Util.leading_zeros_on_hash key in
    if key_layer > node.layer then
      let l, r = split blocks key node in
      { layer= key_layer
      ; items=
          tree (wrap (key_layer - 1) l)
          @ (Leaf (key, value) :: tree (wrap (key_layer - 1) r)) }
    else
      match partition key node.items with
      | before, Some _, after ->
          {node with items= before @ (Leaf (key, value) :: after)}
      | _, None, _ when key_layer = node.layer ->
          let l, r = split blocks key node in
          {node with items= l.items @ (Leaf (key, value) :: r.items)}
      | before, None, after ->
          let before, child = pop_tree before in
          let child =
            match child with
            | Some t ->
                force blocks (node.layer - 1) t
            | None ->
                {layer= node.layer - 1; items= []}
          in
          {node with items= before @ tree (put blocks key value child) @ after}

  let rec remove blocks key node =
    match partition key node.items with
    | before, Some _, after ->
        {node with items= merge blocks node.layer before after}
    | before, None, after -> (
      match pop_tree before with
      | _, None ->
          failwith ("key not found: " ^ key)
      | before, Some t ->
          let child = remove blocks key (force blocks (node.layer - 1) t) in
          {node with items= before @ tree child @ after} )

  let rec trim blocks node =
    match node.items with
    | [Tree t] ->
        trim blocks (force blocks (node.layer - 1) t)
    | _ ->
        node

  let rec root_cid node =
    let subtree_cid = function
      | Stored cid ->
          cid
      | Loaded node ->
          root_cid node
    in
    let rec entries last_key = function
      | Leaf (key, v) :: tl ->
          let t, tl =
            match tl with
            | Tree t :: tl ->
                (Some (subtree_cid t), tl)
            | _ ->
                (None, tl)
          in
          let p = Util.shared_prefix_length last_key key in
          let k = Bytes.of_string (String.sub key p (String.length key - p)) in
          ({p; k; v; t} : Mst.entry_raw) :: entries key tl
      | Tree _ :: _ ->
          failwith "adjacent subtrees"
      | [] ->
          []
    in
    let raw : Mst.node_raw =
      match node.items with
      | Tree l :: tl ->
          {l= Some (subtree_cid l); e= entries "" tl}
      | items ->
          {l= None; e= entries "" items}
    in
    Cid.create Dcbor (Dag_cbor.encode (Mst.encode_node_raw raw))
end

type op =
  | Create of string * Cid.t
  | Update of string * Cid.t * Cid.t
  | Delete of string * Cid.t

let op_key = function Create (k, _) | Update (k, _, _) | Delete (k, _) -> k

let apply mst = function
  | Create (key, cid) | Update (key, _, cid) ->
      Mem_mst.add mst key cid
  | Delete (key, _) ->
      Mem_mst.delete mst key

let invert blocks node = function
  | Create (key, _) ->
      Partial_mst.remove blocks key node
  | Update (key, prev, _) | Delete (key, prev) ->
      Partial_mst.put blocks key prev node

(* undoes ops using only the blocks in the proof; returns the resulting root *)
let invert_all proof root ops =
  match
    Partial_mst.load_root proof root
    |> (fun node -> List.fold_left (invert proof) node ops)
    |> Partial_mst.trim proof |> Partial_mst.root_cid
  with
  | cid ->
      Ok cid
  | exception Partial_mst.Missing_block cid ->
      Error ("missing block " ^ Cid.to_string cid)

let rec permutations = function
  | [] ->
      [[]]
  | l ->
      List.concat_map
        (fun x ->
          List.map (List.cons x) (permutations (List.filter (( != ) x) l)) )
        l

let cid_of_string s = Result.get_ok (Cid.of_string s)

let cid_testable =
  Alcotest.testable
    (fun fmt cid -> Format.pp_print_string fmt (Cid.to_string cid))
    Cid.equal

let build keys =
  let store = Storage.Memory_blockstore.create () in
  Mem_mst.of_assoc store keys

let test_fixture fixture () =
  let open Yojson.Safe.Util in
  let strings name = fixture |> member name |> to_list |> List.map to_string in
  let cid name = fixture |> member name |> to_string |> cid_of_string in
  let leaf = cid "leafValue" in
  let ops =
    List.map (fun key -> Create (key, leaf)) (strings "adds")
    @ List.map (fun key -> Delete (key, leaf)) (strings "dels")
  in
  let%lwt before = build (List.map (fun key -> (key, leaf)) (strings "keys")) in
  Alcotest.check cid_testable "root before commit" (cid "rootBeforeCommit")
    before.root ;
  let%lwt after = Lwt_list.fold_left_s apply before ops in
  Alcotest.check cid_testable "root after commit" (cid "rootAfterCommit")
    after.root ;
  let%lwt proof =
    Mem_mst.proof_for_keys after after.root (List.map op_key ops)
  in
  List.iter
    (fun block ->
      Alcotest.(check bool)
        ("proof has " ^ block) true
        (Block_map.has (cid_of_string block) proof) )
    (strings "blocksInProof") ;
  List.iter
    (fun ops ->
      Alcotest.(check (result cid_testable string))
        "root after inverting" (Ok before.root)
        (invert_all proof after.root ops) )
    (permutations ops) ;
  Lwt.return_unit

let random_cid rng =
  Cid.create Dcbor (Bytes.init 16 (fun _ -> Char.chr (Random.State.int rng 256)))

let random_key rng =
  Printf.sprintf "com.example.record/%08x" (Random.State.bits rng)

let random_create rng _ = Create (random_key rng, random_cid rng)

let random_update rng (key, prev) = Update (key, prev, random_cid rng)

let random_delete _ (key, prev) = Delete (key, prev)

(* makes a number of commits to random trees of varying sizes and inverts each of them *)
let test_random ?(ops_per_commit = 1) make_ops () =
  let rng = Random.State.make [|0x6d7374|] in
  let commits = 600 in
  let failures = ref 0 in
  let non_canonical = ref 0 in
  let%lwt () =
    Lwt_list.iter_s
      (fun i ->
        let size = ops_per_commit + (i mod 150) in
        let records =
          List.init size (fun _ -> (random_key rng, random_cid rng))
        in
        let%lwt before = build records in
        let ops =
          List.filteri (fun i _ -> i < ops_per_commit) records
          |> List.mapi (fun i record ->
              (List.nth make_ops (i mod List.length make_ops)) rng record )
        in
        let%lwt after = Lwt_list.fold_left_s apply before ops in
        (* the resulting mst has to be the same as one built from scratch *)
        let expected =
          List.filter
            (fun (key, _) -> not (List.exists (fun op -> op_key op = key) ops))
            records
          @ List.filter_map
              (function
                | Create (key, cid) | Update (key, _, cid) ->
                    Some (key, cid)
                | Delete _ ->
                    None )
              ops
        in
        let%lwt rebuilt = build expected in
        if not (Cid.equal rebuilt.root after.root) then incr non_canonical ;
        let%lwt proof =
          Mem_mst.proof_for_keys after after.root (List.map op_key ops)
        in
        if invert_all proof after.root (List.rev ops) <> Ok before.root then
          incr failures ;
        Lwt.return_unit )
      (List.init commits Fun.id)
  in
  Alcotest.(check int)
    (Printf.sprintf "commits out of %d with a non-canonical mst" commits)
    0 !non_canonical ;
  Alcotest.(check int)
    (Printf.sprintf "commits out of %d that can't be inverted" commits)
    0 !failures ;
  Lwt.return_unit

let () =
  let open Alcotest in
  let case name test =
    test_case name `Quick (fun () -> Lwt_main.run (test ()))
  in
  let fixtures =
    Yojson.Safe.from_file "commit-proof-fixtures.json"
    |> Yojson.Safe.Util.to_list
  in
  run "commit proofs"
    [ ( "interop fixtures"
      , List.map
          (fun fixture ->
            case
              Yojson.Safe.Util.(fixture |> member "comment" |> to_string)
              (test_fixture fixture) )
          fixtures )
    ; ( "random commits"
      , [ case "creates" (test_random [random_create])
        ; case "updates" (test_random [random_update])
        ; case "deletes" (test_random [random_delete])
        ; case "multiple ops"
            (test_random ~ops_per_commit:6
               [random_create; random_delete; random_update] ) ] ) ]
