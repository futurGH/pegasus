open Mist
open Lwt.Infix
open Lwt_result.Syntax
module Mem_mst = Mst.Make (Storage.Memory_blockstore)
module String_map = Dag_cbor.String_map

type diff_add = {key: string; cid: Cid.t}

type diff_update = {key: string; prev: Cid.t; cid: Cid.t}

type diff_delete = {key: string; cid: Cid.t}

type data_diff =
  { adds: diff_add list
  ; updates: diff_update list
  ; deletes: diff_delete list
  ; new_mst_blocks: (Cid.t * bytes) list
  ; new_leaf_cids: Cid.Set.t }

module Differ (Prev : Mst.Intf) (Curr : Mst.Intf) = struct
  let diff ~(t_curr : Curr.t) ~(t_prev : Prev.t) : data_diff Lwt.t =
    let%lwt curr_nodes, _, curr_leaf_set =
      Curr.collect_nodes_and_leaves t_curr
    in
    let%lwt _, prev_node_set, prev_leaf_set =
      Prev.collect_nodes_and_leaves t_prev
    in
    let in_prev_nodes cid = Cid.Set.mem cid prev_node_set in
    let in_prev_leaves cid = Cid.Set.mem cid prev_leaf_set in
    let new_mst_blocks =
      List.filter (fun (cid, _) -> not (in_prev_nodes cid)) curr_nodes
    in
    let new_leaf_cids =
      Cid.Set.fold
        (fun cid acc ->
          if not (in_prev_leaves cid) then Cid.Set.add cid acc else acc )
        curr_leaf_set Cid.Set.empty
    in
    let%lwt curr_leaves = Curr.leaves_of_root t_curr in
    let%lwt prev_leaves = Prev.leaves_of_root t_prev in
    let rec merge (pl : (string * Cid.t) list) (cl : (string * Cid.t) list)
        (adds : diff_add list) (updates : diff_update list)
        (deletes : diff_delete list) =
      match (pl, cl) with
      | [], [] ->
          (List.rev adds, List.rev updates, List.rev deletes)
      | [], (k, c) :: cr ->
          merge [] cr ({key= k; cid= c} :: adds) updates deletes
      | (k, c) :: pr, [] ->
          merge pr [] adds updates ({key= k; cid= c} :: deletes)
      | (k1, c1) :: pr, (k2, c2) :: cr ->
          if k1 = k2 then
            if Cid.equal c1 c2 then merge pr cr adds updates deletes
            else
              merge pr cr adds ({key= k1; prev= c1; cid= c2} :: updates) deletes
          else if k1 < k2 then
            merge pr ((k2, c2) :: cr) adds updates
              ({key= k1; cid= c1} :: deletes)
          else
            merge ((k1, c1) :: pr) cr
              ({key= k2; cid= c2} :: adds)
              updates deletes
    in
    let adds, updates, deletes = merge prev_leaves curr_leaves [] [] [] in
    Lwt.return {adds; updates; deletes; new_mst_blocks; new_leaf_cids}
end

module Mem_diff = Differ (Mem_mst) (Mem_mst)

let cid_of_string_exn s =
  match Cid.of_string s with Ok c -> c | Error msg -> failwith msg

let test_trims_top_on_delete () =
  let store = Storage.Memory_blockstore.create () in
  let cid1 =
    cid_of_string_exn
      "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
  in
  let l1root = "bafyreifnqrwbk6ffmyaz5qtujqrzf5qmxf7cbxvgzktl4e3gabuxbtatv4" in
  let l0root = "bafyreie4kjuxbwkhzg2i5dljaswcroeih4dgiqq6pazcmunwt2byd725vi" in
  let* mst = Mem_mst.create_empty store in
  (* level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fn2j" cid1 in
  (* level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fo2j" cid1 in
  (* level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fp2j" cid1 in
  (* level 1 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fs2j" cid1 in
  (* level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3ft2j" cid1 in
  (* level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fu2j" cid1 in
  let%lwt cnt = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (before delete)" 6 cnt ;
  let%lwt layer_before = Mem_mst.layer mst in
  Alcotest.(check int) "root layer before delete" 1 layer_before ;
  let root_before = mst.root in
  Alcotest.(check string)
    "root cid before delete" l1root
    (Cid.to_string root_before) ;
  (* delete level 1 entry, expect trimming to layer 0 *)
  let%lwt mst' = Mem_mst.delete mst "com.example.record/3jqfcqzm3fs2j" in
  let%lwt cnt' = Mem_mst.leaf_count mst' in
  Alcotest.(check int) "leaf count (after delete)" 5 cnt' ;
  let%lwt layer_after = Mem_mst.layer mst' in
  Alcotest.(check int) "root layer after delete" 0 layer_after ;
  let root_after = mst'.root in
  Alcotest.(check string)
    "root cid after delete" l0root (Cid.to_string root_after) ;
  Lwt.return_ok ()

let test_trims_empty_nodes_on_delete () =
  let store = Storage.Memory_blockstore.create () in
  let cid1 =
    cid_of_string_exn
      "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
  in
  let* mst = Mem_mst.create_empty store in
  (* level 2 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fx2j" cid1 in
  let root_before = Cid.to_string mst.root in
  (* level 0; linked to by an otherwise empty level 1 node *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fo2j" cid1 in
  (* delete level 0 entry, expect level 1 node to be removed with it *)
  let%lwt mst = Mem_mst.delete mst "com.example.record/3jqfcqzm3fo2j" in
  Alcotest.(check string)
    "root cid after delete" root_before (Cid.to_string mst.root) ;
  Lwt.return_ok ()

(* the first key after [after] that belongs in the given layer *)
let find_key ~layer ~after =
  let rec aux i =
    let key = Printf.sprintf "com.example.record/%06d" i in
    if key > after && Util.leading_zeros_on_hash key = layer then key
    else aux (i + 1)
  in
  aux 0

(* older versions could leave an empty node behind after a delete; adding a key above the rest of
   the tree has to work out where it goes without relying on that edge of the tree *)
let test_adds_above_leftover_empty_node () =
  let cid1 =
    cid_of_string_exn
      "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
  in
  let persist store raw =
    let bytes = Dag_cbor.encode (Mst.encode_node_raw raw) in
    let cid = Cid.create Dcbor bytes in
    let%lwt _ = Storage.Memory_blockstore.put_block store cid bytes in
    Lwt.return cid
  in
  let low = find_key ~layer:3 ~after:"" in
  let mid = find_key ~layer:2 ~after:low in
  let high = find_key ~layer:3 ~after:mid in
  let check name ~added ~raw =
    let store = Storage.Memory_blockstore.create () in
    let%lwt empty = persist store {l= None; e= []} in
    let%lwt root = persist store (raw empty) in
    let%lwt mst = Mem_mst.add (Mem_mst.create store root) added cid1 in
    let%lwt leaves = Mem_mst.leaves_of_root mst in
    let expected = List.sort String.compare [mid; added] in
    Alcotest.(check (list string))
      (name ^ ": keys") expected (List.map fst leaves) ;
    let%lwt canonical =
      Mem_mst.of_assoc store (List.map (fun k -> (k, cid1)) expected)
    in
    Alcotest.(check string)
      (name ^ ": root")
      (Cid.to_string canonical.root)
      (Cid.to_string mst.root) ;
    let%lwt mst = Mem_mst.delete mst added in
    let%lwt leaves = Mem_mst.leaves_of_root mst in
    Alcotest.(check (list string))
      (name ^ ": keys after deleting it")
      [mid] (List.map fst leaves) ;
    Lwt.return_unit
  in
  let entry t : Mst.entry_raw = {p= 0; k= Bytes.of_string mid; v= cid1; t} in
  let on_left empty : Mst.node_raw = {l= Some empty; e= [entry None]} in
  let on_right empty : Mst.node_raw = {l= None; e= [entry (Some empty)]} in
  let%lwt () = check "empty left, added after" ~added:high ~raw:on_left in
  let%lwt () = check "empty left, added before" ~added:low ~raw:on_left in
  let%lwt () = check "empty right, added after" ~added:high ~raw:on_right in
  let%lwt () = check "empty right, added before" ~added:low ~raw:on_right in
  Lwt.return_ok ()

(* consumers can't load a proof that contains an empty node *)
let test_leaves_leftover_empty_node_out_of_proof () =
  let cid1 =
    cid_of_string_exn
      "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
  in
  let persist store raw =
    let bytes = Dag_cbor.encode (Mst.encode_node_raw raw) in
    let cid = Cid.create Dcbor bytes in
    let%lwt _ = Storage.Memory_blockstore.put_block store cid bytes in
    Lwt.return cid
  in
  let key = find_key ~layer:2 ~after:"" in
  let check name raw =
    let store = Storage.Memory_blockstore.create () in
    let%lwt empty = persist store {l= None; e= []} in
    let%lwt root = persist store (raw empty) in
    let mst = Mem_mst.create store root in
    let%lwt proof = Mem_mst.proof_for_keys mst root [key] in
    Alcotest.(check (list string))
      name
      [Cid.to_string root]
      (List.map
         (fun (cid, _) -> Cid.to_string cid)
         (Storage.Block_map.entries proof) ) ;
    Lwt.return_unit
  in
  let entry t : Mst.entry_raw = {p= 0; k= Bytes.of_string key; v= cid1; t} in
  let%lwt () = check "on the left" (fun c -> {l= Some c; e= [entry None]}) in
  let%lwt () = check "on the right" (fun c -> {l= None; e= [entry (Some c)]}) in
  Lwt.return_ok ()

(* what nodes link to, one at a time and without a store *)
let test_read_links () =
  let keys =
    List.init 2000 (fun i ->
        Printf.sprintf "com.example.%s/%d"
          (if i mod 3 = 0 then "record" else "other")
          (i * i) )
    |> List.sort String.compare
  in
  let leaves =
    List.map (fun key -> (key, Cid.create Dcbor (Bytes.of_string key))) keys
  in
  let store = Storage.Memory_blockstore.create () in
  let%lwt mst = Mem_mst.of_assoc store leaves in
  let%lwt nodes, _, _ = Mem_mst.collect_nodes_and_leaves mst in
  let read = ref 0 in
  let rec walk ~previous cid =
    incr read ;
    let _, node = List.find (fun (other, _) -> Cid.equal cid other) nodes in
    Mst.read_links ~previous node
    |> List.concat_map (function
      | Mst.Subtree {cid; previous} ->
          walk ~previous cid
      | Record {key; cid} ->
          [(key, cid)] )
  in
  let found = walk ~previous:"" mst.root in
  Alcotest.(check (list (pair string string)))
    "every record, in order"
    (List.map (fun (key, cid) -> (key, Cid.to_string cid)) leaves)
    (List.map (fun (key, cid) -> (key, Cid.to_string cid)) found) ;
  Alcotest.(check int) "every node once" (List.length nodes) !read ;
  let map properties : Dag_cbor.value = `Map (String_map.of_list properties) in
  let record = Cid.create Dcbor (Bytes.of_string "record") in
  let entry ?(shared = 0) key =
    map
      [ ("p", `Integer (Int64.of_int shared))
      ; ("k", `Bytes (Bytes.of_string key))
      ; ("v", `Link record)
      ; ("t", `Null) ]
  in
  let node entries =
    Dag_cbor.encode (map [("l", `Null); ("e", `Array (Array.of_list entries))])
  in
  let keys ~previous entries =
    Mst.read_links ~previous (node entries)
    |> List.map (function
      | Mst.Record {key; _} ->
          key
      | Subtree _ ->
          "subtree" )
  in
  Alcotest.(check (list string))
    "keys that continue others" ["a/ab"; "a/ac"; "b/c"]
    (keys ~previous:"a/a"
       [entry ~shared:3 "b"; entry ~shared:3 "c"; entry "b/c"] ) ;
  let refuses name node =
    match Mst.read_links ~previous:"" node with
    | exception Invalid_argument _ ->
        ()
    | _ ->
        Alcotest.fail (name ^ " was accepted")
  in
  refuses "nothing" Bytes.empty ;
  refuses "something else" (Dag_cbor.encode (`String "a")) ;
  refuses "a map without entries" (Dag_cbor.encode (map [])) ;
  refuses "an entry without anything" (node [map []]) ;
  refuses "an invalid key" (node [entry "a"]) ;
  refuses "a negative length" (node [entry "a/b"; entry ~shared:(-1) "a/b"]) ;
  (* each one would be short on its own *)
  refuses "a key that grows"
    (node
       ( entry "a/"
       :: List.init 200 (fun i -> entry ~shared:(2 + (i * 10)) "0123456789") ) ) ;
  Lwt.return_ok ()

(* losing track of a block mustn't turn into losing the records below it *)
let test_missing_node_is_an_error () =
  let cid1 =
    cid_of_string_exn
      "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
  in
  let keys = List.init 300 (Printf.sprintf "com.example.record/%06d") in
  let store = Storage.Memory_blockstore.create () in
  let%lwt mst = Mem_mst.of_assoc store (List.map (fun k -> (k, cid1)) keys) in
  let%lwt nodes, _, _ = Mem_mst.collect_nodes_and_leaves mst in
  let%lwt failures =
    Lwt_list.map_s
      (fun (missing, _) ->
        let store = Storage.Memory_blockstore.create () in
        let%lwt () =
          Lwt_list.iter_s
            (fun (cid, bytes) ->
              if Cid.equal cid missing then Lwt.return_unit
              else
                let%lwt _ =
                  Storage.Memory_blockstore.put_block store cid bytes
                in
                Lwt.return_unit )
            nodes
        in
        let mst = Mem_mst.create store mst.root in
        Lwt_list.filter_map_s
          (fun key ->
            match%lwt Mem_mst.delete mst key with
            | exception Failure _ ->
                Lwt.return_some key
            | mst ->
                (* the missing node was elsewhere in the tree, so it's still linked to *)
                let%lwt mst_nodes =
                  match%lwt Mem_mst.collect_nodes_and_leaves mst with
                  | exception Failure _ ->
                      Lwt.return_none
                  | nodes ->
                      Lwt.return_some nodes
                in
                if mst_nodes <> None then
                  Alcotest.failf "deleting %s dropped a missing node" key ;
                Lwt.return_none )
          (List.filteri (fun i _ -> i mod 10 = 0) keys) )
      nodes
  in
  Alcotest.(check bool)
    "some deletes needed the missing node" true
    (List.exists (fun l -> l <> []) failures) ;
  Lwt.return_ok ()

let test_insertion_splits_two_layers_down () =
  let store = Storage.Memory_blockstore.create () in
  let cid1 =
    cid_of_string_exn
      "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
  in
  let l1root = "bafyreiettyludka6fpgp33stwxfuwhkzlur6chs4d2v4nkmq2j3ogpdjem" in
  let l2root = "bafyreid2x5eqs4w4qxvc5jiwda4cien3gw2q6cshofxwnvv7iucrmfohpm" in
  let* mst = Mem_mst.create_empty store in
  (* A; level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fo2j" cid1 in
  (* B; level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fp2j" cid1 in
  (* C; level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fr2j" cid1 in
  (* D; level 1 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fs2j" cid1 in
  (* E; level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3ft2j" cid1 in
  (* G; level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fz2j" cid1 in
  (* H; level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm4fc2j" cid1 in
  (* I; level 1 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm4fd2j" cid1 in
  (* J; level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm4ff2j" cid1 in
  (* K; level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm4fg2j" cid1 in
  (* L; level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm4fh2j" cid1 in
  let%lwt cnt = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (before F)" 11 cnt ;
  let%lwt layer_before = Mem_mst.layer mst in
  Alcotest.(check int) "root layer (before F)" 1 layer_before ;
  let root_before = mst.root in
  Alcotest.(check string)
    "root cid (before F)" l1root
    (Cid.to_string root_before) ;
  (* insert F; level 2 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fx2j" cid1 in
  let%lwt cnt_after_f = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (after F)" 12 cnt_after_f ;
  let%lwt layer_after_f = Mem_mst.layer mst in
  Alcotest.(check int) "root layer (after F)" 2 layer_after_f ;
  let root_after_f = mst.root in
  Alcotest.(check string)
    "root cid (after F)" l2root
    (Cid.to_string root_after_f) ;
  (* remove F; should return to previous root/layer *)
  let%lwt mst = Mem_mst.delete mst "com.example.record/3jqfcqzm3fx2j" in
  let%lwt cnt_after_del_f = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (after del F)" 11 cnt_after_del_f ;
  let%lwt layer_after_del_f = Mem_mst.layer mst in
  Alcotest.(check int) "root layer (after del F)" 1 layer_after_del_f ;
  let root_after_del_f = mst.root in
  Alcotest.(check string)
    "root cid (after del F)" l1root
    (Cid.to_string root_after_del_f) ;
  Lwt.return_ok ()

let test_new_layers_two_higher_than_existing () =
  let store = Storage.Memory_blockstore.create () in
  let cid1 =
    cid_of_string_exn
      "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
  in
  let l0root = "bafyreidfcktqnfmykz2ps3dbul35pepleq7kvv526g47xahuz3rqtptmky" in
  let l2root = "bafyreiavxaxdz7o7rbvr3zg2liox2yww46t7g6hkehx4i4h3lwudly7dhy" in
  let l2root2 = "bafyreig4jv3vuajbsybhyvb7gggvpwh2zszwfyttjrj6qwvcsp24h6popu" in
  let* mst = Mem_mst.create_empty store in
  (* A; level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3ft2j" cid1 in
  (* C; level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fz2j" cid1 in
  let%lwt cnt = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (A,C)" 2 cnt ;
  let%lwt layer_ac = Mem_mst.layer mst in
  Alcotest.(check int) "root layer (A,C)" 0 layer_ac ;
  let root_ac = mst.root in
  Alcotest.(check string) "root cid (A,C)" l0root (Cid.to_string root_ac) ;
  (* insert B (level 2) *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fx2j" cid1 in
  let%lwt cnt_abc = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (A,B,C)" 3 cnt_abc ;
  let%lwt layer_abc = Mem_mst.layer mst in
  Alcotest.(check int) "root layer (A,B,C)" 2 layer_abc ;
  let root_abc = mst.root in
  Alcotest.(check string) "root cid (A,B,C)" l2root (Cid.to_string root_abc) ;
  (* remove B → back to l0root *)
  let%lwt mst = Mem_mst.delete mst "com.example.record/3jqfcqzm3fx2j" in
  let%lwt cnt_ac = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (A,C again)" 2 cnt_ac ;
  let%lwt layer_ac2 = Mem_mst.layer mst in
  Alcotest.(check int) "root layer (A,C again)" 0 layer_ac2 ;
  let root_ac2 = mst.root in
  Alcotest.(check string) "root cid (A,C again)" l0root (Cid.to_string root_ac2) ;
  (* insert B (level 2) and D (level 1) *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fx2j" cid1 in
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm4fd2j" cid1 in
  let%lwt cnt_abcd = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (A,B,C,D)" 4 cnt_abcd ;
  let%lwt layer_abcd = Mem_mst.layer mst in
  Alcotest.(check int) "root layer (A,B,C,D)" 2 layer_abcd ;
  let root_abcd = mst.root in
  Alcotest.(check string) "root cid (A,B,C,D)" l2root2 (Cid.to_string root_abcd) ;
  (* remove D → match l2root *)
  let%lwt mst = Mem_mst.delete mst "com.example.record/3jqfcqzm4fd2j" in
  let%lwt cnt_abc2 = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (A,B,C again)" 3 cnt_abc2 ;
  let%lwt layer_abc2 = Mem_mst.layer mst in
  Alcotest.(check int) "root layer (A,B,C again)" 2 layer_abc2 ;
  let root_abc2 = mst.root in
  Alcotest.(check string)
    "root cid (A,B,C again)" l2root (Cid.to_string root_abc2) ;
  Lwt.return_ok ()

let rand_bytes n =
  let b = Bytes.create n in
  for i = 0 to n - 1 do
    Bytes.set b i (Char.chr (Random.int 256))
  done ;
  b

let random_block () =
  let b = rand_bytes 64 in
  let bytes = Dag_cbor.encode (`Bytes b) in
  let cid = Cid.create Dcbor bytes in
  (cid, bytes)

let put_random_block store =
  let cid, bytes = random_block () in
  Storage.Memory_blockstore.put_block store cid bytes >|= fun _ -> cid

let random_alnum len =
  let allowed = "abcdefghijklmnopqrstuvwxyz0123456789" in
  let b = Bytes.create len in
  for i = 0 to len - 1 do
    Bytes.set b i allowed.[Random.int (String.length allowed)]
  done ;
  Bytes.to_string b

let valid_rkey () = random_alnum 13

let make_key () = "com.example/" ^ valid_rkey ()

let rec unique_keys n acc =
  if n <= 0 then acc
  else
    let k = make_key () in
    if List.mem k acc then unique_keys n acc else unique_keys (n - 1) (k :: acc)

let generate_bulk_data_keys store count =
  let keys = unique_keys count [] in
  Lwt_list.fold_left_s
    (fun acc k -> put_random_block store >|= fun cid -> String_map.add k cid acc)
    String_map.empty keys

let shuffle lst =
  let arr = Array.of_list lst in
  for i = Array.length arr - 1 downto 1 do
    let j = Random.int (i + 1) in
    let tmp = arr.(i) in
    arr.(i) <- arr.(j) ;
    arr.(j) <- tmp
  done ;
  Array.to_list arr

let assoc_of_map m = String_map.bindings m

let rec take n lst =
  match (n, lst) with
  | 0, _ ->
      []
  | _, [] ->
      []
  | n, x :: xs ->
      x :: take (n - 1) xs

let rec drop n lst =
  match (n, lst) with
  | 0, _ ->
      lst
  | _, [] ->
      []
  | n, _ :: xs ->
      drop (n - 1) xs

let () = Random.self_init ()

let test_adds () =
  let store = Storage.Memory_blockstore.create () in
  let* mst = Mem_mst.create_empty store in
  let%lwt mapping = generate_bulk_data_keys store 1000 in
  let shuffled = shuffle (assoc_of_map mapping) in
  let%lwt mst' =
    Lwt_list.fold_left_s (fun t (k, v) -> Mem_mst.add t k v) mst shuffled
  in
  let%lwt result_map = Mem_mst.build_map mst' in
  List.iter
    (fun (k, v) ->
      let got = String_map.find_opt k result_map in
      Alcotest.(check bool)
        "added records retrievable" true
        (Option.value (Option.map (fun x -> Cid.equal v x) got) ~default:false) )
    shuffled ;
  let%lwt total = Mem_mst.leaf_count mst' in
  Alcotest.(check int) "leaf count after adds" 1000 total ;
  Lwt.return_ok ()

let test_edits () =
  let store = Storage.Memory_blockstore.create () in
  let* mst = Mem_mst.create_empty store in
  let%lwt mapping = generate_bulk_data_keys store 1000 in
  let shuffled = shuffle (assoc_of_map mapping) in
  let%lwt mst =
    Lwt_list.fold_left_s (fun t (k, v) -> Mem_mst.add t k v) mst shuffled
  in
  let to_edit = take 100 shuffled in
  let%lwt edited_mst, edited =
    Lwt_list.fold_left_s
      (fun (t, acc) (k, _old) ->
        let%lwt new_cid = put_random_block store in
        Mem_mst.add t k new_cid >|= fun t' -> (t', (k, new_cid) :: acc) )
      (mst, []) to_edit
  in
  let edited = List.rev edited in
  let%lwt result_map = Mem_mst.build_map edited_mst in
  List.iter
    (fun (k, v) ->
      let got = String_map.find_opt k result_map in
      Alcotest.(check bool)
        "updated records retrievable" true
        (Option.value (Option.map (fun x -> Cid.equal v x) got) ~default:false) )
    edited ;
  let%lwt total = Mem_mst.leaf_count edited_mst in
  Alcotest.(check int) "leaf count stable after edits" 1000 total ;
  Lwt.return_ok ()

let test_deletes () =
  let store = Storage.Memory_blockstore.create () in
  let* mst = Mem_mst.create_empty store in
  let%lwt mapping = generate_bulk_data_keys store 1000 in
  let shuffled = shuffle (assoc_of_map mapping) in
  let%lwt mst =
    Lwt_list.fold_left_s (fun t (k, v) -> Mem_mst.add t k v) mst shuffled
  in
  let to_delete, the_rest =
    let rec split n acc rest =
      match (n, rest) with
      | 0, _ ->
          (List.rev acc, rest)
      | _, x :: xs ->
          split (n - 1) (x :: acc) xs
      | _, [] ->
          (List.rev acc, [])
    in
    split 100 [] shuffled
  in
  let%lwt deleted_mst =
    Lwt_list.fold_left_s (fun t (k, _) -> Mem_mst.delete t k) mst to_delete
  in
  let%lwt total = Mem_mst.leaf_count deleted_mst in
  Alcotest.(check int) "leaf count after deletes" 900 total ;
  let%lwt result_map = Mem_mst.build_map deleted_mst in
  List.iter
    (fun (k, _) ->
      let got = String_map.find_opt k result_map in
      Alcotest.(check bool) "deleted record missing" true (got = None) )
    to_delete ;
  List.iter
    (fun (k, v) ->
      let got = String_map.find_opt k result_map in
      Alcotest.(check bool)
        "remaining records intact" true
        (Option.value (Option.map (fun x -> Cid.equal v x) got) ~default:false) )
    the_rest ;
  Lwt.return_ok ()

let test_order_independent () =
  let store = Storage.Memory_blockstore.create () in
  let* mst = Mem_mst.create_empty store in
  let%lwt mapping = generate_bulk_data_keys store 1000 in
  let shuffled = shuffle (assoc_of_map mapping) in
  let%lwt mst =
    Lwt_list.fold_left_s (fun t (k, v) -> Mem_mst.add t k v) mst shuffled
  in
  let%lwt all_nodes = Mem_mst.all_nodes mst in
  let* recreated = Mem_mst.create_empty store in
  let reshuffled = shuffle (assoc_of_map mapping) in
  let%lwt recreated =
    Lwt_list.fold_left_s
      (fun t (k, v) -> Mem_mst.add t k v)
      recreated reshuffled
  in
  let%lwt all_reshuffled = Mem_mst.all_nodes recreated in
  Alcotest.(check int)
    "node count equal" (List.length all_nodes)
    (List.length all_reshuffled) ;
  List.iter2
    (fun (cid1, bytes1) (cid2, bytes2) ->
      Alcotest.(check bool) "cid equal" true (Cid.equal cid1 cid2) ;
      Alcotest.(check string)
        "bytes equal" (Bytes.to_string bytes1) (Bytes.to_string bytes2) )
    all_nodes all_reshuffled ;
  Lwt.return_ok ()

let test_save_load () =
  let store = Storage.Memory_blockstore.create () in
  let* mst = Mem_mst.create_empty store in
  let%lwt mapping = generate_bulk_data_keys store 300 in
  let shuffled = shuffle (assoc_of_map mapping) in
  let%lwt mst =
    Lwt_list.fold_left_s (fun t (k, v) -> Mem_mst.add t k v) mst shuffled
  in
  let loaded = Mem_mst.create store mst.root in
  let%lwt orig_nodes = Mem_mst.all_nodes mst in
  let%lwt loaded_nodes = Mem_mst.all_nodes loaded in
  Alcotest.(check int)
    "node count equal" (List.length orig_nodes) (List.length loaded_nodes) ;
  List.iter2
    (fun (cid1, bytes1) (cid2, bytes2) ->
      Alcotest.(check bool) "cid equal" true (Cid.equal cid1 cid2) ;
      Alcotest.(check string)
        "bytes equal" (Bytes.to_string bytes1) (Bytes.to_string bytes2) )
    orig_nodes loaded_nodes ;
  Lwt.return_ok ()

let test_diffs () =
  let store = Storage.Memory_blockstore.create () in
  let* mst0 = Mem_mst.create_empty store in
  let%lwt mapping = generate_bulk_data_keys store 1000 in
  let shuffled = shuffle (assoc_of_map mapping) in
  let%lwt mst =
    Lwt_list.fold_left_s (fun t (k, v) -> Mem_mst.add t k v) mst0 shuffled
  in
  (* additions *)
  let%lwt add_map = generate_bulk_data_keys store 100 in
  let to_add = assoc_of_map add_map in
  (* edits from existing *)
  let to_edit = take 100 (drop 500 shuffled) in
  (* deletes from existing *)
  let to_del = take 100 (drop 400 shuffled) in
  let expected_adds =
    List.fold_left
      (fun m (k, v) -> String_map.add k v m)
      String_map.empty to_add
  in
  let%lwt to_diff, expected_updates =
    Lwt_list.fold_left_s
      (fun (t, m) (k, old_v) ->
        let%lwt updated = put_random_block store in
        let m' = String_map.add k (old_v, updated) m in
        Mem_mst.add t k updated >|= fun t' -> (t', m') )
      (mst, String_map.empty) to_edit
  in
  let%lwt to_diff, expected_dels =
    Lwt_list.fold_left_s
      (fun (t, m) (k, v) ->
        Mem_mst.delete t k >|= fun t' -> (t', String_map.add k v m) )
      (to_diff, String_map.empty)
      to_del
  in
  let%lwt to_diff =
    Lwt_list.fold_left_s (fun t (k, v) -> Mem_mst.add t k v) to_diff to_add
  in
  let%lwt diff = Mem_diff.diff ~t_curr:to_diff ~t_prev:mst in
  (* lengths *)
  Alcotest.(check int) "adds length" 100 (List.length diff.adds) ;
  Alcotest.(check int) "updates length" 100 (List.length diff.updates) ;
  Alcotest.(check int) "deletes length" 100 (List.length diff.deletes) ;
  (* contents: convert to maps to compare *)
  let adds_map =
    List.fold_left
      (fun m (a : diff_add) -> String_map.add a.key a.cid m)
      String_map.empty diff.adds
  in
  let updates_map =
    List.fold_left
      (fun m (u : diff_update) -> String_map.add u.key (u.prev, u.cid) m)
      String_map.empty diff.updates
  in
  let deletes_map =
    List.fold_left
      (fun m (d : diff_delete) -> String_map.add d.key d.cid m)
      String_map.empty diff.deletes
  in
  (* compare adds *)
  Alcotest.(check int)
    "adds map size equal"
    (String_map.cardinal expected_adds)
    (String_map.cardinal adds_map) ;
  String_map.iter
    (fun k v ->
      match String_map.find_opt k adds_map with
      | Some v' ->
          Alcotest.(check bool) "add cid equal" true (Cid.equal v v')
      | None ->
          Alcotest.failf "missing add key %s" k )
    expected_adds ;
  (* compare updates *)
  Alcotest.(check int)
    "updates map size equal"
    (String_map.cardinal expected_updates)
    (String_map.cardinal updates_map) ;
  String_map.iter
    (fun k (prev, cid) ->
      match String_map.find_opt k updates_map with
      | Some (prev', cid') ->
          Alcotest.(check bool) "update prev equal" true (Cid.equal prev prev') ;
          Alcotest.(check bool) "update cid equal" true (Cid.equal cid cid')
      | None ->
          Alcotest.failf "missing update key %s" k )
    expected_updates ;
  (* compare deletes *)
  Alcotest.(check int)
    "deletes map size equal"
    (String_map.cardinal expected_dels)
    (String_map.cardinal deletes_map) ;
  String_map.iter
    (fun k v ->
      match String_map.find_opt k deletes_map with
      | Some v' ->
          Alcotest.(check bool) "delete cid equal" true (Cid.equal v v')
      | None ->
          Alcotest.failf "missing delete key %s" k )
    expected_dels ;
  (* ensure we correctly report all added CIDs *)
  let%lwt leaves = Mem_mst.leaves_of_root to_diff in
  let node_cid_set =
    List.fold_left
      (fun s (c, _) -> Cid.Set.add c s)
      Cid.Set.empty diff.new_mst_blocks
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (_k, cid) ->
        let%lwt has = Storage.Memory_blockstore.has store cid in
        let found =
          has
          || Cid.Set.mem cid diff.new_leaf_cids
          || Cid.Set.mem cid node_cid_set
        in
        Alcotest.(check bool) "leaf cid accounted for" true found |> Lwt.return )
      leaves
  in
  Lwt.return_ok ()

let test_allowable_keys () =
  let store = Storage.Memory_blockstore.create () in
  let* mst = Mem_mst.create_empty store in
  let cid1 =
    Cid.of_string "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
    |> Result.get_ok
  in
  let expect_reject key =
    Lwt.catch
      (fun () ->
        Mem_mst.add mst key cid1
        >>= fun _ ->
        Alcotest.failf "expected invalid key to be rejected: %s" key )
      (function
        | Invalid_argument _ ->
            Lwt.return_ok ()
        | exn ->
            Alcotest.failf "unexpected exception for %s: %s" key
              (Printexc.to_string exn) )
  in
  let expect_allow key = Mem_mst.add mst key cid1 >|= fun _ -> () in
  let* () = expect_reject "" in
  let* () = expect_reject "asdf" in
  let* () = expect_reject "nested/collection/asdf" in
  let* () = expect_reject "coll/" in
  let* () = expect_reject "/rkey" in
  let* () = expect_reject "coll/jalapeñoA" in
  let* () = expect_reject "coll/coöperative" in
  let* () = expect_reject "coll/abc💩" in
  let* () = expect_reject "coll/key$" in
  let* () = expect_reject "coll/key%" in
  let* () = expect_reject "coll/key(" in
  let* () = expect_reject "coll/key)" in
  let* () = expect_reject "coll/key+" in
  let* () = expect_reject "coll/key=" in
  let* () = expect_reject "coll/@handle" in
  let* () = expect_reject "coll/any space" in
  let* () = expect_reject "coll/#extra" in
  let* () = expect_reject "coll/any+space" in
  let* () = expect_reject "coll/number[3]" in
  let* () = expect_reject "coll/number(3)" in
  let* () = expect_reject "coll/dHJ1ZQ==" in
  let* () = expect_reject "coll/\"quote\"" in
  let big =
    "coll/"
    ^ String.concat ""
        (Array.to_list
           (Array.init 1100 (fun _ ->
                String.make 1 (Char.chr (97 + Random.int 26)) ) ) )
  in
  let* () = expect_reject big in
  let%lwt () = expect_allow "coll/3jui7kd54zh2y" in
  let%lwt () = expect_allow "coll/self" in
  let%lwt () = expect_allow "coll/example.com" in
  let%lwt () = expect_allow "com.example/rkey" in
  let%lwt () = expect_allow "coll/~1.2-3_" in
  let%lwt () = expect_allow "coll/dHJ1ZQ" in
  let%lwt () = expect_allow "coll/pre:fix" in
  let%lwt () = expect_allow "coll/_" in
  Lwt.return_ok ()

let test_empty_root () =
  let store = Storage.Memory_blockstore.create () in
  let* mst = Mem_mst.create_empty store in
  let%lwt cnt = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (empty)" 0 cnt ;
  Alcotest.(check string)
    "empty root cid"
    "bafyreie5737gdxlw5i64vzichcalba3z2v5n6icifvx5xytvske7mr3hpm"
    (Cid.to_string mst.root) ;
  Lwt.return_ok ()

let test_trivial_root () =
  let store : Mem_mst.Store.t = Storage.Memory_blockstore.create () in
  let cid1 =
    cid_of_string_exn
      "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
  in
  let* mst = Mem_mst.create_empty store in
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fo2j" cid1 in
  let%lwt cnt = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (trivial)" 1 cnt ;
  Alcotest.(check string)
    "trivial root cid"
    "bafyreibj4lsc3aqnrvphp5xmrnfoorvru4wynt6lwidqbm2623a6tatzdu"
    (Cid.to_string mst.root) ;
  Lwt.return_ok ()

let test_singlelayer2_root () =
  let store = Storage.Memory_blockstore.create () in
  let cid1 =
    cid_of_string_exn
      "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
  in
  let* mst = Mem_mst.create_empty store in
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fx2j" cid1 in
  let%lwt cnt = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (singlelayer2)" 1 cnt ;
  let%lwt layer = Mem_mst.layer mst in
  Alcotest.(check int) "root layer (singlelayer2)" 2 layer ;
  Alcotest.(check string)
    "singlelayer2 root cid"
    "bafyreih7wfei65pxzhauoibu3ls7jgmkju4bspy4t2ha2qdjnzqvoy33ai"
    (Cid.to_string mst.root) ;
  Lwt.return_ok ()

let test_simple_root () =
  let store = Storage.Memory_blockstore.create () in
  let cid1 =
    cid_of_string_exn
      "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
  in
  let* mst = Mem_mst.create_empty store in
  (* level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fp2j" cid1 in
  (* level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fr2j" cid1 in
  (* level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fs2j" cid1 in
  (* level 1 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3ft2j" cid1 in
  (* level 0 *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm4fc2j" cid1 in
  (* level 0 *)
  let%lwt cnt = Mem_mst.leaf_count mst in
  Alcotest.(check int) "leaf count (simple)" 5 cnt ;
  Alcotest.(check string)
    "simple root cid"
    "bafyreicmahysq4n6wfuxo522m6dpiy7z7qzym3dzs756t5n7nfdgccwq7m"
    (Cid.to_string mst.root) ;
  Lwt.return_ok ()

let test_roundtrip () =
  let mst_of_car_bytes bytes =
    let%lwt roots, blocks = Car.read_car_stream (Lwt_seq.of_list [bytes]) in
    let root =
      match roots with
      | [root] ->
          root
      | _ ->
          failwith "expected exactly one root in car stream"
    in
    let%lwt blocks_list = Lwt_seq.to_list blocks in
    let bm =
      Seq.fold_left
        (fun acc (cid, bytes) -> Storage.Block_map.set cid bytes acc)
        Storage.Block_map.empty (List.to_seq blocks_list)
    in
    let store = Storage.Memory_blockstore.create ~blocks:bm () in
    let%lwt commit =
      match%lwt Storage.Memory_blockstore.get_bytes store root with
      | Some b -> (
        match Dag_cbor.decode b with
        | `Map commit ->
            Lwt.return commit
        | _ ->
            failwith "non-object commit" )
      | None ->
          failwith "root not found in blockstore"
    in
    let mst =
      Mem_mst.create store
        ( match String_map.find "data" commit with
        | `Link cid ->
            cid
        | _ ->
            failwith "non-cid data in commit" )
    in
    Lwt.return (commit, mst)
  in
  let%lwt ic = Lwt_io.open_file ~mode:Lwt_io.input "sample.car" in
  let%lwt car = Lwt_io.read ic >|= Bytes.of_string in
  let%lwt () = Lwt_io.close ic in
  let%lwt commit, mst = mst_of_car_bytes car in
  let mst_stream = Mem_mst.to_blocks_stream mst in
  let commit_bytes = Dag_cbor.encode (`Map commit) in
  let commit_cid = Cid.create Dcbor commit_bytes in
  let%lwt car' =
    Car.blocks_to_car commit_cid
      (Lwt_seq.append (Lwt_seq.of_list [(commit_cid, commit_bytes)]) mst_stream)
  in
  let%lwt _, mst' = mst_of_car_bytes car' in
  let%lwt eq = Mem_mst.equal mst mst' in
  Lwt.return (Alcotest.(check bool) "mst roundtrip" true eq)

let test_incremental_add_canonicity () =
  let store = Storage.Memory_blockstore.create () in
  let* mst = Mem_mst.create_empty store in
  let%lwt mapping = generate_bulk_data_keys store 200 in
  let shuffled = shuffle (assoc_of_map mapping) in
  let%lwt mst_full =
    Lwt_list.fold_left_s
      (fun t (k, v) -> Mem_mst.add_rebuild t k v)
      mst shuffled
  in
  let* mst_inc = Mem_mst.create_empty store in
  let%lwt mst_inc =
    Lwt_list.fold_left_s (fun t (k, v) -> Mem_mst.add t k v) mst_inc shuffled
  in
  Alcotest.(check bool)
    "add produces same root as full rebuild" true
    (Cid.equal mst_full.root mst_inc.root) ;
  let%lwt full_leaves = Mem_mst.leaves_of_root mst_full in
  let%lwt inc_leaves = Mem_mst.leaves_of_root mst_inc in
  Alcotest.(check int)
    "same leaf count" (List.length full_leaves) (List.length inc_leaves) ;
  Lwt.return_ok ()

let test_incremental_delete_canonicity () =
  let store = Storage.Memory_blockstore.create () in
  let* mst = Mem_mst.create_empty store in
  let%lwt mapping = generate_bulk_data_keys store 200 in
  let shuffled = shuffle (assoc_of_map mapping) in
  let%lwt mst =
    Lwt_list.fold_left_s (fun t (k, v) -> Mem_mst.add t k v) mst shuffled
  in
  let to_delete = take 50 shuffled in
  let%lwt mst_full =
    Lwt_list.fold_left_s
      (fun t (k, _) -> Mem_mst.delete_rebuild t k)
      mst to_delete
  in
  let%lwt mst_inc =
    Lwt_list.fold_left_s (fun t (k, _) -> Mem_mst.delete t k) mst to_delete
  in
  Alcotest.(check bool)
    "delete produces same root as full rebuild" true
    (Cid.equal mst_full.root mst_inc.root) ;
  let%lwt full_leaves = Mem_mst.leaves_of_root mst_full in
  let%lwt inc_leaves = Mem_mst.leaves_of_root mst_inc in
  Alcotest.(check int)
    "same leaf count after delete" (List.length full_leaves)
    (List.length inc_leaves) ;
  Lwt.return_ok ()

let test_incremental_mixed_ops_canonicity () =
  let store = Storage.Memory_blockstore.create () in
  let* mst = Mem_mst.create_empty store in
  let%lwt mapping = generate_bulk_data_keys store 100 in
  let shuffled = shuffle (assoc_of_map mapping) in
  let%lwt mst =
    Lwt_list.fold_left_s (fun t (k, v) -> Mem_mst.add t k v) mst shuffled
  in
  let%lwt more_mapping = generate_bulk_data_keys store 50 in
  let more_shuffled = shuffle (assoc_of_map more_mapping) in
  let%lwt mst =
    Lwt_list.fold_left_s (fun t (k, v) -> Mem_mst.add t k v) mst more_shuffled
  in
  let to_delete = take 30 shuffled in
  let%lwt mst_inc =
    Lwt_list.fold_left_s (fun t (k, _) -> Mem_mst.delete t k) mst to_delete
  in
  let* mst_ref = Mem_mst.create_empty store in
  let remaining_original =
    List.filter (fun (k, _) -> not (List.mem_assoc k to_delete)) shuffled
  in
  let all_keys = remaining_original @ assoc_of_map more_mapping in
  let%lwt mst_ref =
    Lwt_list.fold_left_s
      (fun t (k, v) -> Mem_mst.add_rebuild t k v)
      mst_ref all_keys
  in
  Alcotest.(check bool)
    "mixed ops produce same root as with rebuild" true
    (Cid.equal mst_ref.root mst_inc.root) ;
  Lwt.return_ok ()

let test_incremental_edge_cases () =
  let store = Storage.Memory_blockstore.create () in
  let cid1 =
    cid_of_string_exn
      "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
  in
  let* mst = Mem_mst.create_empty store in
  (* add to empty tree *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fo2j" cid1 in
  let%lwt cnt = Mem_mst.leaf_count mst in
  Alcotest.(check int) "single add to empty" 1 cnt ;
  (* delete only entry *)
  let%lwt mst = Mem_mst.delete mst "com.example.record/3jqfcqzm3fo2j" in
  let%lwt cnt = Mem_mst.leaf_count mst in
  Alcotest.(check int) "delete returns to empty" 0 cnt ;
  (* delete nonexistent key *)
  let%lwt mst' = Mem_mst.delete mst "com.example.record/nonexistent" in
  Alcotest.(check bool)
    "delete non-existent returns same root" true
    (Cid.equal mst.root mst'.root) ;
  (* update existing key *)
  let cid2 =
    cid_of_string_exn
      "bafyreib2rxk3rybloqtdv5vwis645zhjcvdxjrrpa5hg2snpnf6asvgx6i"
  in
  let%lwt mst = Mem_mst.add mst "com.example/key1" cid1 in
  let%lwt mst = Mem_mst.add mst "com.example/key1" cid2 in
  let%lwt result_map = Mem_mst.build_map mst in
  ( match String_map.find_opt "com.example/key1" result_map with
  | Some cid ->
      Alcotest.(check bool) "update replaces value" true (Cid.equal cid cid2)
  | None ->
      Alcotest.fail "key should exist after update" ) ;
  Lwt.return_ok ()

let test_get_min_max_keys () =
  let store = Storage.Memory_blockstore.create () in
  let cid1 =
    cid_of_string_exn
      "bafyreie5cvv4h45feadgeuwhbcutmh6t2ceseocckahdoe6uat64zmz454"
  in
  let* mst = Mem_mst.create_empty store in
  (* empty tree *)
  let%lwt min_empty = Mem_mst.get_min_key mst mst.root in
  let%lwt max_empty = Mem_mst.get_max_key mst mst.root in
  Alcotest.(check (option string)) "empty min" None min_empty ;
  Alcotest.(check (option string)) "empty max" None max_empty ;
  (* single entry *)
  let%lwt mst = Mem_mst.add mst "com.example/mmm" cid1 in
  let%lwt min_single = Mem_mst.get_min_key mst mst.root in
  let%lwt max_single = Mem_mst.get_max_key mst mst.root in
  Alcotest.(check (option string))
    "single min" (Some "com.example/mmm") min_single ;
  Alcotest.(check (option string))
    "single max" (Some "com.example/mmm") max_single ;
  (* multiple entries at different layers *)
  let%lwt mst = Mem_mst.add mst "com.example/aaa" cid1 in
  let%lwt mst = Mem_mst.add mst "com.example/zzz" cid1 in
  let%lwt mst = Mem_mst.add mst "com.example/bbb" cid1 in
  let%lwt mst = Mem_mst.add mst "com.example/yyy" cid1 in
  let%lwt min_key = Mem_mst.get_min_key mst mst.root in
  let%lwt max_key = Mem_mst.get_max_key mst mst.root in
  Alcotest.(check (option string)) "multi min" (Some "com.example/aaa") min_key ;
  Alcotest.(check (option string)) "multi max" (Some "com.example/zzz") max_key ;
  (* add keys with high layer values to exercise deeper tree structure *)
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fs2j" cid1 in
  let%lwt mst = Mem_mst.add mst "com.example.record/3jqfcqzm3fn2j" cid1 in
  let%lwt min_deep = Mem_mst.get_min_key mst mst.root in
  let%lwt max_deep = Mem_mst.get_max_key mst mst.root in
  Alcotest.(check (option string))
    "deep min" (Some "com.example.record/3jqfcqzm3fn2j") min_deep ;
  Alcotest.(check (option string)) "deep max" (Some "com.example/zzz") max_deep ;
  Lwt.return_ok ()

(* what's read has to say whether a key is there and prove it, with nothing but the nodes on
   the way to it *)
let test_find_with_path () =
  let store = Storage.Memory_blockstore.create () in
  let key i = Printf.sprintf "com.example.record/%06d" i in
  let value i = Cid.create Dcbor (Bytes.of_string (string_of_int i)) in
  let of_assoc n = List.init n (fun i -> (key (2 * i), value i)) in
  let path_blocks path = Storage.Block_map.of_seq (List.to_seq path) in
  let check_tree n =
    let%lwt ({root; _} as mst) = Mem_mst.of_assoc store (of_assoc n) in
    let check key expected =
      let%lwt found, path = Mem_mst.find_with_path mst key in
      Alcotest.(check (option string))
        key
        (Option.map Cid.to_string expected)
        (Option.map Cid.to_string found) ;
      Alcotest.(check string)
        "from the root" (Cid.to_string root)
        (Cid.to_string (fst (List.hd path))) ;
      let store =
        Storage.Memory_blockstore.create ~blocks:(path_blocks path) ()
      in
      let%lwt again, _ =
        Mem_mst.find_with_path (Mem_mst.create store root) key
      in
      Alcotest.(check bool) "proven" true (Option.equal Cid.equal found again) ;
      Lwt_list.iter_s
        (fun (missing, _) ->
          let blocks = Storage.Block_map.remove missing (path_blocks path) in
          let store = Storage.Memory_blockstore.create ~blocks () in
          match%lwt Mem_mst.find_with_path (Mem_mst.create store root) key with
          | _ ->
              Alcotest.fail "a node is missing"
          | exception Mst.Missing_node cid ->
              Alcotest.(check string)
                "missing" (Cid.to_string missing) (Cid.to_string cid) ;
              Lwt.return_unit )
        path
    in
    let%lwt () =
      Lwt_list.iter_s
        (fun i -> check (key (2 * i)) (Some (value i)))
        (List.init n Fun.id)
    in
    Lwt_list.iter_s
      (fun key -> check key None)
      ("a.b/c" :: "zzz.b/c" :: List.init (n + 1) (fun i -> key ((2 * i) - 1)))
  in
  let%lwt () = Lwt_list.iter_s check_tree [0; 1; 2; 300] in
  Lwt.return_ok ()

let test_stream_with_missing_nodes () =
  let store = Storage.Memory_blockstore.create () in
  let value i = Cid.create Dcbor (Bytes.of_string (string_of_int i)) in
  let%lwt mst =
    Mem_mst.of_assoc store
      (List.init 300 (fun i ->
           (Printf.sprintf "com.example.record/%06d" i, value i) ) )
  in
  let count ?on_missing () =
    Mem_mst.to_ordered_stream ?on_missing mst
    |> Lwt_seq.fold_left
         (fun (nodes, leaves) ({item; _} : Mst.stream_item) ->
           match item with
           | Node _ ->
               (nodes + 1, leaves)
           | Leaf _ ->
               (nodes, leaves + 1) )
         (0, 0)
  in
  let missing = ref [] in
  let on_missing cid =
    missing := cid :: !missing ;
    Lwt.return_unit
  in
  let%lwt nodes, leaves = count ~on_missing () in
  Alcotest.(check int) "leaves" 300 leaves ;
  Alcotest.(check int) "missing" 0 (List.length !missing) ;
  let%lwt _, path = Mem_mst.find_with_path mst "com.example.record/000150" in
  let removed = fst (List.nth path 1) in
  let%lwt _ = Storage.Memory_blockstore.delete_block store removed in
  let%lwt fewer_nodes, fewer_leaves = count ~on_missing () in
  Alcotest.(check bool)
    "without them" true
    (fewer_nodes < nodes && 0 < fewer_leaves && fewer_leaves < leaves) ;
  Alcotest.(check (list string))
    "missing"
    [Cid.to_string removed]
    (List.map Cid.to_string !missing) ;
  let%lwt without = count () in
  Alcotest.(check (pair int int))
    "not asked"
    (fewer_nodes, fewer_leaves)
    without ;
  match%lwt
    count ~on_missing:(fun cid -> Lwt.fail (Mst.Missing_node cid)) ()
  with
  | _ ->
      Alcotest.fail "a node is missing"
  | exception Mst.Missing_node _ ->
      Lwt.return_ok ()

(* reading a node one entry after the other has to find the same as decoding all of it *)
let test_node_reader () =
  let decode node =
    let ({l; e} : Mst.node_raw) = Mst.decode_block_raw node in
    (l, List.map (fun ({p; k; v; t} : Mst.entry_raw) -> (p, k, v, t)) e)
  in
  let read node =
    let left, first = Mist.Node_reader.read_left node in
    let rec entries = function
      | None ->
          []
      | Some offset ->
          let ({p; k; v; t; next} : Mist.Node_reader.entry) =
            Mist.Node_reader.read_entry node offset
          in
          (p, k, v, t) :: entries next
    in
    (left, entries first)
  in
  let result f node =
    match f node with
    | found ->
        Some found
    | exception (Invalid_argument _ | Not_found | Failure _) ->
        None
  in
  let link () =
    Cid.create Dcbor (Bytes.of_string (string_of_int (Random.bits ())))
  in
  let maybe_link () : Dag_cbor.value =
    if Random.bool () then `Link (link ()) else `Null
  in
  (* what isn't known has to be ignored, whatever it is *)
  let rec other depth : Dag_cbor.value =
    match Random.int (if depth = 0 then 8 else 10) with
    | 0 ->
        `Null
    | 1 ->
        `Boolean (Random.bool ())
    | 2 ->
        `Integer (Int64.of_int (Random.int 100_000 - 50_000))
    | 3 ->
        `Integer 9_007_199_254_740_991L
    | 4 ->
        `Float 1.5
    | 5 ->
        `Bytes (Bytes.make (Random.int 300) 'b')
    | 6 ->
        `String (String.make (Random.int 300) 's')
    | 7 ->
        `Link (link ())
    | 8 ->
        `Array (Array.init (Random.int 4) (fun _ -> other (depth - 1)))
    | _ ->
        `Map (map depth [])
  and map depth known =
    let others =
      List.filter_map
        (fun name ->
          if depth > 0 && Random.int 10 = 0 then Some (name, other (depth - 1))
          else None )
        ["a"; "ee"; "kk"; "m"; "z"; "$type"]
    in
    Dag_cbor.String_map.of_seq (List.to_seq (known @ others))
  in
  let entry () : Dag_cbor.value =
    let k =
      Bytes.make (Random.int (if Random.int 5 = 0 then 700 else 30)) 'k'
    in
    `Map
      (map 3
         [ ("p", `Integer (Int64.of_int (Random.int 400)))
         ; ("k", `Bytes k)
         ; ("v", `Link (link ()))
         ; ("t", maybe_link ()) ] )
  in
  let node () =
    let count = Random.int (if Random.int 5 = 0 then 300 else 5) in
    `Map
      (map 3
         ( ("e", `Array (Array.init count (fun _ -> entry ())))
         :: (if Random.int 10 = 0 then [] else [("l", maybe_link ())]) ) )
    |> Dag_cbor.encode
  in
  let same = ref 0 and refused = ref 0 and only_read = ref 0 in
  for _ = 1 to 300 do
    let node = node () in
    if read node <> decode node then Alcotest.fail "found something else" ;
    for _ = 1 to 30000 / Bytes.length node do
      let node = Bytes.copy node in
      let node =
        if Random.int 4 = 0 then
          Bytes.sub node 0 (Random.int (Bytes.length node))
        else (
          Bytes.set_uint8 node (Random.int (Bytes.length node)) (Random.int 256) ;
          node )
      in
      match (result read node, result decode node) with
      | Some found, Some expected ->
          if found <> expected then Alcotest.fail "found something else" ;
          incr same
      | None, None ->
          incr refused
      (* it doesn't look at everything that it leaves out *)
      | Some _, None ->
          incr only_read
      | None, Some (_, entries)
        when List.exists (fun (p, _, _, _) -> p < 0) entries ->
          incr refused
      | None, Some _ ->
          Alcotest.fail "can't read a node"
    done
  done ;
  if !same < 1000 || !refused < 1000 || !only_read * 20 > !refused then
    Alcotest.failf "%d the same, %d refused, %d not refused" !same !refused
      !only_read ;
  (* these have to be refused, wherever the mistake is *)
  let check_refused name node =
    Alcotest.(check bool) name true (result read node = None)
  in
  let cid = link () in
  let entry =
    `Map
      (Dag_cbor.String_map.of_list
         [ ("p", `Integer 0L)
         ; ("k", `Bytes (Bytes.of_string "a.b.c/d"))
         ; ("v", `Link cid)
         ; ("t", `Null) ] )
  in
  let node entries =
    `Map (Dag_cbor.String_map.of_list [("e", `Array entries); ("l", `Link cid)])
    |> Dag_cbor.encode
  in
  let whole = node [|entry; entry|] in
  Alcotest.(check int) "entries" 2 (List.length (snd (read whole))) ;
  for length = 0 to Bytes.length whole - 1 do
    check_refused "cut off" (Bytes.sub whole 0 length)
  done ;
  check_refused "longer" (Bytes.cat whole (Bytes.make 1 '\x00')) ;
  check_refused "other entries" (node [|entry; `Integer 5L; entry|]) ;
  check_refused "no entries at all"
    (Dag_cbor.encode (`Map (Dag_cbor.String_map.of_list [("l", `Link cid)]))) ;
  (* the first property of several with the same name counts *)
  let with_another (value : Dag_cbor.value) name other =
    let encoded = Dag_cbor.encode value in
    Bytes.set_uint8 encoded 0 (Bytes.get_uint8 encoded 0 + 1) ;
    Bytes.concat Bytes.empty
      [ encoded
      ; Dag_cbor.encode (`String name)
      ; Dag_cbor.encode (other : Dag_cbor.value) ]
  in
  let check_first name node =
    if read node <> decode node then Alcotest.failf "another %s" name
  in
  let node = `Map (Dag_cbor.String_map.of_list [("e", `Array [|entry|])]) in
  check_first "e" (with_another node "e" (`Array [|entry; entry|])) ;
  check_first "l"
    (with_another
       (`Map
          (Dag_cbor.String_map.of_list [("e", `Array [||]); ("l", `Link cid)])
       )
       "l"
       (`Link (link ())) ) ;
  let nested depth =
    let rec nest depth value : Dag_cbor.value =
      if depth = 0 then value else nest (depth - 1) (`Array [|value|])
    in
    with_another node "other" (nest depth `Null)
  in
  check_first "nested" (nested 1000) ;
  check_refused "nested too deep" (nested 6000) ;
  let start = Bytes.sub (Dag_cbor.encode node) 0 4 in
  List.iter
    (fun (name, other) ->
      check_first name (Bytes.cat start (with_another entry name other)) )
    [ ("p", `Integer 1L)
    ; ("k", `Bytes (Bytes.of_string "other"))
    ; ("v", `Link (link ()))
    ; ("t", `Link (link ())) ] ;
  Lwt.return_ok ()

(* a stream has to go on after any item, also if it gets fewer nodes than it asked for *)
let test_stream_positions () =
  let store = Storage.Memory_blockstore.create () in
  let value i = Cid.create Dcbor (Bytes.of_string (string_of_int i)) in
  let to_string ({item; _} : Mst.stream_item) =
    match item with
    | Node (cid, data) ->
        Printf.sprintf "node %s %d" (Cid.to_string cid) (Bytes.length data)
    | Leaf cid ->
        "leaf " ^ Cid.to_string cid
  in
  let check_tree count =
    let%lwt mst =
      Mem_mst.of_assoc store
        ( List.init count (fun i ->
              ( Printf.sprintf "com.example.record/%06d" (7919 * i mod 100_000)
              , i ) )
        |> List.sort compare
        |> List.map (fun (key, i) -> (key, value i)) )
    in
    let%lwt all = Lwt_seq.to_list (Mem_mst.to_ordered_stream mst) in
    let%lwt nodes = Mem_mst.all_nodes mst in
    Alcotest.(check int) "items" (count + List.length nodes) (List.length all) ;
    let get_blocks n cids =
      Storage.Memory_blockstore.get_blocks store (List.take n cids)
    in
    let rec go = function
      | [] ->
          Lwt.return_unit
      | (item : Mst.stream_item) :: rest ->
          let n = 1 + Random.int 3 in
          let%lwt found =
            Mem_mst.to_ordered_stream mst ~get_blocks:(get_blocks n)
              ~after:item.after
            |> Lwt_seq.to_list
          in
          Alcotest.(check (list string))
            "rest" (List.map to_string rest) (List.map to_string found) ;
          if
            not
              (List.for_all2
                 (fun (a : Mst.stream_item) (b : Mst.stream_item) ->
                   List.equal
                     (fun (a, i) (b, j) -> Cid.equal a b && i = j)
                     a.after b.after )
                 rest found )
          then Alcotest.fail "other positions" ;
          go rest
    in
    go all
  in
  let%lwt () = Lwt_list.iter_s check_tree [0; 1; 2; 10; 250] in
  (* a long way to the next node *)
  let%lwt mst =
    Mem_mst.of_assoc store
      ( List.init 20_000 (fun i -> Printf.sprintf "com.example.record/%06d" i)
      |> List.filteri (fun i key ->
          i > 19_900 || Mist.Util.leading_zeros_on_hash key = 0 )
      |> List.mapi (fun i key -> (key, value i)) )
  in
  let%lwt nodes = Mem_mst.all_nodes mst in
  let%lwt found =
    Mem_mst.to_ordered_stream mst
    |> Lwt_seq.fold_left
         (fun count ({item; _} : Mst.stream_item) ->
           match item with Node _ -> count + 1 | Leaf _ -> count )
         0
  in
  Alcotest.(check int) "nodes" (List.length nodes) found ;
  (* what the rest of the stream takes in memory, besides the tree itself *)
  let check_held stream =
    match%lwt stream () with
    | Lwt_seq.Nil ->
        Alcotest.fail "no items"
    | Cons (({held; _} : Mst.stream_item), rest) ->
        let bytes value = 8 * Obj.reachable_words (Obj.repr value) in
        let actual = bytes (rest, mst) - bytes mst and held = held () in
        if held < (actual * 9 / 10) - 2_000 || held > (actual * 2) + 100_000
        then Alcotest.failf "%d bytes instead of %d" held actual ;
        Lwt.return_unit
  in
  let rec skip n stream =
    if n = 0 then Lwt.return stream
    else
      match%lwt stream () with
      | Lwt_seq.Nil ->
          Lwt.return stream
      | Cons (_, rest) ->
          skip (n - 1) rest
  in
  let get_blocks cids =
    let%lwt {blocks; missing} =
      Storage.Memory_blockstore.get_blocks store cids
    in
    let copies =
      Storage.Block_map.entries blocks
      |> List.map (fun (cid, data) -> (cid, Bytes.copy data))
    in
    Lwt.return
      ( {blocks= Storage.Block_map.of_seq (List.to_seq copies); missing}
        : Storage.Block_map.with_missing )
  in
  let stream = Mem_mst.to_ordered_stream mst ~get_blocks in
  let%lwt () =
    Lwt_list.iter_s
      (fun n ->
        let%lwt stream = skip n stream in
        check_held stream )
      [0; 1; 10; 100; 1000]
  in
  Lwt.return_ok ()

let () =
  let open Alcotest in
  let run_test test =
    match Lwt_main.run (test ()) with
    | Ok () ->
        ()
    | Error e ->
        Alcotest.fail (Printexc.to_string e)
  in
  run "mst"
    [ ( "basic ops"
      , [ test_case "adds records" `Quick (fun () -> run_test test_adds)
        ; test_case "edits records" `Quick (fun () -> run_test test_edits)
        ; test_case "deletes records" `Quick (fun () -> run_test test_deletes)
        ; test_case "order independent" `Quick (fun () ->
              run_test test_order_independent )
        ; test_case "saves and loads" `Quick (fun () ->
              run_test test_save_load ) ] )
    ; ( "mst roundtrip"
      , [ test_case "car→mst→car→mst roundtrip" `Quick (fun () ->
              Lwt_main.run (test_roundtrip ()) ) ] )
    ; ( "allowable keys"
      , [ test_case "allowed mst keys" `Quick (fun () ->
              run_test test_allowable_keys ) ] )
    ; ("diffs", [test_case "diffs" `Quick (fun () -> run_test test_diffs)])
    ; ( "interop edge cases"
      , [ test_case "trims top of tree on delete" `Quick (fun () ->
              run_test test_trims_top_on_delete )
        ; test_case "trims empty nodes on delete" `Quick (fun () ->
              run_test test_trims_empty_nodes_on_delete )
        ; test_case "adds above a leftover empty node" `Quick (fun () ->
              run_test test_adds_above_leftover_empty_node )
        ; test_case "leaves a leftover empty node out of proofs" `Quick
            (fun () -> run_test test_leaves_leftover_empty_node_out_of_proof )
        ; test_case "links of a node" `Quick (fun () ->
              run_test test_read_links )
        ; test_case "finds keys and what proves them" `Quick (fun () ->
              run_test test_find_with_path )
        ; test_case "streams what's there if nodes are missing" `Quick
            (fun () -> run_test test_stream_with_missing_nodes )
        ; test_case "stream goes on after any item" `Quick (fun () ->
              run_test test_stream_positions )
        ; test_case "reads nodes one entry at a time" `Quick (fun () ->
              run_test test_node_reader )
        ; test_case "missing node is an error" `Quick (fun () ->
              run_test test_missing_node_is_an_error )
        ; test_case "insertion splits two layers down" `Quick (fun () ->
              run_test test_insertion_splits_two_layers_down )
        ; test_case "new layers two higher than existing" `Quick (fun () ->
              run_test test_new_layers_two_higher_than_existing ) ] )
    ; ( "interop known maps"
      , [ test_case "computes empty tree root cid" `Quick (fun () ->
              run_test test_empty_root )
        ; test_case "computes trivial tree root cid" `Quick (fun () ->
              run_test test_trivial_root )
        ; test_case "computes singlelayer2 tree root cid" `Quick (fun () ->
              run_test test_singlelayer2_root )
        ; test_case "computes simple tree root cid" `Quick (fun () ->
              run_test test_simple_root ) ] )
    ; ( "incremental canonicity"
      , [ test_case "add_incremental matches add" `Quick (fun () ->
              run_test test_incremental_add_canonicity )
        ; test_case "delete_incremental matches delete" `Quick (fun () ->
              run_test test_incremental_delete_canonicity )
        ; test_case "mixed incremental ops" `Quick (fun () ->
              run_test test_incremental_mixed_ops_canonicity )
        ; test_case "incremental edge cases" `Quick (fun () ->
              run_test test_incremental_edge_cases ) ] )
    ; ( "boundary functions"
      , [ test_case "get_min_key and get_max_key" `Quick (fun () ->
              run_test test_get_min_max_keys ) ] ) ]
