open Lexicons.Com.Atproto.Space.ApplyWrites
open Main

let max_writes = 200

let points = function Create _ -> 3 | Update _ -> 2 | Delete _ -> 1

let permission : writes_item -> Common.write = function
  | Create {collection; _} ->
      (Create, collection)
  | Update {collection; _} ->
      (Update, collection)
  | Delete {collection; _} ->
      (Delete, collection)

let check = function
  | Create {collection; rkey; _} ->
      Writes.check_collection collection ;
      Option.iter Common.check_rkey rkey
  | Update {collection; rkey; _} | Delete {collection; rkey} ->
      Writes.check_collection collection ;
      Common.check_rkey rkey

(* what to store, and the result once it has been *)
let prepare ~did ~space ~budget ~validate ~next_rkey write :
    (Space.Store.write * (Cid.t option -> results_item)) Lwt.t =
  let prepare_value ~collection ~rkey value =
    (* others get their turn in between, since large records take a while *)
    let%lwt () = Lwt.pause () in
    let%lwt {record; validation_status} =
      Writes.prepare_value ~budget ~collection ~rkey ~validate value
    in
    let uri = Writes.record_uri space ~did ~collection ~rkey in
    Lwt.return (record, uri, validation_status)
  in
  let show_cid cid = Cid.to_string (Option.get cid) in
  match write with
  | Create {collection; rkey; value} ->
      let rkey = Option.value rkey ~default:(next_rkey ()) in
      let%lwt value, uri, validation_status =
        prepare_value ~collection ~rkey value
      in
      Lwt.return
        ( Space.Store.Create {collection; rkey; value}
        , fun cid -> CreateResult {uri; cid= show_cid cid; validation_status} )
  | Update {collection; rkey; value} ->
      let%lwt value, uri, validation_status =
        prepare_value ~collection ~rkey value
      in
      Lwt.return
        ( Space.Store.Update {collection; rkey; value}
        , fun cid -> UpdateResult {uri; cid= show_cid cid; validation_status} )
  | Delete {collection; rkey} ->
      Lwt.return
        (Space.Store.Delete {collection; rkey}, fun _ -> DeleteResult ())

let handler =
  Common.handler (fun ctx ->
      Xrpc.allow_large_json ctx.req ;
      let%lwt {space; repo; validate; writes} =
        Xrpc.parse_body ctx.req input_of_yojson
      in
      let space = Common.parse_space space in
      let did = Common.assert_own_repo ctx repo in
      if List.compare_length_with writes max_writes > 0 then
        Errors.invalid_request
          (Printf.sprintf "too many writes, the most is %d" max_writes) ;
      Common.consume_rate_limits "space-write" ~did
        ~points:(List.fold_left (fun sum write -> sum + points write) 0 writes) ;
      List.iter check writes ;
      let%lwt () =
        Common.assert_writes ctx space (List.map permission writes)
      in
      let last_rkey = ref None in
      (* they're made faster than the clock can tell apart *)
      let next_rkey () =
        let rkey = Mist.Tid.next !last_rkey in
        last_rkey := Some rkey ;
        rkey
      in
      let budget = Record_validator.new_budget () in
      let%lwt prepared =
        Lwt_list.map_s (prepare ~did ~space ~budget ~validate ~next_rkey) writes
      in
      let store_writes, results = List.split prepared in
      let%lwt commit =
        Common.transact ctx ~did (fun tx ->
            Space.Store.apply_writes tx space store_writes )
      in
      let results =
        match commit with
        | None ->
            []
        | Some {cids; _} ->
            Common.request_kem_key ctx ~did ;
            List.map2 (fun result cid -> result cid) results cids
      in
      Common.respond (output_to_yojson {results= Some results}) )
