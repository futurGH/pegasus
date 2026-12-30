open Lexicons.Com.Atproto.Space.ListRepoOps
open Main

(* the rev and index of the last operation on a page *)
let format_cursor ({rev; idx; _} : Space.Store.op) =
  Printf.sprintf "%s/%d" rev idx

let parse_cursor cursor =
  match String.split_on_char '/' cursor with
  | [rev; idx] when Mist.Tid.is_valid rev -> (
    match int_of_string_opt idx with
    (* there's only one way to write each number *)
    | Some n when n >= 0 && string_of_int n = idx ->
        Some (rev, n)
    | _ ->
        None )
  | _ ->
      None

let handler =
  Common.read_handler (fun ctx ->
      let {space; repo; since; limit; cursor; exclude_values} =
        Xrpc.parse_query ctx.req params_of_yojson
      in
      let space = Common.parse_space space in
      Option.iter
        (fun since ->
          if not (Mist.Tid.is_valid since) then
            Errors.invalid_request "since has to be a tid" )
        since ;
      let limit = Common.parse_limit limit ~default:100 ~max:1000 in
      let after = Common.parse_cursor parse_cursor cursor in
      let mac = Macs.parse_request ctx Commit in
      let with_values = exclude_values <> Some true in
      let view_op ({rev; path; cid; prev; _} : Space.Store.op) record =
        let collection, rkey = Option.get (Space.Store.split_path path) in
        op_entry_to_yojson
          { rev
          ; collection
          ; rkey
          ; cid= Option.map Cid.to_string cid
          ; prev= Option.map Cid.to_string prev
          ; value= None }
        |> Record_response.entry_of_json ?record
        |> Option.some
      in
      let view op : User_store.Types.stored_record -> _ = function
        | Stored record ->
            view_op op (Some record)
        | Too_large ->
            Record_response.log_too_large op.path ~did:repo ;
            view_op op None
        | Not_found ->
            view_op op None
      in
      (* only if it hasn't changed since *)
      let find ({path; cid; _} : Space.Store.op) =
        Option.map (fun _ -> (path, cid)) cid
      in
      let%lwt headers, response =
        Common.with_repo ctx space ~repo (fun store ->
            let%lwt found =
              Space.Store.read store (fun conn ->
                  match%lwt Space.Store.get_repo conn space with
                  | None ->
                      Lwt.return_none
                  | Some state ->
                      let max_size =
                        if with_values then Some Common.max_page_size else None
                      in
                      let%lwt ops, is_last =
                        Space.Store.list_ops_that_fit ?since ?after
                          ~with_data:false ?max_size conn space ~limit
                      in
                      let%lwt entries =
                        if with_values then
                          Common.read_records_with conn space ~find ~view ops
                            ~always:0 ~max_size:Record_response.max_small
                        else
                          Lwt.return (List.map (fun op -> view_op op None) ops)
                      in
                      Lwt.return_some (state, ops, is_last, entries) )
            in
            match found with
            | None ->
                Common.repo_not_found repo
            | Some (state, ops, is_last, entries) ->
                let%lwt mac = Macs.prepare ctx mac ~repo in
                let cursor =
                  if is_last then None
                  else Option.map format_cursor (Mist.Util.last ops)
                in
                let commit = Macs.commit_of_repo space ~repo state in
                let around =
                  output_to_yojson
                    {ops= []; commit= Macs.view_commit commit; cursor}
                in
                Lwt.return
                  ( Macs.commit_headers mac commit
                  , Record_response.create ctx ops ~entries
                      ~around:(around, "ops")
                      ~read:(Common.read_records ctx space ~repo ~find ~view) ) )
      in
      Record_response.respond ~headers response )
