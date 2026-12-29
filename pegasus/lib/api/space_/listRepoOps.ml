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
      Common.with_repo ctx space ~repo (fun store ->
          let%lwt found =
            Space.Store.read store (fun conn ->
                match%lwt Space.Store.get_repo conn space with
                | None ->
                    Lwt.return_none
                | Some state ->
                    let%lwt page =
                      Space.Store.list_ops_that_fit ?since ?after conn space
                        ~limit
                        ~with_data:(exclude_values <> Some true)
                        ~max_size:Common.max_page_size
                    in
                    Lwt.return_some (state, page) )
          in
          match found with
          | None ->
              Common.repo_not_found repo
          | Some (state, (ops, is_last)) ->
              let%lwt mac = Macs.prepare ctx mac ~repo in
              let pause = Common.pauses () in
              let view ({rev; path; cid; prev; data; _} : Space.Store.op) :
                  op_entry Lwt.t =
                let%lwt () = pause data in
                let collection, rkey =
                  Option.get (Space.Store.split_path path)
                in
                Lwt.return
                  { rev
                  ; collection
                  ; rkey
                  ; cid= Option.map Cid.to_string cid
                  ; prev= Option.map Cid.to_string prev
                  ; value= Option.map Common.record_to_yojson data }
              in
              let%lwt entries = Lwt_list.map_s view ops in
              let cursor =
                if is_last then None
                else Option.map format_cursor (Mist.Util.last ops)
              in
              let commit = Macs.commit_of_repo space ~repo state in
              Common.respond
                ~headers:(Macs.commit_headers mac commit)
                (output_to_yojson
                   {ops= entries; commit= Macs.view_commit commit; cursor} ) ) )
