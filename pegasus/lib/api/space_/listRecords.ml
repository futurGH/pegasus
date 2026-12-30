open Lexicons.Com.Atproto.Space.ListRecords
open Main

let handler =
  Common.read_handler (fun ctx ->
      let {space; repo; collection; limit; cursor; exclude_values} =
        Xrpc.parse_query ctx.req params_of_yojson
      in
      let space = Common.parse_space space in
      Option.iter Common.check_collection collection ;
      let limit = Common.parse_limit limit ~default:50 ~max:1000 in
      (* the path of the last record *)
      let cursor =
        Common.parse_cursor
          (fun path -> Option.map (Fun.const path) (Space.Store.split_path path))
          cursor
      in
      let with_values = exclude_values <> Some true in
      let view_cid path cid : record =
        let collection, rkey = Option.get (Space.Store.split_path path) in
        {collection; rkey; cid= Cid.to_string cid; value= None}
      in
      let view path : User_store.Types.stored_record -> _ = function
        | Stored ({cid; _} as record) ->
            record_to_yojson (view_cid path cid)
            |> Record_response.entry_of_json ~record
            |> Option.some
        | Too_large ->
            Record_response.log_too_large path ~did:repo ;
            None
        | Not_found ->
            None
      in
      let find path = Some (path, None) in
      let%lwt page, is_last, entries =
        Common.with_repo ctx space ~repo (fun store ->
            Space.Store.read store (fun conn ->
                let max_size =
                  if with_values then Some Common.max_page_size else None
                in
                let%lwt page, is_last =
                  Space.Store.list_records_that_fit ?collection ?cursor
                    ~reverse:true ~with_data:false ?max_size conn space ~limit
                in
                let%lwt entries =
                  if with_values then
                    List.map (fun ({path; _} : Space.Store.record) -> path) page
                    |> Common.read_records_with conn space ~find ~view ~always:0
                         ~max_size:Record_response.max_small
                  else
                    Lwt.return
                      (List.map
                         (fun ({path; cid; _} : Space.Store.record) ->
                           record_to_yojson (view_cid path cid)
                           |> Record_response.entry_of_json |> Option.some )
                         page )
                in
                Lwt.return (page, is_last, entries) ) )
      in
      let paths =
        List.map (fun ({path; _} : Space.Store.record) -> path) page
      in
      let cursor = if is_last then None else Mist.Util.last paths in
      Record_response.create ctx paths ~entries
        ~around:(output_to_yojson {cursor; records= []}, "records")
        ~read:(Common.read_records ctx space ~repo ~find ~view)
      |> Record_response.respond )
