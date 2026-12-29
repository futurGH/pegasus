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
      Common.with_repo ctx space ~repo (fun store ->
          let%lwt records, is_last =
            Space.Store.read store (fun conn ->
                Space.Store.list_records_that_fit ?collection ?cursor
                  ~reverse:true
                  ~with_data:(exclude_values <> Some true)
                  conn space ~limit ~max_size:Common.max_page_size )
          in
          let cursor =
            if is_last then None
            else
              Option.map
                (fun ({path; _} : Space.Store.record) -> path)
                (Mist.Util.last records)
          in
          let pause = Common.pauses () in
          let view ({path; cid; data; _} : Space.Store.record) : record Lwt.t =
            let%lwt () = pause data in
            let collection, rkey = Option.get (Space.Store.split_path path) in
            Lwt.return
              { collection
              ; rkey
              ; cid= Cid.to_string cid
              ; value= Option.map Common.record_to_yojson data }
          in
          let%lwt records = Lwt_list.map_s view records in
          Common.respond (output_to_yojson {cursor; records}) ) )
