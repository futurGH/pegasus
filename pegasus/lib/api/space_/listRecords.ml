open Lexicons.Com.Atproto.Space.ListRecords
open Main

(* in bytes, as they're stored. a page has fewer records than it was asked for if
   they'd be larger than this together *)
let max_page_size = 2 * 1024 * 1024

let split_path path =
  match String.split_on_char '/' path with
  | [collection; rkey]
    when Util.Syntax.is_nsid collection && Util.Syntax.is_record_key rkey ->
      Some (collection, rkey)
  | _ ->
      None

let handler =
  Common.handler (fun ctx ->
      let {space; repo; collection; limit; cursor; exclude_values} =
        Xrpc.parse_query ctx.req params_of_yojson
      in
      let space = Common.parse_space space in
      Option.iter Common.check_collection collection ;
      let limit = Common.parse_limit limit ~default:50 ~max:1000 in
      let%lwt store = Common.open_repo ctx space ~repo in
      (* the path of the last record *)
      let cursor =
        Common.parse_cursor
          (fun path -> Option.map (Fun.const path) (split_path path))
          cursor
      in
      let with_data = exclude_values <> Some true in
      let%lwt records, is_last =
        Space.Store.read store (fun conn ->
            let%lwt count =
              if with_data then
                Space.Store.count_records_that_fit ?collection ?cursor conn
                  space ~limit ~max_size:max_page_size
              else Lwt.return limit
            in
            let%lwt records =
              Space.Store.list_records ?collection ?cursor ~reverse:true
                ~with_data conn space ~limit:count
            in
            Lwt.return (records, List.length records < count) )
      in
      let cursor =
        if is_last then None
        else
          Option.map
            (fun ({path; _} : Space.Store.record) -> path)
            (Mist.Util.last records)
      in
      let unpaused = ref 0 in
      let view ({path; cid; data; _} : Space.Store.record) : record Lwt.t =
        (* others get their turn in between, since large records take a while *)
        unpaused := !unpaused + Option.fold data ~none:0 ~some:Bytes.length ;
        let%lwt () =
          if !unpaused < 65536 then Lwt.return_unit
          else (
            unpaused := 0 ;
            Lwt.pause () )
        in
        let collection, rkey = Option.get (split_path path) in
        Lwt.return
          { collection
          ; rkey
          ; cid= Cid.to_string cid
          ; value= Option.map Common.record_to_yojson data }
      in
      let%lwt records = Lwt_list.map_s view records in
      Common.respond (output_to_yojson {cursor; records}) )
