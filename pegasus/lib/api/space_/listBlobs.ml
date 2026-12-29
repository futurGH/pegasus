open Lexicons.Com.Atproto.Space.ListBlobs.Main

let handler =
  Common.read_handler (fun ctx ->
      let {space; repo; limit; cursor} : params =
        Xrpc.parse_query ctx.req params_of_yojson
      in
      let space = Common.parse_space space in
      let limit = Common.parse_limit limit ~default:500 ~max:1000 in
      let cursor =
        Common.parse_cursor
          (fun cursor ->
            Cid.of_string cursor |> Result.to_option |> Option.map Cid.to_string )
          cursor
      in
      Common.with_repo ctx space ~repo (fun store ->
          let%lwt cids =
            Space.Store.read store (fun conn ->
                Space.Store.list_blobs ?cursor conn space ~limit )
          in
          let cids = List.map Cid.to_string cids in
          let cursor =
            if List.length cids < limit then None else Mist.Util.last cids
          in
          Common.respond (output_to_yojson {cursor; cids}) ) )
