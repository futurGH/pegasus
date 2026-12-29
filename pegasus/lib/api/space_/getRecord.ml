open Lexicons.Com.Atproto.Space.GetRecord.Main

let handler =
  Common.handler (fun ctx ->
      let {space; repo; collection; rkey} : params =
        Xrpc.parse_query ctx.req params_of_yojson
      in
      let space = Common.parse_space space in
      Common.check_collection collection ;
      Common.check_rkey rkey ;
      let%lwt store = Common.open_repo ctx space ~repo in
      match%lwt
        Space.Store.read store (fun conn ->
            Space.Store.get_record conn space ~collection ~rkey )
      with
      | Some {cid; data= Some data; _} ->
          Common.respond
            (output_to_yojson
               { uri= Writes.record_uri space ~did:repo ~collection ~rkey
               ; cid= Cid.to_string cid
               ; value= Common.record_to_yojson data } )
      | _ ->
          Errors.invalid_request ~name:"RecordNotFound" "record not found" )
