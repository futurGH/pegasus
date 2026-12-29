open Lexicons.Com.Atproto.Space.GetRecord.Main

let handler =
  Common.read_handler (fun ctx ->
      let {space; repo; collection; rkey} : params =
        Xrpc.parse_query ctx.req params_of_yojson
      in
      let space = Common.parse_space space in
      Common.check_collection collection ;
      Common.check_rkey rkey ;
      let mac = Macs.parse_request ctx Record in
      Common.with_repo ctx space ~repo (fun store ->
          match%lwt
            Space.Store.read store (fun conn ->
                Space.Store.get_record conn space ~collection ~rkey )
          with
          | Some {cid; data= Some data; _} ->
              let%lwt mac = Macs.prepare ctx mac ~repo in
              let uri = Writes.record_uri space ~did:repo ~collection ~rkey in
              Common.respond
                ~headers:(Macs.record_headers mac ~uri ~cid)
                (output_to_yojson
                   { uri
                   ; cid= Cid.to_string cid
                   ; value= Common.record_to_yojson data } )
          | _ ->
              Errors.invalid_request ~name:"RecordNotFound" "record not found" ) )
