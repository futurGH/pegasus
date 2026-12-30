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
      let path = collection ^ "/" ^ rkey in
      let uri = Writes.record_uri space ~did:repo ~collection ~rkey in
      let view cid : User_store.Types.stored_record -> _ = function
        | Stored record ->
            output_to_yojson {uri; cid= Cid.to_string cid; value= `Null}
            |> Record_response.entry_of_json ~record
            |> Option.some
        | Too_large ->
            Record_response.too_large ()
        | Not_found ->
            None
      in
      let find cid = Some (path, Some cid) in
      let rec respond ~attempts =
        let%lwt headers, response =
          Common.with_repo ctx space ~repo (fun store ->
              let%lwt found =
                Space.Store.read store (fun conn ->
                    let%lwt cids =
                      Space.Store.get_record_cids conn space [path]
                    in
                    match Mist.Lex.String_map.find_opt path cids with
                    | None ->
                        Lwt.return_none
                    | Some cid ->
                        let%lwt entries =
                          Common.read_records_with conn space ~find ~view [cid]
                            ~always:0 ~max_size:Record_response.max_small
                        in
                        Lwt.return_some (cid, entries) )
              in
              match found with
              | None ->
                  Errors.invalid_request ~name:"RecordNotFound"
                    "record not found"
              | Some (cid, entries) ->
                  let%lwt mac = Macs.prepare ctx mac ~repo in
                  Lwt.return
                    ( Macs.record_headers mac ~uri ~cid
                    , Record_response.create ctx [cid] ~entries
                        ~read:(Common.read_records ctx space ~repo ~find ~view)
                    ) )
        in
        Record_response.respond ~headers response ~not_found:(fun () ->
            (* the headers are for the one that was there before *)
            if attempts > 1 then respond ~attempts:(attempts - 1)
            else failwith "the record keeps changing" )
      in
      respond ~attempts:5 )
