open Lexicons.Com.Atproto.Repo.ListRecords
open Main

let handler =
  Xrpc.handler (fun ctx ->
      let input = Xrpc.parse_query ctx.req params_of_yojson in
      let limit =
        match input.limit with
        | Some limit when limit > 0 && limit <= 100 ->
            limit
        | _ ->
            100
      in
      let%lwt input_did = Xrpc.resolve_repo_did ctx input.repo in
      let%lwt {db; _} = Repository.load ~ensure_active:true input_did in
      let view path : User_store.Types.stored_record -> _ = function
        | Stored ({cid; _} as record) ->
            let uri = "at://" ^ input_did ^ "/" ^ path in
            record_to_yojson {uri; cid= Cid.to_string cid; value= `Null}
            |> Record_response.entry_of_json ~record
            |> Option.some
        | Too_large ->
            Record_response.log_too_large path ~did:input_did ;
            None
        | Not_found ->
            None
      in
      (* all of the records are read here, unless they're large *)
      let%lwt page, entries =
        Util.Sqlite.use_pool db.db (fun conn ->
            let open Lwt_result.Syntax in
            let* page =
              User_store.list_records input.collection conn ~limit
                ?cursor:input.cursor ?reverse:input.reverse
            in
            let* entries =
              Record_response.read_repo_with conn view (List.map fst page)
                ~always:0 ~max_size:Record_response.max_small
            in
            Lwt.return_ok (page, entries) )
      in
      let cursor =
        match Mist.Util.last page with
        | Some (path, since) when List.length page = limit ->
            Some (since ^ path)
        | _ ->
            None
      in
      Record_response.create ctx (List.map fst page) ~entries
        ~around:(output_to_yojson {cursor; records= []}, "records")
        ~read:(Record_response.read_repo ctx db view)
      |> Record_response.respond )
