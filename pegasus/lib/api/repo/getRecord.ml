open Lexicons.Com.Atproto.Repo.GetRecord.Main

let handler =
  Xrpc.handler (fun ctx ->
      let input = Xrpc.parse_query ctx.req params_of_yojson in
      let%lwt input_did =
        Lwt_result.catch @@ fun () -> Xrpc.resolve_repo_did ctx input.repo
      in
      match input_did with
      | Ok input_did ->
          let uri =
            Util.Syntax.make_at_uri ~repo:input_did ~collection:input.collection
              ~rkey:input.rkey ~fragment:None
          in
          let%lwt repo = Repository.load ~ensure_active:true input_did in
          let path = input.collection ^ "/" ^ input.rkey in
          let view _ : User_store.Types.stored_record -> _ = function
            | Stored ({cid; _} as record)
              when input.cid = None || input.cid = Some (Cid.to_string cid) ->
                output_to_yojson
                  {uri; cid= Some (Cid.to_string cid); value= `Null}
                |> Record_response.entry_of_json ~record
                |> Option.some
            | Too_large ->
                Record_response.too_large ()
            | Stored _ | Not_found ->
                None
          in
          let%lwt entries =
            Util.Sqlite.use_pool repo.db.db (fun conn ->
                Record_response.read_repo_with conn view [path] ~always:0
                  ~max_size:Record_response.max_small )
          in
          Record_response.create ctx [path] ~entries
            ~read:(Record_response.read_repo ctx repo.db view)
          |> Record_response.respond ~not_found:(fun () ->
              Errors.invalid_request ~name:"RecordNotFound"
                ("could not find record " ^ uri) )
      | Error _ -> (
          let%lwt input_did =
            if String.starts_with ~prefix:"did:" input.repo then
              Lwt.return input.repo
            else
              match%lwt Id_resolver.Handle.resolve input.repo with
              | Ok did ->
                  Lwt.return did
              | Error _ ->
                  Errors.invalid_request "failed to resolve repo"
          in
          let%lwt pds =
            match%lwt Id_resolver.Did.resolve input_did with
            | Ok doc -> (
                Lwt.return
                @@
                match
                  Id_resolver.Did.Document.get_service doc "#atproto_pds"
                with
                | Some service ->
                    service
                | None ->
                    Errors.invalid_request "failed to resolve repo pds" )
            | Error _ ->
                Errors.invalid_request "failed to resolve repo did document"
          in
          if pds = Env.host_endpoint then
            Errors.internal_error ~name:"RecordNotFound"
              ~msg:("could not resolve user " ^ input.repo)
              () ;
          try%lwt
            Remote_record.respond ~pds ~did:input_did
              ~collection:input.collection ~rkey:input.rkey
          with _ ->
            Errors.internal_error ~name:"RecordNotFound"
              ~msg:
                ( "could not find record "
                ^ Util.Syntax.make_at_uri ~repo:input.repo
                    ~collection:input.collection ~rkey:input.rkey ~fragment:None
                )
              () ) )
