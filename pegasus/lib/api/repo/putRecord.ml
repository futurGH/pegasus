open Lexicons.Com.Atproto.Repo.PutRecord.Main

let calc_key_did ctx = Some (Auth.get_authed_did_exn ctx.Xrpc.auth)

let calc_points_put _ctx = 2

type plan = Unchanged of Cid.t | Write of Repository.repo_write

let plan ~collection ~rkey ~(value : Repository.Lex.repo_record)
    ~(existing : Cid.t option) ~(swap_record : Cid.t option)
    ~(swap_commit : Cid.t option) ~(current_commit : Cid.t option) : plan =
  let new_cid, _ =
    Repository.Lex.to_cbor_block
      (`LexMap (Repository.record_with_type collection value))
  in
  let matches expected actual =
    match expected with None -> true | Some e -> Cid.equal e actual
  in
  match existing with
  | Some existing_cid
    when Cid.equal existing_cid new_cid
         && matches swap_record existing_cid
         && Option.fold ~none:(swap_commit = None) ~some:(matches swap_commit)
              current_commit ->
      Unchanged existing_cid
  | _ -> (
    match (swap_record, existing) with
    | Some _, _ | None, Some _ ->
        Write
          (Update
             { type'= Repository.Write_op.update
             ; collection
             ; rkey
             ; value
             ; swap_record } )
    | None, None ->
        Write
          (Create
             { type'= Repository.Write_op.create
             ; collection
             ; rkey= Some rkey
             ; value } ) )

let handler =
  Xrpc.handler ~auth:Authorization
    ~rate_limits:
      [ Shared
          { name= "repo-write-hour"
          ; calc_key= Some calc_key_did
          ; calc_points= Some calc_points_put }
      ; Shared
          { name= "repo-write-day"
          ; calc_key= Some calc_key_did
          ; calc_points= Some calc_points_put } ]
    (fun ctx ->
      Xrpc.allow_large_json ctx.req ;
      let%lwt input = Xrpc.parse_body ctx.req input_of_yojson in
      (* assert create and update because we don't know which will end up happening *)
      Auth.assert_repo_scope ctx.auth ~collection:input.collection
        ~action:Oauth.Scopes.Create ;
      Auth.assert_repo_scope ctx.auth ~collection:input.collection
        ~action:Oauth.Scopes.Update ;
      let%lwt did = Xrpc.resolve_repo_did_authed ctx input.repo in
      let%lwt validation_status =
        match input.validate with
        | Some true -> (
          match%lwt
            Record_validator.(validate_record ~budget:(new_budget ()))
              ~nsid:input.collection ~record:input.record
          with
          | Ok () ->
              Lwt.return "valid"
          | Error msg ->
              Errors.invalid_request ("record validation failed: " ^ msg) )
        | Some false | None ->
            Lwt.return "unknown"
      in
      let value =
        match Repository.Lex.repo_record_of_yojson input.record with
        | Ok value ->
            value
        | Error e ->
            Errors.invalid_request ("invalid record: " ^ e)
      in
      let swap_record = Repository.parse_swap "swapRecord" input.swap_record in
      let swap_commit = Repository.parse_swap "swapCommit" input.swap_commit in
      let%lwt repo = Repository.load did in
      let path = input.collection ^ "/" ^ input.rkey in
      let respond ~uri ~cid ~commit =
        (* an omitted commit is left out rather than sent as null *)
        let fields =
          match
            output_to_yojson
              { uri
              ; cid= Cid.to_string cid
              ; commit
              ; validation_status= Some validation_status }
          with
          | `Assoc fields ->
              List.filter (fun (k, v) -> not (k = "commit" && v = `Null)) fields
          | _ ->
              []
        in
        Dream.json @@ Yojson.Safe.to_string (`Assoc fields)
      in
      match%lwt
        Repository.apply_planned_writes repo
          (fun ~current_commit ->
            let%lwt existing = Repository.get_record_cid repo path in
            match
              plan ~collection:input.collection ~rkey:input.rkey ~value
                ~existing ~swap_record ~swap_commit
                ~current_commit:(Some current_commit)
            with
            | Unchanged cid ->
                Lwt.return_error cid
            | Write write ->
                Lwt.return_ok [write] )
          swap_commit
      with
      | Error unchanged_cid ->
          respond
            ~uri:(Format.sprintf "at://%s/%s" did path)
            ~cid:unchanged_cid ~commit:None
      | Ok {commit= commit_cid, {rev; _}; results} -> (
        match List.hd results with
        | Create {uri; cid; _} | Update {uri; cid; _} ->
            respond ~uri ~cid ~commit:(Some {cid= Cid.to_string commit_cid; rev})
        | _ ->
            Errors.invalid_request "unexpected delete result" ) )
