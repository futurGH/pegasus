open Lexicons.Com.Atproto.Repo.ApplyWrites.Main

let calc_write_points writes =
  List.fold_left
    (fun acc write ->
      acc + match write with Create _ -> 3 | Update _ -> 2 | Delete _ -> 1 )
    0 writes

let handler =
  Xrpc.handler ~auth:Authorization (fun ctx ->
      Xrpc.allow_large_json ctx.req ;
      let%lwt input = Xrpc.parse_body ctx.req input_of_yojson in
      let%lwt did = Xrpc.resolve_repo_did_authed ctx input.repo in
      (* apply rate limits after parsing body so we can count points accurately *)
      let points = calc_write_points input.writes in
      let _ =
        Xrpc.consume_shared_rate_limit ~name:"repo-write-hour" ~key:did ~points
      in
      let _ =
        Xrpc.consume_shared_rate_limit ~name:"repo-write-day" ~key:did ~points
      in
      (* check oauth scopes for each write operation *)
      List.iter
        (fun write ->
          match write with
          | Create {collection; _} ->
              Auth.assert_repo_scope ctx.auth ~collection
                ~action:Oauth.Scopes.Create
          | Update {collection; _} ->
              Auth.assert_repo_scope ctx.auth ~collection
                ~action:Oauth.Scopes.Update
          | Delete {collection; _} ->
              Auth.assert_repo_scope ctx.auth ~collection
                ~action:Oauth.Scopes.Delete )
        input.writes ;
      let%lwt validation_statuses =
        match input.validate with
        | Some true ->
            let budget = Record_validator.new_budget () in
            Lwt_list.map_s
              (fun w ->
                match w with
                | Create {collection; value; _} | Update {collection; value; _}
                  -> (
                  match%lwt
                    Record_validator.validate_record ~budget ~nsid:collection
                      ~record:value
                  with
                  | Ok () ->
                      Lwt.return (Some "valid")
                  | Error msg ->
                      Errors.invalid_request ("record validation failed: " ^ msg)
                  )
                | Delete _ ->
                    Lwt.return None )
              input.writes
        | Some false | None ->
            Lwt.return (List.map (fun _ -> Some "unknown") input.writes)
      in
      let repo_writes =
        List.map
          (fun w ->
            match
              w |> writes_item_to_yojson |> Repository.repo_write_of_yojson
            with
            | Ok write ->
                write
            | Error e ->
                Errors.invalid_request e )
          input.writes
      in
      let swap_commit = Repository.parse_swap "swapCommit" input.swap_commit in
      let%lwt repo = Repository.load did in
      let%lwt {commit= commit_cid, {rev; _}; results= aw_results} =
        Repository.apply_writes repo repo_writes swap_commit
      in
      let results =
        Option.some
        @@ List.map2
             (fun r status ->
               let item =
                 r |> Repository.apply_writes_result_to_yojson
                 |> results_item_of_yojson |> Result.get_ok
               in
               match item with
               | CreateResult cr ->
                   CreateResult {cr with validation_status= status}
               | UpdateResult ur ->
                   UpdateResult {ur with validation_status= status}
               | DeleteResult _ ->
                   item )
             aw_results validation_statuses
      in
      Dream.json @@ Yojson.Safe.to_string
      @@ output_to_yojson
           {commit= Some {cid= Cid.to_string commit_cid; rev}; results} )
