let handler =
  Xrpc.handler ~auth:AuthorizationOrSession ~allow_deactivated:true (fun ctx ->
      Auth.assert_account_scope ctx.auth ~attr:Oauth.Scopes.Repo
        ~action:Oauth.Scopes.Manage ;
      let did = Auth.get_authed_did_exn ctx.auth in
      Space.Spool.with_place did ~for_app:(Auth.is_oauth ctx.auth)
      @@ fun () ->
      Util.Http.allow_body ctx.req ~max_size:Env.max_repo_import_size ;
      let car_stream =
        Util.Http.body_chunks ctx.req ~what:"repository"
          ~max_stall:!Space.Archive.max_stall
          ~max_duration:!Space.Archive.max_duration
      in
      let%lwt repo = Repository.load did in
      let before_replacing ~record_count:_ _ =
        Auth.assert_sender_unchanged ctx.req
      in
      let%lwt result =
        Repository.import_car ~before_replacing repo car_stream
      in
      match result with
      | Ok _ ->
          Dream.empty `OK
      | Error (Failure msg | Invalid_argument msg) ->
          Errors.invalid_request msg
      | Error (Repository.Keys_unavailable msg) ->
          Errors.internal_error ~msg ()
      | Error e when Errors.is_xrpc_error e ->
          Lwt.reraise e
      | Error e ->
          Errors.internal_error ~msg:(Incoming_repo.explain_error e) () )
