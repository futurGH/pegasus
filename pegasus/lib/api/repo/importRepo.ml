let rec stream_to_seq stream () =
  let%lwt chunk = Dream.read stream in
  match chunk with
  | None ->
      Lwt.return Lwt_seq.Nil
  | Some data ->
      Lwt.return (Lwt_seq.Cons (Bytes.of_string data, stream_to_seq stream))

let handler =
  Xrpc.handler ~auth:AuthorizationOrSession ~allow_deactivated:true (fun ctx ->
      Auth.assert_account_scope ctx.auth ~attr:Oauth.Scopes.Repo
        ~action:Oauth.Scopes.Manage ;
      let did = Auth.get_authed_did_exn ctx.auth in
      Util.Http.allow_body ctx.req ~max_size:Env.max_repo_import_size ;
      let bytes_stream = Dream.body_stream ctx.req in
      let car_stream = stream_to_seq bytes_stream in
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
      | Error Errors.PayloadTooLargeError ->
          raise Errors.PayloadTooLargeError
      | Error (Failure msg | Invalid_argument msg) ->
          Errors.invalid_request msg
      | Error (Repository.Keys_unavailable msg) ->
          Errors.internal_error ~msg ()
      | Error e when Errors.is_xrpc_error e ->
          Lwt.reraise e
      | Error e ->
          Errors.internal_error ~msg:(Printexc.to_string e) () )
