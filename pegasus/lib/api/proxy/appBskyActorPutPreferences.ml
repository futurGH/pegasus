let handler =
  Xrpc.handler ~auth:Authorization (fun ({req; auth; db} as ctx) ->
      if Auth.is_for_other_appview req then Xrpc.service_proxy ctx
      else (
        Auth.assert_preferences_scope auth ~lxm:"app.bsky.actor.putPreferences" ;
        let did = Auth.get_authed_did_exn auth in
        Xrpc.allow_large_json req ;
        let%lwt body = Dream.body req in
        let prefs =
          match Yojson.Safe.from_string body with
          | `Assoc [("preferences", `List prefs)] ->
              prefs
          | _ ->
              Errors.invalid_request "invalid request body"
        in
        let%lwt () = Data_store.put_preferences ~did ~prefs:(`List prefs) db in
        Dream.empty `OK ) )
