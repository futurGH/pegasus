let handler =
  Xrpc.handler ~auth:Authorization ~allow_deactivated:true ~is_passed_on:true
    (fun ({req; auth; db} as ctx) ->
      if Auth.is_for_other_appview req then Xrpc.service_proxy ctx
      else (
        Auth.assert_preferences_scope auth ~lxm:"app.bsky.actor.putPreferences" ;
        let did = Auth.get_authed_did_exn auth in
        Xrpc.allow_large_json req ;
        let%lwt body = Dream.body req in
        let prefs =
          match Json_input.of_string body with
          | `Assoc [("preferences", `List prefs)] ->
              prefs
          | _ | (exception (Yojson.Json_error _ | Json_input.Too_deep _)) ->
              Errors.invalid_request "invalid request body"
        in
        let%lwt () = Auth.assert_sender_unchanged req in
        let%lwt () = Data_store.put_preferences ~did ~prefs:(`List prefs) db in
        Dream.empty `OK ) )
