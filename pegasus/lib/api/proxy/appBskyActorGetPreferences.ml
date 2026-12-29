let handler =
  Xrpc.handler ~auth:Authorization ~allow_deactivated:true ~is_passed_on:true
    (fun ({req; db; auth} as ctx) ->
      if Auth.is_for_other_appview req then Xrpc.service_proxy ctx
      else (
        Auth.assert_preferences_scope auth ~lxm:"app.bsky.actor.getPreferences" ;
        let did = Auth.get_authed_did_exn auth in
        let%lwt preferences =
          match%lwt Data_store.get_actor_by_identifier did db with
          | Some actor ->
              Lwt.return actor.preferences
          | None ->
              Errors.internal_error ()
        in
        (* skip yojson roundtrip because that would strip extra properties *)
        Dream.json
        @@ Format.sprintf {|{ "preferences": %s }|}
             (Yojson.Safe.to_string preferences) ) )
