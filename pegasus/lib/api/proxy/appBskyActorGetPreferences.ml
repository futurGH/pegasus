let handler =
  Xrpc.handler ~auth:Authorization (fun {req; db; auth} ->
      Auth.assert_preferences_scope auth req
        ~lxm:"app.bsky.actor.getPreferences" ;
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
           (Yojson.Safe.to_string preferences) )
