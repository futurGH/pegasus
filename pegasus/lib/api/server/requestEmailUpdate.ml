open Lexicons.Com.Atproto.Server.RequestEmailUpdate.Main

let request_email_update ?pending_email (actor : Data_store.Types.actor) db =
  let did = actor.did in
  let token_required =
    Option.is_some actor.email_confirmed_at || Option.is_some pending_email
  in
  let%lwt () =
    if token_required then
      let%lwt () = Data_store.set_pending_email ~did ~pending_email db in
      let%lwt code =
        Auth_code.create ~purpose:Update_email ~did
          ~ttl_ms:(10 * Util.Time.minute) db
      in
      let to_email =
        (* if we're trying to change unconfirmed email, send confirmation to new email
           to avoid e.g. getting stuck with an invalid email address *)
        match (actor.email_confirmed_at, pending_email) with
        | None, Some pending_email ->
            pending_email
        | _ ->
            actor.email
      in
      Util.send_email_or_log ~recipients:[To to_email]
        ~subject:(Printf.sprintf "Confirm email change for %s" actor.handle)
        ~body:
          (Emails.EmailUpdate.make ~handle:actor.handle ~new_email:pending_email
             ~code )
    else Lwt.return_unit
  in
  Lwt.return token_required

let calc_key_did ctx = Some (Auth.get_authed_did_exn ctx.Xrpc.auth)

let handler =
  Xrpc.handler ~auth:Authorization
    ~rate_limits:
      [ Route
          { duration_ms= Util.Time.day
          ; points= 15
          ; calc_key= Some calc_key_did
          ; calc_points= None }
      ; Route
          { duration_ms= Util.Time.hour
          ; points= 5
          ; calc_key= Some calc_key_did
          ; calc_points= None } ]
    (fun {auth; db; _} ->
      Auth.assert_not_oauth auth ;
      let did = Auth.get_authed_did_exn auth in
      match%lwt Data_store.get_actor_by_identifier did db with
      | None ->
          Errors.internal_error ~msg:"actor not found" ()
      | Some actor ->
          let%lwt token_required = request_email_update actor db in
          Dream.json @@ Yojson.Safe.to_string
          @@ output_to_yojson {token_required} )
