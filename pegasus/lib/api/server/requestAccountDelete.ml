let request_account_delete (actor : Data_store.Types.actor) db =
  let%lwt code =
    Auth_code.create ~purpose:Delete_account ~did:actor.did
      ~ttl_ms:(15 * Util.Time.minute) db
  in
  let%lwt spaces = Space.Store.count_own_spaces actor.did in
  Util.send_email_or_log ~recipients:[To actor.email]
    ~subject:(Printf.sprintf "Account deletion request for %s" actor.handle)
    ~body:
      (Emails.AccountDelete.make ~handle:actor.handle ~code ~spaces
         ~is_active:(actor.deactivated_at = None) )

let calc_key_did ctx = Some (Auth.get_authed_did_exn ctx.Xrpc.auth)

(* also for an account whose move here wasn't finished, or it couldn't start again *)
let handler =
  Xrpc.handler ~auth:Authorization ~allow_deactivated:true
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
          let%lwt () = request_account_delete actor db in
          Dream.empty `OK )
