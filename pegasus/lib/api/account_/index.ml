let has_valid_email_change_code (actor : Data_store.Types.actor) db =
  match actor.pending_email with
  | Some _ ->
      Auth_code.is_pending ~purpose:Update_email ~did:actor.did db
  | None ->
      Lwt.return_false

(* what someone tried to do on this page when it was for another account, for the
   message about that. [name] is that account's *)
let describe_action action name =
  match action with
  | "save" ->
      "update " ^ name ^ "'s handle"
  | "reactivate" ->
      "reactivate " ^ name
  | "deactivate" ->
      "deactivate " ^ name
  | "request_delete" | "confirm_delete" ->
      "delete " ^ name
  | "request_email_change" | "confirm_email_change" ->
      "change " ^ name ^ "'s email address"
  | "request_email_confirmation" | "confirm_email_confirmation" ->
      "confirm " ^ name ^ "'s email address"
  | _ ->
      "make this change for " ^ name

let get_handler =
  Xrpc.handler (fun ctx ->
      match%lwt Session.Raw.get_current_did ctx.req with
      | None ->
          Dream.redirect ctx.req "/account/login"
      | Some did -> (
          let%lwt current_user, logged_in_users =
            Session.list_logged_in_actors ctx.req ctx.db
          in
          match%lwt Data_store.get_actor_by_identifier did ctx.db with
          | None ->
              Dream.redirect ctx.req "/account/login"
          | Some actor ->
              let current_user =
                Option.value
                  ~default:
                    {did= actor.did; handle= actor.handle; avatar_data_uri= None}
                  current_user
              in
              let csrf_token = Dream.csrf_token ctx.req in
              let deactivated = actor.deactivated_at <> None in
              let email_confirmed = actor.email_confirmed_at <> None in
              let%lwt email_confirmation_pending =
                Auth_code.is_pending ~purpose:Confirm_email ~did ctx.db
              in
              let%lwt email_change_pending =
                has_valid_email_change_code actor ctx.db
              in
              let pending_email = actor.pending_email in
              let%lwt delete_pending =
                Auth_code.is_pending ~purpose:Delete_account ~did ctx.db
              in
              let%lwt spaces = Space.Store.count_own_spaces did in
              let%lwt error =
                Session.get_page_error ~describe_action ~current:current_user
                  ~logged_in:logged_in_users ctx.req ctx.db
              in
              Util.Html.render_page ~title:"Account"
                (module Frontend.AccountPage)
                ~props:
                  { current_user
                  ; logged_in_users
                  ; csrf_token
                  ; handle= actor.handle
                  ; new_handle= None
                  ; email= actor.email
                  ; deactivated
                  ; email_confirmed
                  ; email_confirmation_pending
                  ; email_change_pending
                  ; pending_email
                  ; delete_pending
                  ; spaces
                  ; error
                  ; show_migrate_link= false
                  ; success= None } ) )

(* the page's dialogs show this as their error *)
let refuse reason = Errors.invalid_request reason

(* the dialogs send their requests without leaving the page. the other forms load
   it again *)
let is_from_dialog = function
  | None | Some ("save" | "reactivate" | "deactivate") ->
      false
  | Some _ ->
      true

let post_handler =
  Xrpc.handler (fun ctx ->
      let%lwt form = Dream.form ctx.req in
      let action =
        match form with
        | `Ok fields
        | `Expired (fields, _)
        | `Wrong_session fields
        | `Invalid_token fields
        | `Missing_token fields
        | `Many_tokens fields ->
            List.assoc_opt "action" fields
        | `Wrong_content_type ->
            None
      in
      let sign_in () =
        if is_from_dialog action then
          refuse
            "You're signed out, so nothing was changed. Reload the page to \
             sign in again."
        else Dream.redirect ctx.req "/account/login"
      in
      match%lwt Session.Raw.get_current_did ctx.req with
      | None ->
          sign_in ()
      | Some did -> (
          let%lwt current_user, logged_in_users =
            Session.list_logged_in_actors ctx.req ctx.db
          in
          match%lwt Data_store.get_actor_by_identifier did ctx.db with
          | None ->
              sign_in ()
          | Some actor -> (
              let current_user =
                Option.value
                  ~default:
                    {did= actor.did; handle= actor.handle; avatar_data_uri= None}
                  current_user
              in
              let csrf_token = Dream.csrf_token ctx.req in
              let render_page ?status ?error ?(show_migrate_link = false)
                  ?success ?new_handle () =
                let%lwt actor_opt =
                  Data_store.get_actor_by_identifier did ctx.db
                in
                let actor = Option.get actor_opt in
                let deactivated = actor.deactivated_at <> None in
                let email_confirmed = actor.email_confirmed_at <> None in
                let%lwt email_confirmation_pending =
                  Auth_code.is_pending ~purpose:Confirm_email ~did ctx.db
                in
                let%lwt email_change_pending =
                  has_valid_email_change_code actor ctx.db
                in
                let pending_email = actor.pending_email in
                let%lwt delete_pending =
                  Auth_code.is_pending ~purpose:Delete_account ~did ctx.db
                in
                let%lwt spaces = Space.Store.count_own_spaces did in
                (* the handle can have been changed just now *)
                let update_user (user : Session.actor) =
                  if user.did = did then {user with handle= actor.handle}
                  else user
                in
                Util.Html.render_page ?status ~title:"Account"
                  (module Frontend.AccountPage)
                  ~props:
                    { current_user= update_user current_user
                    ; logged_in_users= List.map update_user logged_in_users
                    ; csrf_token
                    ; handle= actor.handle
                    ; new_handle
                    ; email= actor.email
                    ; deactivated
                    ; email_confirmed
                    ; email_confirmation_pending
                    ; email_change_pending
                    ; pending_email
                    ; delete_pending
                    ; spaces
                    ; error
                    ; show_migrate_link
                    ; success }
              in
              match Session.check_form ~did form with
              | `Wrong_page ->
                  let page_did = Session.find_in_form "did" form in
                  let%lwt error =
                    Session.find_wrong_page_error ~describe_action ?action
                      ?page_did ~current:current_user ~logged_in:logged_in_users
                      ctx.db
                  in
                  (* the dialogs' scripts only look at the status, and load the
                     page again, which shows this *)
                  let%lwt () =
                    if is_from_dialog action then
                      Session.remember_wrong_page ?action ?did:page_did ctx.req
                        ctx.db
                    else Lwt.return_unit
                  in
                  render_page ~status:`Conflict ~error ()
              | `Ok fields -> (
                match action with
                | Some "save" -> (
                    let new_handle =
                      List.assoc_opt "handle" fields
                      |> Option.value ~default:"" |> Util.trim
                      |> String.lowercase_ascii
                    in
                    let%lwt result =
                      if new_handle = "" then
                        Lwt.return_error "Please enter a new handle."
                      else
                        (* one that the account has already may not be in the
                           directory yet, and doesn't have to follow today's rules *)
                        ( if new_handle = actor.handle then
                            Identity_util.change_handle ~did ~handle:new_handle
                              ctx.db
                          else
                            Identity_util.update_handle ~did ~handle:new_handle
                              ctx.db )
                        |> Lwt_result.map_error
                             Identity_util.describe_update_handle_error
                    in
                    match result with
                    | Ok () ->
                        render_page ~success:"Changes saved." ()
                    | Error error ->
                        render_page ~error ~new_handle () )
                | Some "reactivate" -> (
                  match%lwt
                    Server.ActivateAccount.activate_account ~did ctx.db
                  with
                  | Ok () ->
                      render_page ~success:"Your account has been reactivated."
                        ()
                  | Error NoRepo ->
                      (* the page links to the migration page after this *)
                      render_page
                        ~error:
                          "Failed to reactivate account. It has no repository \
                           on this PDS yet."
                        ~show_migrate_link:true () )
                | Some "deactivate" ->
                    let%lwt _ =
                      Server.DeactivateAccount.deactivate_account ~did ctx.db
                    in
                    let%lwt () = Session.Raw.clear_session ctx.req in
                    Dream.redirect ctx.req "/account/login"
                | Some "request_delete" ->
                    let%lwt () =
                      Server.RequestAccountDelete.request_account_delete actor
                        ctx.db
                    in
                    render_page ()
                | Some "confirm_delete" -> (
                    let token =
                      List.assoc_opt "token" fields |> Option.value ~default:""
                    in
                    match%lwt
                      Auth_code.check ~purpose:Delete_account ~code:token ~did
                        ctx.db
                    with
                    | Ok () ->
                        let%lwt _ =
                          Server.DeleteAccount.delete_account ~did ctx.db
                        in
                        let%lwt () = Session.log_out_did ctx.req did in
                        Dream.redirect ctx.req "/account/login"
                    | Error _ ->
                        refuse "Invalid or expired confirmation code." )
                | Some "cancel_delete" ->
                    let%lwt () =
                      Auth_code.clear ~purpose:Delete_account ~did ctx.db
                    in
                    render_page ()
                | Some "request_email_change" -> (
                    let new_email =
                      List.assoc_opt "new_email" fields
                      |> Option.value ~default:""
                    in
                    match Identity_util.validate_email new_email with
                    | None when String.trim new_email = "" ->
                        refuse "Please enter a new email address."
                    | None ->
                        refuse "Please enter a valid email address."
                    | Some new_email when new_email = actor.email ->
                        refuse "That's already your email address."
                    | Some new_email -> (
                      match%lwt
                        Data_store.get_actor_by_email new_email ctx.db
                      with
                      | Some _ ->
                          refuse "Email is already in use."
                      | None ->
                          let%lwt _token_required =
                            Server.RequestEmailUpdate.request_email_update
                              ~pending_email:new_email actor ctx.db
                          in
                          render_page () ) )
                | Some "confirm_email_change" -> (
                    let token =
                      List.assoc_opt "token" fields
                      |> Option.value ~default:"" |> String.trim
                    in
                    match%lwt
                      match%lwt
                        Auth_code.check ~purpose:Update_email ~code:token ~did
                          ctx.db
                      with
                      | Ok () ->
                          Server.UpdateEmail.update_email ~token:(Some token)
                            actor ctx.db
                      | Error _ ->
                          Lwt.return_error Server.UpdateEmail.InvalidToken
                    with
                    | Ok _ ->
                        render_page ~success:"Email address updated." ()
                    | Error Server.UpdateEmail.ExpiredToken
                    | Error Server.UpdateEmail.InvalidToken
                    | Error Server.UpdateEmail.NoEmailProvided ->
                        refuse "Invalid or expired verification code."
                    | Error Server.UpdateEmail.TokenRequired ->
                        refuse "Verification code required."
                    | Error Server.UpdateEmail.InvalidEmail ->
                        refuse "Please enter a valid email address." )
                | Some "cancel_email_change" ->
                    let%lwt () =
                      Data_store.set_pending_email ~did ~pending_email:None
                        ctx.db
                    in
                    let%lwt () =
                      Auth_code.clear ~purpose:Update_email ~did ctx.db
                    in
                    render_page ()
                | Some "request_email_confirmation" -> (
                  match%lwt
                    Server.RequestEmailConfirmation.request_email_confirmation
                      actor ctx.db
                  with
                  | Ok () ->
                      render_page ()
                  | Error Server.RequestEmailConfirmation.AlreadyConfirmed ->
                      refuse "Email is already confirmed." )
                | Some "confirm_email_confirmation" -> (
                    let token =
                      List.assoc_opt "token" fields
                      |> Option.value ~default:"" |> String.trim
                    in
                    match%lwt
                      Server.ConfirmEmail.confirm_email ~email:actor.email
                        ~token actor ctx.db
                    with
                    | Ok () ->
                        render_page ~success:"Email confirmed." ()
                    | Error Server.ConfirmEmail.ExpiredToken
                    | Error Server.ConfirmEmail.InvalidToken ->
                        refuse "Invalid or expired confirmation code."
                    | Error Server.ConfirmEmail.EmailMismatch ->
                        refuse "Email mismatch." )
                | Some "cancel_email_confirmation" ->
                    let%lwt () =
                      Auth_code.clear ~purpose:Confirm_email ~did ctx.db
                    in
                    render_page ()
                | _ ->
                    render_page ~error:"Invalid action." () )
              (* its token is only valid for an hour, and for one session *)
              | _ when is_from_dialog action ->
                  refuse
                    "This page is out of date, so nothing was changed. Reload \
                     it and try again."
              | _ ->
                  render_page
                    ~error:
                      "This page was out of date, so nothing was changed. \
                       Please try again."
                    () ) ) )
