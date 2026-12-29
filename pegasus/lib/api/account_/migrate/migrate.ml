(* account migration handlers *)
open Lexicons
module String_set = Set.Make (String)

let is_private_source_address = Remote.is_private_address

let describe_failure = Remote.describe_failure

let create_account = Ops.create_account

module Ops = Ops
module State = State

(* helper to serialize session with pds_uri guaranteed to be set *)
let session_to_yojson_with_pds ~old_pds session =
  let session_with_pds =
    match session.Hermes.pds_uri with
    | Some _ ->
        session
    | None ->
        {session with pds_uri= Some old_pds}
  in
  Hermes.session_to_yojson session_with_pds

let render (ctx : Xrpc.context) ?status ?(state : State.t option) ?identifier
    ?old_pds ?invite_code ?(old_account_deactivated = false)
    ?old_account_deactivation_error ?(notices = []) ?error ?message step =
  let get f = Option.map f state in
  let records_here, records_there =
    match state with
    | Some {local_repo= Ask {here; there; _}; _} ->
        (Some here, Some there)
    | _ ->
        (None, None)
  in
  let props : Frontend.MigratePage.props =
    { csrf_token= Dream.csrf_token ctx.req
    ; invite_required= Env.invite_required
    ; hostname= Env.hostname
    ; step
    ; did= get (fun {did; _} -> did)
    ; handle= get (fun {handle; _} -> handle)
    ; old_pds= (if old_pds = None then get (fun s -> s.old_pds) else old_pds)
    ; identifier
    ; invite_code
    ; blobs_imported=
        get (fun {blobs_imported; _} -> blobs_imported)
        |> Option.value ~default:0
    ; blobs_failed=
        get (fun {blobs_failed; _} -> blobs_failed) |> Option.value ~default:0
    ; old_account_deactivated
    ; old_account_deactivation_error
    ; notices
    ; records_here
    ; records_there
    ; error
    ; message }
  in
  Util.Html.render_page ?status ~title:"Migrate Account"
    (module Frontend.MigratePage)
    ~props

let render_error ctx ?(step = "enter_credentials") ?state ?identifier ?old_pds
    ?invite_code error =
  render ctx ~status:`Bad_Request ?state ?identifier ?old_pds ?invite_code
    ~error step

(* the session with the old PDS changes when its tokens expire, so this is needed
   after every request to it, even if that failed *)
let save (ctx : Xrpc.context) ~old_client (state : State.t) =
  let session =
    match Hermes.get_session old_client with
    | Some session ->
        session_to_yojson_with_pds ~old_pds:state.old_pds session
    | None ->
        state.session
  in
  State.set ctx.req {state with session}

let resume_from_state (state : State.t) =
  match Hermes.session_of_yojson state.session with
  | Error e ->
      Lwt.return_error ("Invalid session state: " ^ e)
  | Ok session ->
      let manager = Hermes.make_credential_manager ~service:state.old_pds () in
      let%lwt client = Hermes.resume manager ~session () in
      Lwt.return_ok client

(* the move can have been finished in the meantime, from another browser or by the
   same form being sent twice. that's what the person should hear about then, and
   not why this request failed *)
let unless_finished (ctx : Xrpc.context) (state : State.t) f =
  match%lwt State.check_unfinished state ctx.db with
  | Ok actor ->
      f actor
  | Error e -> (
      let%lwt () = State.clear ctx.req in
      let%lwt here =
        match%lwt Data_store.get_actor_by_identifier state.did ctx.db with
        | Some ({deactivated_at= None; _} as actor) -> (
          match%lwt State.check_identity ~actor with
          | Ok Here ->
              Lwt.return_some actor
          | _ ->
              Lwt.return_none )
        | _ ->
            Lwt.return_none
      in
      match here with
      | Some {handle; _} ->
          render ctx ~state:{state with handle}
            ~notices:
              ["If you're asked to sign in, use the password from your old PDS."]
            "complete"
      | None ->
          render_error ctx e )

(* for a step that continues an unfinished move *)
let with_state (ctx : Xrpc.context) f =
  match State.get ctx.req with
  | None ->
      render_error ctx
        "There's no unfinished migration in this browser. If yours has just \
         completed, you can sign in. Otherwise, please start over."
  | Some state -> (
      unless_finished ctx state
      @@ fun _ ->
      match%lwt resume_from_state state with
      | Error e ->
          render_error ctx e
      | Ok old_client ->
          f ~old_client state )

(* the same, but only once it's clear which copy of the repo to use *)
let with_chosen_repo ctx f =
  with_state ctx
  @@ fun ~old_client (state : State.t) ->
  match state.local_repo with
  | Ask _ ->
      render ctx ~state "choose_repo"
  | _ ->
      f ~old_client state

let validate_authenticated_session ~did (session : Hermes.session) =
  if session.did = did then Ok ()
  else Error "The authenticated account does not match the resolved identity"

(* these skip the plc token step and get activated right after the data import *)
let is_did_web did = String.starts_with ~prefix:"did:web:" did

(* what the person has to change in their did.json, if it isn't right yet *)
let describe_did_web ~(actor : Data_store.Types.actor)
    (identity : State.identity) =
  let domain = String.sub actor.did 8 (String.length actor.did - 8) in
  let without_prefix key = String.sub key 8 (String.length key - 8) in
  let key = without_prefix (Plc.did_key_of_multikey actor.signing_key) in
  match identity with
  | Here_with_other_key _ ->
      Printf.sprintf
        "The .well-known/did.json at %s points to this PDS now, but its \
         #atproto key isn't the right one yet. Please set its \
         publicKeyMultibase to %s, then try again."
        domain key
  | Here | Elsewhere ->
      Printf.sprintf
        "Your account uses did:web which requires manual configuration. Please \
         update your .well-known/did.json at %s to point to this PDS (%s) and \
         set the publicKeyMultibase of its #atproto key to %s, then try again."
        domain Env.host_endpoint key

(* what's here if the identity of an account that's supposed to move here already
   points to this PDS *)
let describe_account_here did db =
  match%lwt Data_store.get_actor_by_identifier did db with
  | Some {deactivated_at= None; _} ->
      Lwt.return "This account is already on this PDS. Try signing in instead."
  | Some _ ->
      Lwt.return
        "This account already points to this PDS, but it isn't active here \
         yet. If you started moving it in another browser, continue there. \
         Otherwise, sign in here and reactivate it on your account page. If \
         you don't know your password on this PDS, you can reset it."
  | None ->
      Lwt.return
        "This account points to this PDS, but it doesn't exist here. Please \
         contact the PDS administrator."

(* the ones that are left from an earlier stay stay as they are if this fails *)
let copy_preferences (ctx : Xrpc.context) ~old_client (state : State.t) :
    State.t Lwt.t =
  match%lwt Remote.fetch_preferences old_client with
  | Ok prefs ->
      let%lwt () =
        Data_store.put_preferences ~did:state.did
          ~prefs:(App.Bsky.Actor.Defs.preferences_to_yojson prefs)
          ctx.db
      in
      Lwt.return {state with preferences_copied= true}
  | Error _ ->
      Lwt.return state

(* where a move that was interrupted after the identity was updated ends up too *)
let finish (ctx : Xrpc.context) ~old_client (state : State.t) =
  let did = state.did in
  unless_finished ctx state
  @@ fun _ ->
  let%lwt () =
    match%lwt Ops.check_account_status ~did with
    | Ok status ->
        Log.info (fun log ->
            log "migration %s: activating account, imported_blobs=%d/%d" did
              status.imported_blobs status.expected_blobs ) ;
        Lwt.return_unit
    | Error e ->
        Log.warn (fun log ->
            log "migration %s: failed to check status before activation: %s" did
              e ) ;
        Lwt.return_unit
  in
  let%lwt {password_updated; email_in_use} =
    Ops.update_login ~did ~email:state.email
      ~new_password_hash:state.new_password_hash ctx.db
  in
  match%lwt Server.ActivateAccount.activate_account ~did ctx.db with
  | exception exn ->
      Log.err (fun log ->
          log "migration %s: failed to activate account: %s" did
            (Printexc.to_string exn) ) ;
      let%lwt () = save ctx ~old_client {state with plc_requested= false} in
      render_error ctx ~state ~step:"error"
        "Your identity points to this PDS now, but your account couldn't be \
         activated here."
  | () ->
      let%lwt () = Session.log_in_did ctx.req did in
      let%lwt () = State.clear ctx.req in
      let%lwt deactivation_result =
        if state.blobs_failed = 0 then Remote.deactivate_account old_client
        else Lwt.return_error "Skipped because some media is still missing"
      in
      let old_account_deactivated, old_account_deactivation_error =
        match deactivation_result with
        | Ok () ->
            (true, None)
        | Error e ->
            Log.warn (fun log ->
                log "migration %s: failed to deactivate old account: %s" did e ) ;
            (false, Some e)
      in
      let%lwt email =
        Data_store.get_actor_by_identifier did ctx.db
        |> Lwt.map (Option.map (fun {Data_store.Types.email; _} -> email))
      in
      let notices =
        List.filter_map Fun.id
          [ ( if password_updated then
                Some
                  "From now on, sign in here with the password from your old \
                   PDS. It replaces the one you had on this PDS before."
              else None )
          ; ( match (email_in_use, email) with
            | Some in_use, Some email ->
                Some
                  (Printf.sprintf
                     "Your email address here is still %s, because another \
                      account on this PDS uses %s."
                     email in_use )
            | _ ->
                None )
          ; ( if state.preferences_copied then None
              else
                Some
                  "We couldn't copy your app preferences, like muted words and \
                   saved feeds, from your old PDS. Please check them in the \
                   apps you use." ) ]
      in
      render ctx ~state ~old_account_deactivated ?old_account_deactivation_error
        ~notices "complete"

(* once everything has been copied, what's left is to update the identity *)
let finish_import (ctx : Xrpc.context) ~old_client (state : State.t) =
  let%lwt state = copy_preferences ctx ~old_client state in
  let state = {state with blob_failures_blocked= false} in
  unless_finished ctx state
  @@ fun actor ->
  match%lwt State.check_identity ~actor with
  | Ok Here ->
      finish ctx ~old_client state
  | identity when is_did_web state.did ->
      let identity = Result.value identity ~default:State.Elsewhere in
      let state = {state with plc_requested= false} in
      let%lwt () = save ctx ~old_client state in
      render ctx ~state ~error:(describe_did_web ~actor identity) "error"
  | _ ->
      let state = {state with plc_requested= true} in
      let%lwt result = Remote.request_plc_signature old_client in
      let%lwt () = save ctx ~old_client state in
      let message, error =
        match result with
        | Ok () ->
            ( "Data import complete! Check your email for a PLC confirmation \
               code."
            , None )
        | Error e ->
            Log.warn (fun log ->
                log "migration %s: failed to request PLC signature: %s"
                  state.did e ) ;
            ( "Data import complete!"
            , Some
                ("We couldn't request the confirmation code automatically. " ^ e)
            )
      in
      render ctx ~state ~message ?error "enter_plc_token"

let show_missing_blobs ctx ~old_client (state : State.t) =
  let state =
    { state with
      blobs_cursor= ""
    ; plc_requested= false
    ; blob_failures_blocked= true
    ; missing_accepted= false }
  in
  let%lwt () = save ctx ~old_client state in
  render ctx ~state "blob_failures"

(* copies blobs until there are none left, and then goes on with [next]. a request
   only does this for a while, because browsers don't wait forever. it shouldn't be
   too short either, because the number of requests per hour is limited *)
let rec import_blobs ?(until = Unix.gettimeofday () +. 15.) ctx ~old_client
    (state : State.t) ~next =
  let did = state.did in
  let open Lwt_result.Syntax in
  let%lwt result =
    let* cids =
      Ops.list_missing_blobs ~did ~limit:50 ~cursor:state.blobs_cursor
    in
    let%lwt imported, _failed =
      if cids = [] then Lwt.return (0, 0)
      else Ops.import_blobs_batch old_client ~did ~cids
    in
    let* remaining = Ops.count_missing_blobs ~did in
    match Mist.Util.last cids with
    | None ->
        Lwt.return_ok (imported, remaining, None)
    | Some cursor ->
        let* rest = Ops.list_missing_blobs ~did ~limit:1 ~cursor in
        Lwt.return_ok
          (imported, remaining, if rest = [] then None else Some cursor)
  in
  match result with
  | Error e ->
      let%lwt () = save ctx ~old_client state in
      render_error ctx ~state ~step:"error" e
  | Ok (imported, remaining, cursor) -> (
      let state =
        { state with
          blobs_imported= state.blobs_imported + imported
        ; blobs_failed= remaining
        ; blobs_cursor= Option.value cursor ~default:"" }
      in
      match cursor with
      | _ when remaining = 0 ->
          next {state with blobs_cursor= ""}
      | Some _ when Unix.gettimeofday () < until ->
          import_blobs ~until ctx ~old_client state ~next
      | Some _ ->
          let state =
            {state with plc_requested= false; blob_failures_blocked= false}
          in
          let%lwt () = save ctx ~old_client state in
          render ctx ~state "importing_data"
      | None ->
          show_missing_blobs ctx ~old_client state )

(* like import_blobs, but in a single request, because the person has already
   entered their code. [known] are the ones they chose to go on without *)
let import_new_blobs ctx ~old_client ~known (state : State.t) ~next =
  let did = state.did in
  let known = String_set.of_list known in
  let list_new () =
    let%lwt missing = Ops.list_all_missing_blobs ~did in
    Lwt.return
      ( List.length missing
      , List.filter (fun cid -> not (String_set.mem cid known)) missing )
  in
  let%lwt _, cids = list_new () in
  if List.length cids > 500 then
    import_blobs ctx ~old_client {state with blobs_cursor= ""} ~next
  else
    let%lwt imported =
      Lwt_list.fold_left_s
        (fun total cids ->
          let%lwt imported, _failed =
            Ops.import_blobs_batch old_client ~did ~cids
          in
          Lwt.return (total + imported) )
        0
        (User_store.Bulk.chunk_list 50 cids)
    in
    let%lwt remaining, still_missing = list_new () in
    let state =
      { state with
        blobs_imported= state.blobs_imported + imported
      ; blobs_failed= remaining }
    in
    if still_missing = [] then next state
    else show_missing_blobs ctx ~old_client state

let choose_repo ctx ~old_client state =
  let%lwt () = save ctx ~old_client state in
  render ctx ~state "choose_repo"

let kept_copy_gone ctx ~old_client (state : State.t) =
  let state = {state with local_repo= Undecided; plc_requested= false} in
  let%lwt () = save ctx ~old_client state in
  render_error ctx ~state ~step:"error"
    "The copy on this PDS has been replaced in the meantime, so you can't go \
     back to it. Try again to continue with the one from your current PDS."

let import_data ctx ~old_client (state : State.t) ~on_error =
  match%lwt Ops.sync_repo state old_client ctx.Xrpc.db with
  | Ok (Unchanged state | Imported state) ->
      import_blobs ctx ~old_client state ~next:(finish_import ctx ~old_client)
  | Ok (Undecided state) ->
      choose_repo ctx ~old_client state
  | Error Kept_copy_gone ->
      kept_copy_gone ctx ~old_client state
  | Error (Failed e) ->
      unless_finished ctx state (fun _ -> on_error e)

(* the old PDS stays in use while the person waits for their code or updates their
   DID document. this copies what changed there before the identity moves, because
   nothing is copied after that *)
let with_latest_changes ctx ~old_client ~step ~is_here (state : State.t) ~next =
  let%lwt known =
    if state.missing_accepted then Ops.list_all_missing_blobs ~did:state.did
    else Lwt.return []
  in
  match%lwt Ops.sync_repo state old_client ctx.Xrpc.db with
  | Ok (Unchanged state) ->
      next state
  | Ok (Imported state) ->
      import_new_blobs ctx ~old_client ~known state ~next
  | Ok (Undecided state) ->
      choose_repo ctx ~old_client state
  | Error Kept_copy_gone ->
      kept_copy_gone ctx ~old_client state
  | Error (Failed e) ->
      unless_finished ctx state
      @@ fun _ ->
      let%lwt () = save ctx ~old_client state in
      render_error ctx ~state ~step
        ( if is_here then
            "Your identity points to this PDS now, but we couldn't copy the \
             latest changes from your old PDS. Try again in a moment. If your \
             old PDS is gone for good, you can also sign in here and \
             reactivate your account without them. " ^ e
          else
            "We couldn't copy the latest changes from your old PDS, so your \
             account hasn't moved yet. " ^ e )

let is_identity_here (state : State.t) db =
  match%lwt Data_store.get_actor_by_identifier state.did db with
  | None ->
      Lwt.return_false
  | Some actor ->
      State.check_identity ~actor |> Lwt.map (( = ) (Ok State.Here))

let update_identity (ctx : Xrpc.context) ~old_client ~plc_token (state : State.t)
    =
  let did = state.did in
  let fail e =
    unless_finished ctx state
    @@ fun _ ->
    let%lwt () = save ctx ~old_client state in
    render_error ctx ~state ~step:"enter_plc_token" e
  in
  let%lwt old_credentials, current_keys_result =
    Lwt.both
      (Remote.get_recommended_credentials old_client)
      (Remote.get_plc_rotation_keys ~did)
  in
  match (old_credentials, current_keys_result) with
  | Error e, _ | _, Error e ->
      fail ("Could not safely prepare the identity update: " ^ e)
  | Ok old_credentials, Ok current_keys -> (
      let old_pds_keys =
        Option.value ~default:[] old_credentials.rotation_keys
      in
      let keys_to_preserve =
        List.filter (fun k -> not (List.mem k old_pds_keys)) current_keys
      in
      (* accounts that lived here before might not have one yet *)
      let%lwt () =
        Data_store.add_kem_key ctx.db ~did
          ~kem_key:
            Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
      in
      unless_finished ctx state
      @@ fun actor ->
      let credentials =
        Plc.get_recommended_credentials ~handle:actor.handle
          ~signing_key:actor.signing_key ~kem_key:actor.kem_key
          ~extra_rotation_keys:keys_to_preserve ()
      in
      match%lwt
        Remote.sign_plc_operation old_client ~token:plc_token ~credentials
      with
      | Error e ->
          fail e
      | Ok signed_operation -> (
        match%lwt
          Plc.signed_operation_of_yojson signed_operation
          |> Lwt_result.lift
          |> fun r ->
          Lwt_result.bind r (fun op ->
              Ops.submit_plc_operation ~did ~handle:state.handle
                ~kem_key:actor.kem_key ~operation:op ctx.db )
        with
        | Ok () ->
            finish ctx ~old_client state
        | Error e ->
            (* it can have been accepted even though the answer was lost *)
            if%lwt is_identity_here state ctx.db then
              finish ctx ~old_client state
            else
              fail
                ( "Failed to submit PLC operation: " ^ e
                ^ ". Codes only work once, so request a new one before you try \
                   again." ) ) )

let start (ctx : Xrpc.context) ~old_client ~password ~invite_code ~did ~handle
    ~old_pds ~old_signing_key =
  match Hermes.get_session old_client with
  | None ->
      render_error ctx "Internal error: session not found after login"
  | Some session -> (
    match validate_authenticated_session ~did session with
    | Error e ->
        render_error ctx e
    | Ok () when session.active = Some false ->
        render_error ctx
          "This account is already deactivated. Cannot migrate a deactivated \
           account."
    | Ok () -> (
      match%lwt Remote.get_service_auth old_client with
      | Error e ->
          render_error ctx e
      | Ok service_auth_token -> (
          let email =
            match session.email with
            | Some e when Ops.is_email_address e ->
                e
            | _ ->
                Printf.sprintf "%s@%s" did Env.hostname
          in
          let import ~handle ~new_password_hash =
            match%lwt Data_store.get_actor_by_identifier did ctx.db with
            | None | Some {deactivated_at= None; _} ->
                render_error ctx State.already_active
            | Some {deactivated_at; _} ->
                import_data ctx ~old_client ~on_error:(render_error ctx)
                  { did
                  ; handle
                  ; old_pds
                  ; session= `Null
                  ; email
                  ; blobs_imported= 0
                  ; blobs_failed= 0
                  ; blobs_cursor= ""
                  ; plc_requested= false
                  ; blob_failures_blocked= false
                  ; deactivated_at
                  ; old_signing_key
                  ; local_repo= Undecided
                  ; imported_rev= None
                  ; missing_accepted= false
                  ; preferences_copied= false
                  ; new_password_hash }
          in
          match%lwt
            Ops.create_account ~email ~handle ~password ~did ~service_auth_token
              ?invite_code ctx.db
          with
          | Ok _signing_key_did ->
              import ~handle ~new_password_hash:None
          | Error e when String.starts_with ~prefix:"RESUMABLE:" e -> (
            match%lwt Ops.update_handle ~did ~handle ctx.db with
            | Error e ->
                render_error ctx e
            | Ok handle ->
                let%lwt new_password_hash =
                  match%lwt Data_store.try_login ~id:did ~password ctx.db with
                  | Some _ ->
                      Lwt.return_none
                  | None ->
                      Lwt.return_some
                        (Bcrypt.hash password |> Bcrypt.string_of_hash)
                in
                import ~handle ~new_password_hash )
          | Error e ->
              render_error ctx e ) ) )

let handle_start_migration (ctx : Xrpc.context) fields =
  let identifier =
    List.assoc_opt "identifier" fields
    |> Option.value ~default:"" |> String.trim
  in
  let password = List.assoc_opt "password" fields |> Option.value ~default:"" in
  let invite_code =
    List.assoc_opt "invite_code" fields
    |> Option.map String.trim
    |> fun c ->
    Option.bind c (fun s -> if String.length s = 0 then None else Some s)
  in
  if String.length identifier = 0 then
    render_error ctx "Please enter your handle or DID"
  else if String.length password = 0 then
    render_error ctx "Please enter your password"
  else
    match%lwt Remote.resolve_identity identifier with
    | Error e ->
        render_error ctx e
    | Ok (did, _, old_pds, _) when State.is_this_pds old_pds ->
        let%lwt e = describe_account_here did ctx.db in
        render_error ctx e
    | Ok (did, handle, old_pds, old_signing_key) -> (
      match%lwt
        Remote.create_session ~service:old_pds ~identifier ~password ()
      with
      | Remote.AuthError e ->
          render_error ctx e
      | Remote.AuthNeeds2FA ->
          render ctx ~identifier ~old_pds ?invite_code "enter_2fa"
      | Remote.AuthSuccess old_client ->
          start ctx ~old_client ~password ~invite_code ~did ~handle ~old_pds
            ~old_signing_key )

let handle_submit_2fa (ctx : Xrpc.context) fields =
  let identifier =
    List.assoc_opt "identifier" fields
    |> Option.value ~default:"" |> String.trim
  in
  let old_pds =
    List.assoc_opt "old_pds" fields |> Option.value ~default:"" |> String.trim
  in
  let auth_factor_token =
    List.assoc_opt "auth_factor_token" fields
    |> Option.value ~default:"" |> String.trim
  in
  let invite_code =
    List.assoc_opt "invite_code" fields |> Option.map String.trim
  in
  let password = List.assoc_opt "password" fields |> Option.value ~default:"" in
  let ask_again ~old_pds =
    render_error ctx ~step:"enter_2fa" ~identifier ~old_pds ?invite_code
  in
  if String.length auth_factor_token = 0 then
    ask_again ~old_pds "Please enter your authentication code"
  else
    match%lwt Remote.resolve_identity identifier with
    | Error e ->
        ask_again ~old_pds e
    | Ok (did, _, old_pds, _) when State.is_this_pds old_pds ->
        let%lwt e = describe_account_here did ctx.db in
        render_error ctx e
    (* Re-resolve the service instead of trusting the hidden form value. *)
    | Ok (did, handle, old_pds, old_signing_key) -> (
      match%lwt
        Remote.create_session ~service:old_pds ~identifier ~password
          ~auth_factor_token ()
      with
      | Remote.AuthError e ->
          ask_again ~old_pds e
      | Remote.AuthNeeds2FA ->
          ask_again ~old_pds "Invalid authentication code. Please try again."
      | Remote.AuthSuccess old_client ->
          start ctx ~old_client ~password ~invite_code ~did ~handle ~old_pds
            ~old_signing_key )

let handle_choose_repo (ctx : Xrpc.context) choice =
  with_state ctx
  @@ fun ~old_client state ->
  let import local_repo =
    import_data ctx ~old_client {state with local_repo} ~on_error:(fun e ->
        let%lwt () = save ctx ~old_client state in
        match state.local_repo with
        | Ask _ ->
            render_error ctx ~state ~step:"choose_repo" e
        | _ ->
            render_error ctx ~state ~step:"error" e )
  in
  match (choice, state.local_repo) with
  | `Old_pds, _ ->
      import Replace
  | `Here, (Ask {head; _} | Keep {head}) ->
      import (Keep {head})
  | `Here, (Replace | Undecided) ->
      kept_copy_gone ctx ~old_client state

let handle_continue_blobs (ctx : Xrpc.context) ~without_missing =
  with_chosen_repo ctx
  @@ fun ~old_client state ->
  let state =
    if without_missing then {state with missing_accepted= true} else state
  in
  let next (state : State.t) =
    if state.missing_accepted then finish_import ctx ~old_client state
    else
      import_blobs ctx ~old_client state ~next:(finish_import ctx ~old_client)
  in
  if is_did_web state.did then
    let%lwt is_here = is_identity_here state ctx.db in
    with_latest_changes ctx ~old_client ~step:"error" ~is_here state ~next
  else next state

let handle_submit_plc_token (ctx : Xrpc.context) fields =
  with_chosen_repo ctx
  @@ fun ~old_client state ->
  let plc_token =
    List.assoc_opt "plc_token" fields |> Option.value ~default:"" |> String.trim
  in
  if String.length plc_token = 0 then
    render_error ctx ~step:"enter_plc_token" ~state
      "Please enter the PLC token from your email"
  else
    (* the identity can have been updated by an earlier attempt already *)
    let%lwt is_here = is_identity_here state ctx.db in
    with_latest_changes ctx ~old_client ~step:"enter_plc_token" ~is_here state
      ~next:(fun state ->
        let%lwt state = copy_preferences ctx ~old_client state in
        if is_here then finish ctx ~old_client state
        else update_identity ctx ~old_client ~plc_token state )

let handle_resend_plc_token (ctx : Xrpc.context) =
  with_chosen_repo ctx
  @@ fun ~old_client state ->
  let%lwt result = Remote.request_plc_signature old_client in
  let%lwt () = save ctx ~old_client state in
  match result with
  | Error e ->
      render ctx ~state ~error:e "enter_plc_token"
  | Ok () ->
      render ctx ~state ~message:"Confirmation code resent! Check your email."
        "enter_plc_token"

let get_handler =
  Xrpc.handler (fun ctx ->
      match State.get ctx.req with
      | None ->
          render ctx "enter_credentials"
      | Some state ->
          unless_finished ctx state
          @@ fun _ ->
          render ctx ~state
            ( match state with
            | {local_repo= Ask _; _} ->
                "choose_repo"
            | {plc_requested= true; _} ->
                "enter_plc_token"
            | {blob_failures_blocked= true; _} ->
                "blob_failures"
            | _ ->
                "importing_data" ) )

let migration_request_pool = Lwt_pool.create 4 (fun () -> Lwt.return_unit)

let post_handler =
  Xrpc.handler
    ~rate_limits:
      [ Route
          { duration_ms= Util.Time.hour
          ; points= 120
          ; calc_key= None
          ; calc_points= None }
      ; Route
          { duration_ms= Util.Time.day
          ; points= 300
          ; calc_key= None
          ; calc_points= None } ]
    (fun ctx ->
      Lwt_pool.use migration_request_pool (fun () ->
          match%lwt Dream.form ctx.req with
          | `Ok fields -> (
              let action =
                List.assoc_opt "action" fields
                |> Option.value ~default:"" |> String.trim
              in
              match action with
              | "start_migration" ->
                  handle_start_migration ctx fields
              | "continue_blobs" ->
                  handle_continue_blobs ctx ~without_missing:false
              | "continue_without_blobs" ->
                  handle_continue_blobs ctx ~without_missing:true
              | "use_old_pds_repo" ->
                  handle_choose_repo ctx `Old_pds
              | "use_local_repo" ->
                  handle_choose_repo ctx `Here
              | "cancel_migration" ->
                  let%lwt () = State.clear ctx.req in
                  render ctx "enter_credentials"
              | "submit_plc_token" ->
                  handle_submit_plc_token ctx fields
              | "resend_plc_token" ->
                  handle_resend_plc_token ctx
              | "submit_2fa" ->
                  handle_submit_2fa ctx fields
              | _ ->
                  render_error ctx "Invalid action" )
          | _ ->
              render_error ctx "Invalid form submission" ) )
