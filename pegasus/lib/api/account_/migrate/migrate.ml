(* account migration handlers *)
open Lexicons
module String_set = Set.Make (String)

let is_private_source_address = Remote.is_private_address

let describe_failure = Remote.describe_failure

let create_account = Ops.create_account

module Ops = Ops
module Remote = Remote
module State = State
module Remote_spaces = Remote_spaces
module Spaces = Spaces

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

(* these skip the plc token step and get activated right after the data import *)
let is_did_web did = String.starts_with ~prefix:"did:web:" did

let render (ctx : Xrpc.context) ?status ?(state : State.t option) ?actor ?did
    ?handle ?identifier ?old_pds ?invite_code ?blobs_failed
    ?(old_account_deactivated = false) ?old_account_deactivation_error
    ?(old_account_kept = false) ?(notices = []) ?older_spaces ?space_problems
    ?error ?message step =
  let get f = Option.map f state in
  let get_or value f = if value = None then get f else value in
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
    ; did= get_or did (fun {did; _} -> did)
    ; handle= get_or handle (fun {handle; _} -> handle)
    ; old_pds= get_or old_pds (fun {old_pds; _} -> old_pds)
    ; identifier
    ; invite_code
    ; blobs_imported=
        get (fun {blobs_imported; _} -> blobs_imported)
        |> Option.value ~default:0
    ; blobs_failed=
        get_or blobs_failed (fun {blobs_failed; _} -> blobs_failed)
        |> Option.value ~default:0
    ; wait=
        get (fun {blobs_wait_until; spaces; _} ->
            max blobs_wait_until spaces.wait_until
            - int_of_float (Unix.gettimeofday ())
            |> max 0 )
        |> Option.value ~default:0
    ; blobs_untried=
        get (fun {blobs_untried; _} -> blobs_untried) |> Option.value ~default:0
    ; blobs_too_large=
        get (fun {blobs_too_large; blobs_failed; _} ->
            min blobs_too_large blobs_failed )
        |> Option.value ~default:0
    ; blob_problem=
        Option.bind state (fun {blob_problem; _} ->
            Option.map
              (function
                | State.Too_many_requests ->
                    "too_many_requests"
                | No_answer ->
                    "no_answer" )
              blob_problem )
    ; space_progress=
        Option.bind state (fun {spaces= {step; copied; total; _}; _} ->
            match step with
            | To_list | Copying _ ->
                Some {Frontend.MigratePage.copied; total}
            | Blocked | Copied ->
                None )
    ; older_spaces
    ; space_problems
    ; did_document=
        Option.map
          (fun ({did; signing_key; kem_key; _} : Data_store.Types.actor) ->
            let public_key privkey =
              let key = Plc.did_key_of_multikey privkey in
              String.sub key 8 (String.length key - 8)
            in
            { Frontend.MigratePage.domain=
                String.sub did 8 (String.length did - 8)
            ; endpoint= Env.host_endpoint
            ; signing_key= public_key signing_key
            ; kem_key=
                ( if Env.spaces_enabled then Option.map public_key kem_key
                  else None ) } )
          actor
    ; old_account_deactivated
    ; old_account_deactivation_error
    ; old_account_kept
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

(* what keeps the spaces from being copied *)
let show_space_problems (ctx : Xrpc.context) ?status ?error ?message
    (state : State.t) =
  match%lwt Spaces.describe_older_copies state ctx.db with
  | Some older_spaces ->
      render ctx ?status ~state ~older_spaces ?error ?message "choose_spaces"
  | None ->
      let%lwt space_problems = Spaces.describe_problems state ctx.db in
      render ctx ?status ~state ~space_problems ?error ?message "space_failures"

(* where an unfinished move is. [by_itself] is whether the page sent the request
   without the person doing anything *)
let show_step (ctx : Xrpc.context) ~(actor : Data_store.Types.actor)
    ?(by_itself = true) ?status ?error ?message (state : State.t) =
  let%lwt state =
    if state.spaces.step = Blocked then
      match%lwt Spaces.is_blocked state with
      | true ->
          Lwt.return state
      | false ->
          (* another browser has got past what this one stopped at *)
          let state = {state with spaces= {state.spaces with step= To_list}} in
          let%lwt () = State.set ctx.req state in
          Lwt.return state
    else Lwt.return state
  in
  match state with
  | {local_repo= Ask _; _} ->
      render ctx ?status ~state ?error ?message "choose_repo"
  | {plc_requested= true; did; _} when is_did_web did ->
      render ctx ?status ~state ~actor ?error ?message "update_did"
  | {plc_requested= true; _} ->
      render ctx ?status ~state ?error ?message "enter_plc_token"
  | {spaces= {step= Blocked; _}; _} ->
      show_space_problems ctx ?status ?error ?message state
  | {blob_failures_blocked= true; _} ->
      render ctx ?status ~state ?error ?message "blob_failures"
  | _ ->
      (* goes on by itself, so there's nothing to explain *)
      let error = if by_itself then None else error in
      render ctx ?status ~state ?error "importing_data"

let get_moved_account did db =
  match%lwt Data_store.get_actor_by_identifier did db with
  | Some ({deactivated_at= None; _} as actor) when actor.did = did -> (
    match%lwt State.check_identity ~actor with
    | Ok Here ->
        Lwt.return_some actor
    | _ ->
        Lwt.return_none )
  | _ ->
      Lwt.return_none

let show_ending ctx ?state ?did ?handle
    ({ blobs_failed
     ; old_account_deactivated
     ; old_account_deactivation_error
     ; old_account_kept
     ; notices } :
      Moved_accounts.ending ) =
  render ctx ?state ?did ?handle ~blobs_failed ~old_account_deactivated
    ?old_account_deactivation_error ~old_account_kept ~notices "complete"

(* for accounts that are about to become active here, from when their identity points here
   until it's clear what there is to say about the move *)
let finishing : (string, unit Lwt.t) Hashtbl.t = Hashtbl.create 8

(* [f] calls the function that it gets when that begins *)
let while_finishing did f =
  let ended, wake = Lwt.wait () in
  Lwt.finalize
    (fun () -> f (fun () -> Hashtbl.replace finishing did ended))
    (fun () ->
      ( match Hashtbl.find_opt finishing did with
      | Some latest when latest == ended ->
          Hashtbl.remove finishing did
      | _ ->
          () ) ;
      Lwt.wakeup_later wake () ; Lwt.return_unit )

(* in seconds, for whoever loads the page in the meantime *)
let max_finishing_wait = ref 30.

(* the same as State.check_unfinished, but if the move is being finished right now, it's
   finished when this returns *)
let check_unfinished (state : State.t) db =
  let%lwt result = State.check_unfinished state db in
  match Hashtbl.find_opt finishing state.did with
  | None ->
      Lwt.return result
  | Some ended ->
      let%lwt () = Lwt.pick [ended; Lwt_unix.sleep !max_finishing_wait] in
      if Result.is_error result then Lwt.return result
      else State.check_unfinished state db

(* on the last page, when the account has the password from its old PDS now *)
let sign_in_notice =
  "Sign in to this PDS with the password from your old PDS. It replaces the \
   password you had here before."

(* [is_theirs] is whether this browser is known to belong to the account's owner *)
let show_finished (ctx : Xrpc.context) ~is_theirs
    ({did; handle; _} : Data_store.Types.actor) =
  let%lwt ending =
    match Moved_accounts.find did with
    | Some ending when is_theirs ->
        Lwt.return ending
    | _ ->
        let%lwt blobs_failed =
          if is_theirs then
            Ops.count_missing_blobs ~did () |> Lwt.map (Result.value ~default:0)
          else Lwt.return 0
        in
        let%lwt {is_complete; notices} =
          if is_theirs then Spaces.describe_left ~did ctx.db
          else Lwt.return {Spaces.is_complete= true; notices= []}
        in
        Lwt.return
          { Moved_accounts.blobs_failed
          ; old_account_deactivated= false
          ; old_account_deactivation_error= None
          ; old_account_kept= not is_complete
          ; notices }
  in
  (* a remembered ending can say that already *)
  show_ending ctx ~did ~handle
    { ending with
      notices=
        ( if List.mem sign_in_notice ending.notices then ending.notices
          else
            "If you're asked to sign in, use the password from your old PDS."
            :: ending.notices ) }

(* the last page, for a browser that has started moving the account, if it's here now *)
let show_if_moved ?(find_moved = get_moved_account) (ctx : Xrpc.context) ~did
    ~otherwise =
  match%lwt find_moved did ctx.db with
  | Some actor ->
      let%lwt () = State.clear ctx.req in
      let%lwt () = Session.remember_move ctx.req did in
      let%lwt () = Server.ActivateAccount.renew_if_moved ~did ctx.db in
      show_finished ctx ~is_theirs:true actor
  | None ->
      otherwise ()

(* the move can have been finished in the meantime, from another browser or by the
   same form being sent twice. that's what the person should hear about then, and
   not why this request failed *)
let unless_finished (ctx : Xrpc.context) (state : State.t) f =
  match%lwt check_unfinished state ctx.db with
  | Ok actor ->
      f actor
  | Error e ->
      show_if_moved ctx ~did:state.did ~otherwise:(fun () ->
          let%lwt () = State.clear ctx.req in
          render_error ctx e )

(* whether this browser has just moved the account here, as long as nobody has signed out
   since, here or everywhere. it may not have been told that it's signed in *)
let has_just_moved (ctx : Xrpc.context)
    ({did; sessions_since; _} : Data_store.Types.actor) =
  match Session.find_move ctx.req with
  | Some (moved, time) ->
      moved = did && time >= sessions_since
      && Util.Time.now_ms () - time < Moved_accounts.max_age
  | None ->
      false

(* for the form that starts a move. browsers send it again if the page is loaded again
   while the last step is still being done, or after that. [is_it] is whether it's for the
   account with that did and handle *)
let unless_moved ?(find_moved = get_moved_account) (ctx : Xrpc.context) ~is_it f
    =
  match State.get ctx.req with
  | Some ({did; handle; _} as state) when is_it ~did ~handle ->
      (* waits if that's just being finished *)
      let%lwt _ = check_unfinished state ctx.db in
      show_if_moved ctx ~find_moved ~did ~otherwise:f
  | _ -> (
    match Session.find_move ctx.req with
    | None ->
        f ()
    | Some (did, _) -> (
      match%lwt find_moved did ctx.db with
      | Some ({handle; _} as actor)
        when is_it ~did ~handle && has_just_moved ctx actor ->
          show_finished ctx ~is_theirs:true actor
      | _ ->
          f () ) )

(* for a step that continues an unfinished move. every form says which account it's
   for, because there's only one unfinished move per browser, and another tab can
   have started one for another account *)
let with_state (ctx : Xrpc.context) fields f =
  let did = List.assoc_opt "did" fields in
  match State.get ctx.req with
  | None -> (
      let%lwt moved =
        match did with
        | Some did ->
            get_moved_account did ctx.db
        | None ->
            Lwt.return_none
      in
      match moved with
      | Some actor ->
          let%lwt is_logged_in = Session.is_logged_in ctx.req actor.did in
          show_finished ctx
            ~is_theirs:(is_logged_in || has_just_moved ctx actor)
            actor
      | None ->
          render_error ctx
            "There's no unfinished migration in this browser. If yours just \
             completed, sign in; otherwise, start over." )
  | Some state -> (
      unless_finished ctx state
      @@ fun actor ->
      if did <> Some state.did then
        let name handle =
          if String.starts_with ~prefix:"did:" handle then handle
          else "@" ^ handle
        in
        let%lwt error =
          match did with
          | None ->
              Lwt.return
                "That page was out of date, so nothing was changed. Continue \
                 on this page."
          | Some did ->
              (* forms only say which account once it's on this PDS *)
              let%lwt other =
                match%lwt Data_store.get_actor_by_identifier did ctx.db with
                | Some ({did= found; handle; _} : Data_store.Types.actor)
                  when found = did ->
                    Lwt.return (name handle, name handle)
                | _ ->
                    Lwt.return ("the other account", "it")
              in
              Lwt.return
                (Printf.sprintf
                   "That page was for a different account, so nothing was \
                    changed. You're now migrating %s in this browser. To \
                    continue migrating %s, cancel this migration and start \
                    again with %s. Cancelling undoes nothing."
                   (name state.handle) (fst other) (snd other) )
        in
        match state with
        | {local_repo= Ask _; _}
        | {plc_requested= true; _}
        | {spaces= {step= Blocked; _}; _}
        | {blob_failures_blocked= true; _} ->
            show_step ctx ~actor ~status:`Bad_Request ~error state
        | _ ->
            (* the page for copying files continues by itself *)
            render_error ctx ~state ~step:"error" error
      else
        match%lwt resume_from_state state with
        | Error e ->
            render_error ctx e
        | Ok old_client ->
            f ~old_client state )

(* the same, but only once it's clear which copy of the repo to use *)
let with_chosen_repo ctx fields f =
  with_state ctx fields
  @@ fun ~old_client (state : State.t) ->
  match state.local_repo with
  | Ask _ ->
      render ctx ~state "choose_repo"
  | _ ->
      f ~old_client state

let validate_authenticated_session ~did (session : Hermes.session) =
  if session.did = did then Ok ()
  else Error "The authenticated account does not match the resolved identity"

let get_address ctx = Xrpc.default_calc_key ctx |> Option.value ~default:""

let sync_repo (ctx : Xrpc.context) ?pds ?what ~old_client state =
  Ops.sync_repo ?pds ?what ~address:(get_address ctx) state old_client ctx.db

let import_blobs_batch ctx ~old_client ~did cids =
  Ops.import_blobs_batch ~address:(get_address ctx) ~did ~cids old_client

(* what's wrong with the did.json of an account that's waiting for it *)
let describe_did_web (identity : (State.identity, string) result) =
  match identity with
  | Ok (Here_with_other_key _) ->
      "Your DID document points to this PDS, but its publicKeyMultibase of \
       #atproto isn't the one below yet."
  | Ok (Here | Elsewhere _) ->
      "Your DID document doesn't point to this PDS yet. If you just changed \
       it, try again in a moment."
  | Error _ ->
      "Failed to load your DID document. Check that it's online and valid \
       JSON, and try again."

(* what's here if the identity of an account that's supposed to move here already
   points to this PDS *)
let describe_account_here did db =
  match%lwt Data_store.get_actor_by_identifier did db with
  | Some {deactivated_at= None; _} ->
      Lwt.return State.already_active
  | Some _ ->
      Lwt.return
        "Your identity already points to this PDS, but your account isn't \
         active here yet. If you started migrating it in another browser, \
         continue in that browser. Otherwise, sign in and reactivate it on \
         your account page. If you don't know your password here, you can \
         reset it."
  | None ->
      Lwt.return
        "Your identity points to this PDS, but there's no account for it here. \
         Contact the administrator of this PDS."

(* the ones that are left from an earlier stay stay as they are if this fails *)
let copy_preferences (ctx : Xrpc.context) ~old_client (state : State.t) :
    State.t Lwt.t =
  match%lwt
    match state.local_repo with
    | Keep _ ->
        (* they go with the copy that the person went back to *)
        Lwt.return_error ()
    | _ ->
        Remote.fetch_preferences old_client |> Lwt_result.map_error ignore
  with
  | Ok prefs ->
      let%lwt () =
        Data_store.put_preferences ~did:state.did
          ~prefs:(App.Bsky.Actor.Defs.preferences_to_yojson prefs)
          ctx.db
      in
      Lwt.return {state with preferences_copied= true}
  | Error () ->
      Lwt.return state

let show_missing_blobs ctx ~old_client (state : State.t) =
  let state =
    { state with
      plc_requested= false
    ; blob_failures_blocked= true
    ; missing_accepted= false }
  in
  let%lwt () = save ctx ~old_client state in
  render ctx ~state "blob_failures"

(* the page goes on by itself, once the old PDS sends more *)
let show_progress ctx ~old_client ?wait_until (state : State.t) =
  let blobs_wait_until =
    Option.fold ~none:0 ~some:(fun t -> int_of_float (ceil t)) wait_until
  in
  let state =
    { state with
      blobs_wait_until
    ; plc_requested= false
    ; blob_failures_blocked= false }
  in
  let%lwt () = save ctx ~old_client state in
  render ctx ~state "importing_data"

(* copies some of the account's spaces, and goes on with [next] once all of them are here,
   or the person has chosen to go on without the rest. [is_last] is for what changed since
   the first time, right before the identity moves *)
let copy_spaces (ctx : Xrpc.context) ~old_client ?(is_last = false)
    ?(on_progress = ignore) (state : State.t) ~on_error ~next =
  match%lwt
    Spaces.copy ~address:(get_address ctx) ~is_last state old_client ctx.db
  with
  | exception Remote_spaces.Not_unfinished ->
      unless_finished ctx state (fun _ -> on_error State.already_active)
  | exception exn ->
      Log.err (fun log ->
          log "migration %s: failed to copy spaces: %s" state.did
            (Printexc.to_string exn) ) ;
      on_error "Failed to copy your spaces. This PDS had an internal error."
  | {outcome; spaces; has_changed; gets_on} -> (
      let state = {state with spaces} in
      match outcome with
      | All_copied ->
          next ~has_changed state
      | Unfinished ->
          if gets_on then on_progress () ;
          show_progress ctx ~old_client state
      | Some_failed | Not_listed ->
          let state =
            {state with plc_requested= false; blob_failures_blocked= false}
          in
          let%lwt () = save ctx ~old_client state in
          show_space_problems ctx state )

let import_spaces ctx ~old_client ?on_progress (state : State.t) ~next =
  if state.spaces.step = Copied then next state
  else
    copy_spaces ctx ~old_client ?on_progress state
      ~next:(fun ~has_changed:_ state -> next state)
      ~on_error:(fun e ->
        let%lwt () = save ctx ~old_client state in
        render_error ctx ~state ~step:"error" e )

(* the old PDS might send more later, but how long that takes is up to the person *)
let max_stalls = 3

(* what a request has copied. [has_stopped] is whether the old PDS stopped sending
   for some of the time *)
type copied = {files: int; bytes: int; has_stopped: bool}

let nothing_copied = {files= 0; bytes= 0; has_stopped= false}

let add_batch copied ({imported; bytes; problem; _} : Ops.blob_batch) =
  { files= copied.files + imported
  ; bytes= copied.bytes + bytes
  ; has_stopped= copied.has_stopped || problem <> None }

(* one small file now and then isn't enough, if everything else is held up *)
let gets_on {files; bytes; has_stopped} =
  files > 0 && ((not has_stopped) || files >= 10 || bytes >= 1_000_000)

(* copies blobs until there are none left, and then goes on with [next]. a request
   only does this for a while, because browsers don't wait forever. [on_progress] is
   called if it got on, but isn't done *)
let rec import_blobs ?(until = Unix.gettimeofday () +. 15.)
    ?(copied = nothing_copied) ?(on_progress = ignore) ctx ~old_client
    (state : State.t) ~next =
  let did = state.did in
  let open Lwt_result.Syntax in
  let%lwt result =
    let* cids =
      Ops.list_missing_blobs ~did ~limit:50 ~cursor:state.blobs_cursor
    in
    let%lwt batch =
      if cids = [] then
        Lwt.return
          { Ops.imported= 0
          ; too_large= 0
          ; bytes= 0
          ; last_tried= state.blobs_cursor
          ; problem= None
          ; wait_until= None }
      else import_blobs_batch ctx ~old_client ~did cids
    in
    let { Ops.imported
        ; too_large
        ; last_tried= blobs_cursor
        ; problem
        ; wait_until
        ; _ } =
      batch
    in
    let copied = add_batch copied batch in
    let* blobs_failed = Ops.count_missing_blobs ~did () in
    let* left = Ops.count_missing_blobs ~did ~cursor:blobs_cursor () in
    let blobs_tried = state.blobs_tried || left = 0 in
    let state =
      { state with
        blobs_imported= state.blobs_imported + imported
      ; blobs_failed
      ; blobs_cursor
      ; blobs_tried
      ; blobs_untried= (if blobs_tried then 0 else left)
      ; blobs_too_large=
          (* all of them are tried again from the start *)
          ( if state.blobs_cursor = "" then too_large
            else state.blobs_too_large + too_large )
      ; blobs_refused= state.blobs_refused || problem = Some Too_many_requests
      }
    in
    let state =
      if imported > 0 then {state with blob_problem= None; blobs_stalled= 0}
      else if problem <> None then
        { state with
          blob_problem= problem
        ; blobs_stalled= state.blobs_stalled + 1 }
      else state
    in
    let from_start = {state with blobs_cursor= ""; blobs_refused= false} in
    Lwt.return_ok
      ( if blobs_failed = 0 then `Done from_start
        else if state.blobs_stalled >= max_stalls then `Some_missing state
        else
          match wait_until with
          | Some wait_until ->
              `Wait (state, copied, wait_until)
          | None when left > 0 ->
              `More (state, copied)
          | None when state.blobs_refused ->
              `More (from_start, copied)
          | None ->
              `Some_missing from_start )
  in
  let show_progress ?wait_until copied state =
    if gets_on copied then on_progress () ;
    show_progress ctx ~old_client ?wait_until state
  in
  match result with
  | Error e ->
      unless_finished ctx state
      @@ fun _ ->
      let%lwt () = save ctx ~old_client state in
      render_error ctx ~state ~step:"error" e
  | Ok (`Done state) ->
      next state
  | Ok (`Wait (state, copied, wait_until)) ->
      show_progress ~wait_until copied state
  | Ok (`Some_missing state) ->
      show_missing_blobs ctx ~old_client state
  | Ok (`More (state, copied)) when Unix.gettimeofday () < until ->
      import_blobs ~until ~copied ~on_progress ctx ~old_client state ~next
  | Ok (`More (state, copied)) ->
      show_progress copied state

(* tries each of [cids] once. gives up after a while, or when the old PDS doesn't
   send any more *)
let import_blobs_once ?(until = Unix.gettimeofday () +. 15.) ctx ~old_client
    (state : State.t) cids =
  let rec go (state : State.t) = function
    | [] ->
        Lwt.return (state, `Tried_all)
    | _ when Unix.gettimeofday () > until ->
        Lwt.return (state, `Gave_up None)
    | cids :: rest -> (
        let%lwt {imported; too_large; problem; wait_until; _} =
          import_blobs_batch ctx ~old_client ~did:state.did cids
        in
        let state =
          { state with
            blobs_imported= state.blobs_imported + imported
          ; blobs_too_large= state.blobs_too_large + too_large }
        in
        match problem with
        | None ->
            go state rest
        | Some _ ->
            Lwt.return (state, `Gave_up wait_until) )
  in
  go state (User_store.Bulk.chunk_list 50 cids)

(* the ones that the person chose to go on without. they can be there by now, or
   there wasn't enough time to try them *)
let retry_accepted_blobs ctx ~old_client (state : State.t) =
  if state.missing_accepted then
    let%lwt cids =
      Ops.list_all_missing_blobs ~did:state.did
      |> Lwt.map (Result.value ~default:[])
    in
    let tried, untried =
      List.partition (fun cid -> cid <= state.blobs_cursor) cids
    in
    let%lwt after, result =
      import_blobs_once ctx ~old_client
        {state with blobs_too_large= 0}
        (untried @ tried)
    in
    let state =
      match result with
      | `Tried_all ->
          after
      | `Gave_up _ ->
          { after with
            blobs_too_large= max state.blobs_too_large after.blobs_too_large }
    in
    let%lwt missing = Ops.count_missing_blobs ~did:state.did () in
    (* if there are more now, they only agreed to the number from before *)
    let blobs_failed =
      min state.blobs_failed (Result.value missing ~default:state.blobs_failed)
    in
    Lwt.return {state with blobs_failed}
  else Lwt.return state

(* like import_blobs, but in a single request if possible, because the person has
   already entered their code. [known] are the ones they chose to go on without, or
   [accepted] is how many, if it's not clear which *)
let import_new_blobs ~until ctx ~old_client ~known ~accepted (state : State.t)
    ~on_error ~next =
  let known = String_set.of_list known in
  let list_new () =
    Ops.list_all_missing_blobs ~did:state.did
    |> Lwt_result.map (fun missing ->
        ( List.length missing
        , List.filter (fun cid -> not (String_set.mem cid known)) missing ) )
  in
  match%lwt list_new () with
  | Error e ->
      on_error state e
  | Ok (blobs_failed, []) ->
      next {state with blobs_failed}
  | Ok (_, cids) -> (
      let state =
        (* the ones from before are tried again too *)
        if String_set.is_empty known then {state with blobs_too_large= 0}
        else state
      in
      let%lwt state, result =
        import_blobs_once ~until ctx ~old_client state cids
      in
      match%lwt list_new () with
      | Error e ->
          on_error state e
      | Ok (blobs_failed, []) ->
          next {state with blobs_failed}
      | Ok (blobs_failed, _) when blobs_failed <= accepted ->
          next {state with blobs_failed; missing_accepted= true}
      | Ok (blobs_failed, _) -> (
          let state =
            { state with
              blobs_failed
            ; blobs_cursor= ""
            ; blob_problem= None
            ; blobs_stalled= 0
            ; blobs_refused= false
            ; blobs_tried= false
            ; blobs_untried= 0
            ; missing_accepted= false }
          in
          match result with
          | `Gave_up wait_until ->
              show_progress ctx ~old_client ?wait_until state
          | `Tried_all ->
              show_missing_blobs ctx ~old_client state ) )

let choose_repo ctx ~old_client state =
  let%lwt () = save ctx ~old_client state in
  render ctx ~state "choose_repo"

let kept_copy_gone ctx ~old_client (state : State.t) =
  let state = {state with local_repo= Undecided; plc_requested= false} in
  let%lwt () = save ctx ~old_client state in
  render_error ctx ~state ~step:"error"
    "The older copy on this PDS was replaced in the meantime. Trying again \
     will use the copy on your current PDS."

(* the old PDS stays in use while the person waits for their code or updates their
   DID document. this copies what changed there before the identity moves, because
   nothing is copied after that. it looks again if that took a while, but not for
   ever, because some accounts never stop posting *)
let rec with_latest_changes ?(rounds = 3) ctx ~old_client ~is_here
    (state : State.t) ~next =
  (* what failed, and what that means. errors from fetching the repo start with it,
     and the others get it in front *)
  let failed =
    if is_here then "Failed to copy your latest changes"
    else
      "Failed to copy your latest changes, so your account hasn't been \
       migrated yet"
  in
  let on_error (state : State.t) e =
    unless_finished ctx state
    @@ fun actor ->
    let%lwt () = save ctx ~old_client state in
    let e = if String.ends_with ~suffix:"." e then e else e ^ "." in
    let error =
      if e = State.already_active then e
      else
        let e =
          if String.starts_with ~prefix:failed e then e else failed ^ ". " ^ e
        in
        if is_here then
          e
          ^ " Your identity already points to this PDS. If your old PDS is \
             gone for good, you can sign in here and reactivate your account \
             on your account page, without its latest changes. If the password \
             from your old PDS doesn't work here, you can reset it."
        else e
    in
    if state.plc_requested then
      show_step ctx ~actor ~status:`Bad_Request ~error state
    else
      render_error ctx ~state
        ~step:(if is_here then "error_identity_here" else "error")
        error
  in
  match%lwt
    if state.missing_accepted then Ops.list_all_missing_blobs ~did:state.did
    else Lwt.return_ok []
  with
  | Error e ->
      on_error state e
  | Ok known -> (
      (* they can only have agreed to as many as they were told about *)
      let accepted = if state.missing_accepted then state.blobs_failed else 0 in
      let missing_accepted =
        state.missing_accepted && List.length known <= accepted
      in
      let known = if missing_accepted then known else [] in
      let before = {state with missing_accepted} in
      (* the identity can point here already, and then that's the old PDS *)
      let pds = if is_here then Some "old PDS" else None in
      match%lwt sync_repo ctx ?pds ~what:failed ~old_client before with
      (* if it's unchanged, the request that copied it can have been interrupted
         before the media was here too *)
      | Ok (Unchanged state | Imported state) ->
          copy_spaces ctx ~old_client ~is_last:true state
            ~on_error:(on_error state) ~next:(fun ~has_changed state ->
              (* not shared with the other rounds, because copying the repo again can
             take longer than all of it *)
              let until = Unix.gettimeofday () +. 15. in
              import_new_blobs ~until ctx ~old_client ~known ~accepted state
                ~on_error ~next:(fun after ->
                  let is_settled =
                    after.head = before.head
                    && after.blobs_imported = before.blobs_imported
                    && not has_changed
                  in
                  if is_settled || rounds <= 1 then next after
                  else
                    with_latest_changes ~rounds:(rounds - 1) ctx ~old_client
                      ~is_here after ~next ) )
      | Ok (Undecided state) ->
          choose_repo ctx ~old_client state
      | Error Kept_copy_gone ->
          kept_copy_gone ctx ~old_client state
      | Error (Failed e) ->
          on_error state e )

let check_identity (state : State.t) db =
  match%lwt Data_store.get_actor_by_identifier state.did db with
  | None ->
      Lwt.return_ok (State.Elsewhere None)
  | Some actor ->
      State.check_identity ~actor

let is_identity_here state db =
  check_identity state db |> Lwt.map (( = ) (Ok State.Here))

(* whether apps can find the key that this PDS has for what the account writes in
   spaces *)
let has_published_kem_key did =
  match%lwt Id_resolver.Did.resolve did with
  | Ok doc ->
      Id_resolver.Did.Document.get_verification_key doc ("#" ^ Plc.kem_method)
      |> Option.is_some |> Lwt.return
  | Error _ ->
      Lwt.return_true

(* what was written on the old PDS in the last moments of the move isn't here *)
let describe_last_changes repo (spaces : Spaces.last_changes) : string list =
  let in_repo =
    match (repo, spaces) with
    | `Up_to_date, _ ->
        []
    | `Behind, _ ->
        [ "Changes made to your records on your old PDS while the migration \
           was finishing, such as a new post, aren't on this PDS." ]
    | `Unknown, Unknown {has_spaces= true} ->
        [ "Failed to check whether any data, such as a new post, changed on \
           your old PDS or in your spaces there while the migration was \
           finishing." ]
    | `Unknown, _ ->
        [ "Failed to check whether any records, such as a new post, changed on \
           your old PDS while the migration was finishing." ]
  in
  let in_spaces =
    match (spaces, repo) with
    | Up_to_date, _ | Unknown _, `Unknown ->
        []
    | Behind, _ ->
        [ "Changes made in your spaces on your old PDS while the migration was \
           finishing aren't on this PDS." ]
    | Unknown {has_spaces= true}, _ ->
        [ "Failed to check whether any data in your spaces on your old PDS \
           changed while the migration was finishing." ]
    | Unknown {has_spaces= false}, _ ->
        [ "Failed to check whether an app created a space for your account on \
           your old PDS while the migration was finishing. " ^ Spaces.definition
          ^ " If you've never used an app with spaces, none was created." ]
  in
  in_repo @ in_spaces

(* returns the last page, and which of the account's own spaces have been copied *)
let complete (ctx : Xrpc.context) ~old_client (state : State.t)
    ({password_updated; email_in_use} : Ops.login_update) =
  let did = state.did in
  let%lwt () = Session.log_in_did ctx.req did in
  let%lwt () = State.clear ctx.req in
  let%lwt () = Session.remember_move ctx.req did in
  let%lwt missing = Ops.count_missing_blobs ~did () in
  let state =
    {state with blobs_failed= Result.value missing ~default:state.blobs_failed}
  in
  let is_kept = match state.local_repo with Keep _ -> true | _ -> false in
  (* something can still have been posted there while the identity was updated *)
  let%lwt last_commit, spaces =
    Lwt.both
      ( if is_kept then Lwt.return `Up_to_date
        else Remote.look_for_changes ~did ~head:state.head old_client )
      (Spaces.summarize state old_client ctx.db)
  in
  (* what's missing can still be recovered from there *)
  let old_account_kept =
    missing <> Ok 0 || last_commit <> `Up_to_date || not spaces.is_complete
  in
  let%lwt old_account_deactivated, old_account_deactivation_error =
    if old_account_kept then Lwt.return (false, None)
    else
      match%lwt Remote.deactivate_account old_client with
      | Ok () ->
          Lwt.return (true, None)
      | Error e ->
          Log.warn (fun log ->
              log "migration %s: failed to deactivate old account: %s" did e ) ;
          Lwt.return (false, Some e)
  in
  let%lwt email =
    Data_store.get_actor_by_identifier did ctx.db
    |> Lwt.map (Option.map (fun {Data_store.Types.email; _} -> email))
  in
  let%lwt has_kem_key =
    if is_did_web did && Env.spaces_enabled then has_published_kem_key did
    else Lwt.return_true
  in
  let notices =
    spaces.notices
    @ describe_last_changes last_commit spaces.last_changes
    @ List.filter_map Fun.id
        [ (if password_updated then Some sign_in_notice else None)
        ; ( if password_updated then
              Some
                "Browsers and apps signed in to your account on this PDS \
                 before the migration are now signed out. Passkeys, security \
                 keys, and backup codes from before were deleted, and \
                 two-factor authentication was turned off. You can set them up \
                 again on the security page."
            else None )
        ; ( match (email_in_use, email) with
          | Some in_use, Some email when email = Ops.no_email ~did ->
              Some
                (Printf.sprintf
                   "Your account has no email address here yet, because \
                    another account on this PDS uses %s. You can add one on \
                    your account page."
                   in_use )
          | None, Some email
            when email = Ops.no_email ~did
                 && Option.is_none (Identity_util.validate_email state.email) ->
              Some
                "Your account has no email address on this PDS yet, because \
                 your old PDS didn't send yours. You can add it on your \
                 account page."
          | Some in_use, Some email ->
              Some
                (Printf.sprintf
                   "Your email address here is still %s, because another \
                    account on this PDS uses %s."
                   email in_use )
          | _ ->
              None )
        ; ( if state.preferences_copied || is_kept then None
            else
              Some
                "Failed to copy your preferences, like muted words and saved \
                 feeds, from your old PDS. Check them in the apps you use." )
        ; ( if has_kem_key then None
            else
              Some
                "Your DID document doesn't have the key for spaces \
                 (#atproto_kem) yet, so apps can't verify that your records in \
                 spaces are from you. The identity page shows what to add." ) ]
  in
  let ending =
    { Moved_accounts.blobs_failed= state.blobs_failed
    ; old_account_deactivated
    ; old_account_deactivation_error
    ; old_account_kept
    ; notices }
  in
  Moved_accounts.remember did ending ;
  let%lwt page = show_ending ctx ~state ending in
  Lwt.return (page, spaces.copied)

type refusal =
  | Already_finished
  | Repo_changed
      (** from another browser, after this request made sure that it's the right
          one *)
  | Not_published of string
  | Maybe_published  (** the directory didn't answer, and still doesn't *)
  | Failed of exn

(* the last step. [publish] updates the identity, unless it points here already.
   where a move that was interrupted after that ends up too *)
let rec finish ?(attempts = 5) ?publish (ctx : Xrpc.context) ~old_client
    (state : State.t) ~on_error =
  let did = state.did in
  let is_here = Option.is_none publish in
  let not_published e =
    let e = if String.ends_with ~suffix:"." e then e else e ^ "." in
    (* some reasons are from the PLC directory, without a capital *)
    let e = String.capitalize_ascii e in
    on_error
      ( if is_here then e
        else
          Printf.sprintf
            "%s. %s Before you try again, resend the confirmation code and use \
             the new one."
            Remote.not_updated e )
  in
  let maybe_published () =
    on_error
      (Printf.sprintf
         "Failed to check whether your identity was updated%s. Try again in a \
          few minutes; if it was, that will complete the migration."
         (if is_did_web did then "" else " in the PLC directory") )
  in
  (* nothing else can change the repo while this runs, or before the account is
     active. after that, nobody replaces it anymore *)
  let prepare ~is_published () =
    let open Lwt_result.Syntax in
    let* _ =
      State.check_unfinished state ctx.db
      |> Lwt_result.map_error (fun _ -> Already_finished)
    in
    let%lwt commit = Ops.get_local_commit did in
    let* () =
      if Option.map fst commit = state.head then Lwt.return_ok ()
      else Lwt.return_error Repo_changed
    in
    let%lwt () = Spaces.expect_end state in
    let* () = Option.value publish ~default:Lwt.return_ok () in
    is_published () ;
    let%lwt login =
      Ops.update_login ~did ~email:state.email
        ~new_password_hash:state.new_password_hash ctx.db
    in
    Lwt.return_ok login
  in
  match%lwt
    while_finishing did
    @@ fun is_published ->
    match%lwt
      Server.ActivateAccount.activate_if ~is_confirmed:true ~did ctx.db
        ~prepare:(prepare ~is_published)
    with
    | Ok login ->
        complete ctx ~old_client state login |> Lwt_result.ok
    | Error refusal ->
        Lwt.return_error refusal
    | exception exn ->
        Lwt.return_error (Failed exn)
  with
  | Ok (page, own) ->
      (* others are told that the account isn't on its old PDS anymore *)
      let%lwt () = Spaces.catch_up state old_client ctx.db ~own in
      let%lwt () = Spaces.forget_finished ~did in
      Lwt.return page
  | Error Already_finished ->
      unless_finished ctx state (fun _ -> on_error State.already_active)
  | Error (Not_published e) ->
      not_published e
  | Error Maybe_published ->
      maybe_published ()
  | Error Repo_changed when attempts > 1 ->
      with_latest_changes ctx ~old_client ~is_here state ~next:(fun state ->
          finish ~attempts:(attempts - 1) ?publish ctx ~old_client state
            ~on_error )
  | Error Repo_changed ->
      (* when the code was used, not_published says how to try again *)
      not_published
        ( "Your account is also being migrated in another tab or browser. \
           Close this page everywhere else"
        ^ if is_here then " and try again." else "." )
  | Error (Failed exn) -> (
      Log.err (fun log ->
          log "migration %s: failed to activate account: %s" did
            (Printexc.to_string exn) ) ;
      match%lwt check_identity state ctx.db with
      | Ok Here ->
          let state = {state with plc_requested= false} in
          let%lwt () = save ctx ~old_client state in
          (* the page says what that means for the account *)
          render_error ctx ~state ~step:"error_identity_here"
            "Failed to activate your account on this PDS. Your identity \
             already points here."
      | Ok _ ->
          not_published "This PDS had an internal error."
      | Error _ ->
          maybe_published () )

(* accounts that lived here before might not have one yet *)
let add_kem_key (ctx : Xrpc.context) ~did =
  Data_store.add_kem_key ctx.db ~did
    ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)

(* once everything has been copied, what's left is to update the identity. [rounds]
   is for with_latest_changes *)
let finish_import ?rounds (ctx : Xrpc.context) ~old_client (state : State.t) =
  let%lwt state = copy_preferences ctx ~old_client state in
  let has_tried = state.plc_requested in
  let state = {state with blob_failures_blocked= false; plc_requested= true} in
  unless_finished ctx state
  @@ fun actor ->
  let show ?(actor = actor) ?error ?message state =
    let%lwt () = save ctx ~old_client state in
    show_step ctx ~actor ?error ?message state
  in
  match%lwt State.check_identity ~actor with
  | Ok Here ->
      let%lwt handle =
        match%lwt Id_resolver.Did.resolve state.did with
        | Ok {also_known_as= Some names; _} -> (
          match Remote.find_handle names with
          | Some handle ->
              Ops.update_handle ~did:state.did ~handle ctx.db
              |> Lwt.map (Result.value ~default:actor.handle)
          | None ->
              Lwt.return actor.handle )
        | _ ->
            Lwt.return actor.handle
      in
      (* it can have been a while since the repo was copied, and nothing else has
         made sure yet that it's still the latest *)
      with_latest_changes ?rounds ctx ~old_client ~is_here:true
        {state with handle} ~next:(fun state ->
          finish ctx ~old_client state ~on_error:(fun error ->
              show ~error state ) )
  | identity when is_did_web state.did -> (
      let error =
        if has_tried then Some (describe_did_web identity) else None
      in
      let%lwt () =
        if Env.spaces_enabled then add_kem_key ctx ~did:state.did
        else Lwt.return_unit
      in
      (* with that key *)
      match%lwt Data_store.get_actor_by_identifier state.did ctx.db with
      | Some actor ->
          show ~actor ?error state
      | None ->
          show ?error state )
  | _ -> (
    match%lwt Remote.request_plc_signature old_client with
    | Ok () ->
        show state
          ~message:
            "Data import complete! Check your email for a confirmation code."
    | Error e ->
        show state ~error:e )

let import_data ctx ~old_client (state : State.t) ~on_error =
  match%lwt sync_repo ctx ~old_client state with
  | Ok (Unchanged state | Imported state) ->
      import_spaces ctx ~old_client state ~next:(fun state ->
          import_blobs ctx ~old_client state
            ~next:(finish_import ctx ~old_client) )
  | Ok (Undecided state) ->
      choose_repo ctx ~old_client state
  | Error Kept_copy_gone ->
      kept_copy_gone ctx ~old_client state
  | Error (Failed e) ->
      unless_finished ctx state (fun _ -> on_error e)

let update_identity (ctx : Xrpc.context) ~old_client ~plc_token (state : State.t)
    =
  let did = state.did in
  let on_error e =
    (* if the form was sent twice, the other request can be about to finish *)
    let%lwt () = User_store.with_account_lock did Lwt.return in
    unless_finished ctx state
    @@ fun _ ->
    let%lwt () = save ctx ~old_client state in
    render_error ctx ~state ~step:"enter_plc_token" e
  in
  let%lwt old_credentials, plc_data =
    Lwt.both
      (Remote.get_recommended_credentials old_client)
      (Remote.get_plc_data ~did)
  in
  match (old_credentials, plc_data) with
  | Error e, _ | _, Error e ->
      on_error e
  | Ok old_credentials, Ok {rotation_keys; handle} -> (
    match%lwt
      (* it can have changed since the move was started *)
      Ops.update_handle ~did
        ~handle:(Option.value handle ~default:state.handle)
        ctx.db
    with
    | Error e ->
        on_error e
    | Ok handle -> (
        let state = {state with handle} in
        let old_pds_keys =
          Option.value ~default:[] old_credentials.rotation_keys
        in
        let keys_to_preserve =
          List.filter (fun k -> not (List.mem k old_pds_keys)) rotation_keys
        in
        let%lwt () = add_kem_key ctx ~did in
        unless_finished ctx state
        @@ fun actor ->
        let credentials =
          Plc.get_recommended_credentials ~handle:actor.handle
            ~signing_key:actor.signing_key ~kem_key:actor.kem_key
            ~extra_rotation_keys:keys_to_preserve ()
        in
        let open Lwt_result.Syntax in
        match%lwt
          let* operation =
            Remote.sign_plc_operation old_client ~token:plc_token ~credentials
          in
          Lwt.return (Plc.signed_operation_of_yojson operation)
        with
        | Error e ->
            on_error e
        | Ok operation ->
            (* it can have been accepted even though the answer was lost *)
            let unless_published e =
              match%lwt check_identity state ctx.db with
              | Ok Here ->
                  Lwt.return_ok ()
              | Ok _ ->
                  Lwt.return_error (Not_published e)
              | Error _ ->
                  Lwt.return_error Maybe_published
            in
            let publish () =
              match%lwt
                Ops.submit_plc_operation ~did ~handle:actor.handle
                  ~kem_key:actor.kem_key ~operation ctx.db
              with
              | Ok () ->
                  Lwt.return_ok ()
              | Error e ->
                  unless_published e
              | exception exn ->
                  Log.warn (fun log ->
                      log "migration %s: failed to submit PLC operation: %s" did
                        (Printexc.to_string exn) ) ;
                  unless_published "the PLC directory couldn't be reached"
            in
            finish ~publish ctx ~old_client state ~on_error ) )

let is_did expected ~did ~handle:_ = did = expected

(* for what was typed in, if it's not clear whose it is *)
let is_named identifier ~did ~handle =
  identifier = did
  || String.lowercase_ascii identifier = String.lowercase_ascii handle

(* for an account whose identity points here *)
let show_account_here (ctx : Xrpc.context) did ~render_error =
  let%lwt () =
    match State.get ctx.req with
    | Some state when state.did = did ->
        (* it can have been updated a moment ago, by a request that has yet to hear that it
           was *)
        Lwt.pick
          [ Lwt.protected (User_store.with_account_lock did Lwt.return)
          ; Lwt_unix.sleep 15. ]
    | _ ->
        Lwt.return_unit
  in
  unless_moved ctx ~is_it:(is_did did)
  @@ fun () ->
  let%lwt e = describe_account_here did ctx.db in
  render_error e

let start (ctx : Xrpc.context) ~old_client ~identifier ~password ~invite_code
    ~did ~handle ~old_pds ~old_signing_key =
  let render_error ctx e =
    unless_moved ctx ~is_it:(is_did did) (fun () ->
        render_error ctx ~identifier ?invite_code e )
  in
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
            Option.bind session.email Identity_util.validate_email
            |> Option.value ~default:(Printf.sprintf "%s@%s" did Env.hostname)
          in
          let import ~handle ~new_password_hash =
            match%lwt Data_store.get_actor_by_identifier did ctx.db with
            | None | Some {deactivated_at= None; _} ->
                render_error ctx State.already_active
            | Some {deactivated_at; _} ->
                (* what was said about an earlier move doesn't matter anymore *)
                Moved_accounts.forget did ;
                import_data ctx ~old_client ~on_error:(render_error ctx)
                  { did
                  ; handle
                  ; old_pds
                  ; session= `Null
                  ; email
                  ; blobs_imported= 0
                  ; blobs_failed= 0
                  ; blobs_cursor= ""
                  ; blobs_wait_until= 0
                  ; blob_problem= None
                  ; blobs_stalled= 0
                  ; blobs_refused= false
                  ; blobs_tried= false
                  ; blobs_untried= 0
                  ; blobs_too_large= 0
                  ; plc_requested= false
                  ; blob_failures_blocked= false
                  ; deactivated_at
                  ; old_signing_key
                  ; local_repo= Undecided
                  ; imported_rev= None
                  ; head= None
                  ; missing_accepted= false
                  ; preferences_copied= false
                  ; new_password_hash
                  ; spaces= State.no_spaces }
          in
          match%lwt
            Ops.create_account ~email ~handle ~password ~did ~service_auth_token
              ?invite_code ctx.db
          with
          | Ok _signing_key_did ->
              import ~handle ~new_password_hash:None
          | Error e when String.starts_with ~prefix:"RESUMABLE:" e -> (
            match%lwt
              Ops.continue_account ~did ~handle ~email ~password ctx.db
            with
            | Error e ->
                render_error ctx e
            | Ok {handle; new_password_hash; renewed} ->
                let%lwt () = Spaces.start_over ?renewed ~did ~old_pds ctx.db in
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
  let render_error = render_error ~identifier ?invite_code in
  if String.length identifier = 0 then
    render_error ctx "Please enter your handle or DID"
  else if String.length password = 0 then
    render_error ctx "Please enter your password"
  else
    match%lwt Remote.resolve_identity identifier with
    | Error e ->
        unless_moved ctx ~is_it:(is_named identifier) (fun () ->
            render_error ctx e )
    | Ok (did, _, old_pds, _) when State.is_this_pds old_pds ->
        show_account_here ctx did ~render_error:(render_error ctx)
    | Ok (did, handle, old_pds, old_signing_key) -> (
        let unless_moved = unless_moved ctx ~is_it:(is_did did) in
        match%lwt
          Remote.create_session ~service:old_pds ~identifier ~password ()
        with
        | Remote.AuthError e ->
            unless_moved (fun () -> render_error ctx e)
        | Remote.AuthNeeds2FA ->
            unless_moved (fun () ->
                render ctx ~identifier ~old_pds ?invite_code "enter_2fa" )
        | Remote.AuthSuccess old_client ->
            start ctx ~old_client ~identifier ~password ~invite_code ~did
              ~handle ~old_pds ~old_signing_key )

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
  let render_error = render_error ~identifier ?invite_code in
  let ask_again ~old_pds = render_error ctx ~step:"enter_2fa" ~old_pds in
  if String.length auth_factor_token = 0 then
    ask_again ~old_pds "Please enter your authentication code"
  else
    match%lwt Remote.resolve_identity identifier with
    | Error e ->
        unless_moved ctx ~is_it:(is_named identifier) (fun () ->
            ask_again ~old_pds e )
    | Ok (did, _, old_pds, _) when State.is_this_pds old_pds ->
        show_account_here ctx did ~render_error:(render_error ctx)
    (* Re-resolve the service instead of trusting the hidden form value. *)
    | Ok (did, handle, old_pds, old_signing_key) -> (
        let ask_again e =
          unless_moved ctx ~is_it:(is_did did) (fun () -> ask_again ~old_pds e)
        in
        match%lwt
          Remote.create_session ~service:old_pds ~identifier ~password
            ~auth_factor_token ()
        with
        | Remote.AuthError e ->
            ask_again e
        | Remote.AuthNeeds2FA ->
            ask_again "Invalid authentication code. Please try again."
        | Remote.AuthSuccess old_client ->
            start ctx ~old_client ~identifier ~password ~invite_code ~did
              ~handle ~old_pds ~old_signing_key )

let handle_choose_repo (ctx : Xrpc.context) fields choice =
  with_state ctx fields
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

let continue_import ?on_progress ?(without_missing = false) (ctx : Xrpc.context)
    ~old_client (state : State.t) =
  let state =
    if without_missing then {state with missing_accepted= true} else state
  in
  let next ?rounds (state : State.t) =
    import_spaces ctx ~old_client ?on_progress state ~next:(fun state ->
        if state.missing_accepted then
          finish_import ?rounds ctx ~old_client state
        else
          let state =
            (* the person wants to try again *)
            if state.blob_failures_blocked then
              {state with blob_problem= None; blobs_stalled= 0}
            else state
          in
          import_blobs ?on_progress ctx ~old_client state
            ~next:(finish_import ?rounds ctx ~old_client) )
  in
  (* once the identity can be updated, the page doesn't go on by itself anymore *)
  if is_did_web state.did && state.plc_requested then
    let%lwt state =
      if without_missing then Lwt.return state
      else retry_accepted_blobs ctx ~old_client state
    in
    let%lwt is_here = is_identity_here state ctx.db in
    with_latest_changes ctx ~old_client ~is_here state ~next:(next ~rounds:1)
  else next state

(* the person wants to try again if something couldn't be copied *)
let retry_spaces ({spaces; _} as state : State.t) =
  if spaces.step = Blocked then
    {state with spaces= {spaces with step= To_list; stalled= 0; unlisted= None}}
  else state

let handle_continue_blobs ?on_progress ctx fields ~without_missing =
  with_chosen_repo ctx fields
  @@ fun ~old_client state ->
  continue_import ?on_progress ctx ~old_client ~without_missing
    (retry_spaces state)

(* there's a field for each space, with its address and which copy to use *)
let copy_field = "copy:"

let handle_choose_spaces ?on_progress ctx fields =
  with_chosen_repo ctx fields
  @@ fun ~old_client state ->
  let choices =
    List.filter_map
      (fun (name, value) ->
        if String.starts_with ~prefix:copy_field name then
          let start = String.length copy_field in
          let uri = String.sub name start (String.length name - start) in
          match value with
          | "here" ->
              Some (uri, `Here)
          | "there" ->
              Some (uri, `There)
          | _ ->
              None
        else None )
      fields
  in
  match%lwt Spaces.choose_copies state old_client ctx.db choices with
  | exception Remote_spaces.Not_unfinished ->
      unless_finished ctx state (fun _ ->
          render_error ctx ~state ~step:"error" State.already_active )
  | true ->
      continue_import ?on_progress ctx ~old_client (retry_spaces state)
  | false ->
      let status, error =
        if choices = [] then
          (Some `Bad_Request, Some "Please choose a copy of each space.")
        else (None, None)
      in
      show_space_problems ctx state ?status ?error

let handle_continue_without_spaces ?on_progress ctx fields =
  with_chosen_repo ctx fields
  @@ fun ~old_client state ->
  let go_on = continue_import ?on_progress ctx ~old_client in
  (* the form can have been sent twice *)
  if state.spaces.step = Copied then go_on state
  else
    match%lwt Spaces.accept_problems state ctx.db with
    | exception Remote_spaces.Not_unfinished ->
        unless_finished ctx state (fun _ ->
            render_error ctx ~state ~step:"error" State.already_active )
    | Ok spaces ->
        go_on {state with spaces}
    | Error spaces ->
        let state = {state with spaces} in
        let%lwt () = save ctx ~old_client state in
        show_space_problems ctx state ~status:`Bad_Request
          ~error:
            "More of your spaces need attention than when you opened that \
             page, so nothing was changed."

let handle_submit_plc_token (ctx : Xrpc.context) fields =
  with_chosen_repo ctx fields
  @@ fun ~old_client state ->
  let plc_token =
    List.assoc_opt "plc_token" fields |> Option.value ~default:"" |> String.trim
  in
  if String.length plc_token = 0 then
    render_error ctx ~step:"enter_plc_token" ~state
      "Please enter the confirmation code from your email"
  else
    let%lwt state = retry_accepted_blobs ctx ~old_client state in
    (* the identity can have been updated by an earlier attempt already *)
    let%lwt is_here = is_identity_here state ctx.db in
    with_latest_changes ctx ~old_client ~is_here state ~next:(fun state ->
        let%lwt state = copy_preferences ctx ~old_client state in
        if is_here then
          finish ctx ~old_client state ~on_error:(fun e ->
              let%lwt () = save ctx ~old_client state in
              render_error ctx ~state ~step:"enter_plc_token" e )
        else update_identity ctx ~old_client ~plc_token state )

let handle_resend_plc_token (ctx : Xrpc.context) fields =
  with_chosen_repo ctx fields
  @@ fun ~old_client state ->
  let%lwt result = Remote.request_plc_signature old_client in
  let%lwt () = save ctx ~old_client state in
  match result with
  | Error e ->
      render ctx ~state ~error:e "enter_plc_token"
  | Ok () ->
      render ctx ~state ~message:"Confirmation code resent! Check your email."
        "enter_plc_token"

(* cancelling only applies to the move that the page was about *)
let handle_cancel (ctx : Xrpc.context) fields =
  let%lwt () =
    match State.get ctx.req with
    | Some {did; _} when List.assoc_opt "did" fields = Some did ->
        State.clear ctx.req
    | _ ->
        Lwt.return_unit
  in
  render ctx "enter_credentials"

(* the same as loading the page again, but says why nothing happened *)
let show_current (ctx : Xrpc.context) ?by_itself ?status ?identifier
    ?(wait = Fun.id) error =
  match State.get ctx.req with
  | None ->
      render ctx ?status ?identifier ?error "enter_credentials"
  | Some state ->
      unless_finished ctx state
      @@ fun actor ->
      show_step ctx ~actor ?by_itself ?status ?error (wait state)

let get_handler = Xrpc.handler (fun ctx -> show_current ctx None)

(* takes [points] from what the network has left for this action *)
let count_request ?(points = 1) ~action (ctx : Xrpc.context) =
  let apply nsid ~per_hour ~per_day =
    Xrpc.apply_rate_limits ~nsid
      (List.map
         (fun (duration_ms, max_points) ->
           Xrpc.Route
             { duration_ms
             ; points= max_points
             ; calc_key= None
             ; calc_points= Some (fun _ -> points) } )
         [(Util.Time.hour, per_hour); (Util.Time.day, per_day)] )
      ctx
  in
  let is_last_step =
    match (action, State.get ctx.req) with
    | ( ( "choose_spaces"
        | "continue_without_spaces"
        | "continue_without_blobs"
        | "submit_plc_token"
        | "resend_plc_token" )
      , _ )
    | "continue_blobs", Some {plc_requested= true; _} ->
        true
    | _ ->
        false
  in
  if action <> "cancel_migration" then
    try apply "migrate" ~per_hour:120 ~per_day:300
    with Rate_limiter.Rate_limit_exceeded _ when is_last_step ->
      (* somebody who has come this far can still finish, even if copying took all
         of the others *)
      apply "migrate-last-steps" ~per_hour:30 ~per_day:100

(* the page sends these by itself *)
let is_by_itself action = action = "continue_blobs"

let show_rate_limit (ctx : Xrpc.context) ~action
    ({ms_before_next; _} : Rate_limiter.status) =
  let seconds = (ms_before_next / 1000) + 1 in
  let error =
    Printf.sprintf "Too many requests from your network. Try again in %s."
      (Frontend.MigratePage.describe_wait seconds)
  in
  let wait (state : State.t) =
    let until = int_of_float (Unix.gettimeofday ()) + seconds in
    {state with blobs_wait_until= max until state.blobs_wait_until}
  in
  show_current ctx ~by_itself:(is_by_itself action) ~status:`Too_Many_Requests
    ~wait (Some error)

let handle_action (ctx : Xrpc.context) fields = function
  | "start_migration" ->
      handle_start_migration ctx fields
  | "continue_blobs" as action ->
      (* a large account needs hundreds of these, so they only count if they don't
         get anywhere *)
      let on_progress () = count_request ~points:(-1) ~action ctx in
      handle_continue_blobs ctx fields ~on_progress ~without_missing:false
  | "choose_spaces" as action ->
      let on_progress () = count_request ~points:(-1) ~action ctx in
      handle_choose_spaces ctx fields ~on_progress
  | "continue_without_spaces" as action ->
      let on_progress () = count_request ~points:(-1) ~action ctx in
      handle_continue_without_spaces ctx fields ~on_progress
  | "continue_without_blobs" ->
      handle_continue_blobs ctx fields ~without_missing:true
  | "use_old_pds_repo" ->
      handle_choose_repo ctx fields `Old_pds
  | "use_local_repo" ->
      handle_choose_repo ctx fields `Here
  | "cancel_migration" ->
      handle_cancel ctx fields
  | "submit_plc_token" ->
      handle_submit_plc_token ctx fields
  | "resend_plc_token" ->
      handle_resend_plc_token ctx fields
  | "submit_2fa" ->
      handle_submit_2fa ctx fields
  | _ ->
      render_error ctx "Invalid action"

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
            |> Option.value ~default:"" |> String.trim
        | `Wrong_content_type ->
            ""
      in
      match count_request ~action ctx with
      | exception Rate_limiter.Rate_limit_exceeded status ->
          show_rate_limit ctx ~action status
      | () -> (
        match form with
        | `Ok fields ->
            handle_action ctx fields action
        | `Wrong_content_type ->
            render_error ctx "Invalid form submission"
        | _ ->
            (* pages can only be used for an hour, and not after the session has
               changed *)
            let identifier =
              match form with
              | `Expired (fields, _) ->
                  List.assoc_opt "identifier" fields
              | _ ->
                  None
            in
            show_current ctx ~by_itself:(is_by_itself action)
              ~status:`Bad_Request ?identifier
              (Some
                 "That page was out of date, so nothing was changed. Try again."
              ) ) )
