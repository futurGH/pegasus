(* accounts created before spaces don't have a KEM key in their DID document. this
   adds it, for accounts that an admin or the first use of a space asks for.
   see docs/kem-key-backfill.md for what can go wrong *)

module Types = struct
  type state =
    | Queued
    (* an operation may have been submitted without us knowing how that went *)
    | Submitting
    | Published
    | Skipped
    | Failed

  type publication =
    { did: string
    ; state: state
    ; detail: string option (* why it was skipped, or what went wrong *)
    ; attempts: int
    ; next_attempt_at: int option
    ; updated_at: int }

  (* what may be done about a key that was removed from the document, or one that isn't
     this server's. an admin has to agree to that *)
  type permission = Only_add | Restore | Replace

  (* why a key can't be added to an account's document *)
  type obstacle =
    | Did_web
    | Deactivated
    | Changing
    | Unregistered
    | Tombstoned
    | Moved
    | No_rotation_key
    | Foreign_key
    | Unreplaceable_key  (** like [Foreign_key], and without our rotation key *)
    | Removed
end

open Types

module State : Rapper.CUSTOM with type t = state = struct
  type t = state

  let names =
    [ (Queued, "queued")
    ; (Submitting, "submitting")
    ; (Published, "published")
    ; (Skipped, "skipped")
    ; (Failed, "failed") ]

  let t =
    let encode state = Ok (List.assoc state names) in
    let decode name =
      match List.find_opt (fun (_, n) -> n = name) names with
      | Some (state, _) ->
          Ok state
      | None ->
          Error ("unknown state " ^ name)
    in
    Caqti_type.(custom ~encode ~decode string)
end

module Permission : Rapper.CUSTOM with type t = permission = struct
  type t = permission

  let numbers = [(Only_add, 0); (Restore, 1); (Replace, 2)]

  let t =
    let encode permission = Ok (List.assoc permission numbers) in
    let decode number =
      match List.find_opt (fun (_, n) -> n = number) numbers with
      | Some (permission, _) ->
          Ok permission
      | None ->
          Error (Printf.sprintf "unknown permission %d" number)
    in
    Caqti_type.(custom ~encode ~decode int)
end

module Queries = struct
  let get =
    [%rapper
      get_opt
        {sql| SELECT @string{did}, @State{state}, @string?{detail}, @int{attempts}, @int?{next_attempt_at}, @int{updated_at}
              FROM kem_publication WHERE did = %string{did}
        |sql}
        record_out]

  (* one that may have been submitted has to be resolved before a new one *)
  let request =
    [%rapper
      execute
        {sql| INSERT INTO kem_publication (did, state, next_attempt_at, restore, updated_at)
              VALUES (%string{did}, 'queued', %int{now}, %Permission{permission}, %int{now})
              ON CONFLICT (did) DO UPDATE SET
                state = CASE state WHEN 'submitting' THEN state ELSE 'queued' END,
                detail = NULL,
                attempts = 0,
                next_attempt_at = excluded.next_attempt_at,
                restore = excluded.restore,
                updated_at = excluded.updated_at
        |sql}]

  let put_back =
    [%rapper
      get_opt
        {sql| UPDATE kem_publication
              SET state = %State{state}, detail = %string?{detail}, attempts = %int{attempts}, next_attempt_at = NULL, restore = 0, updated_at = %int{updated_at}
              WHERE did = %string{did} AND state = 'queued'
              RETURNING @string{did}
        |sql}]

  let withdraw =
    [%rapper
      get_opt
        {sql| DELETE FROM kem_publication
              WHERE did = %string{did} AND state = 'queued'
              RETURNING @string{did}
        |sql}]

  (* one that keeps failing doesn't hold up the others. nothing is ever put off until
     after [latest], so if it is, the clock was set back *)
  let next_due =
    [%rapper
      get_opt
        {sql| SELECT @string{did} FROM kem_publication
              WHERE (next_attempt_at <= %int{now} OR next_attempt_at > %int{latest})
              AND did IN (SELECT did FROM actors)
              ORDER BY attempts, next_attempt_at, updated_at LIMIT 1
        |sql}]

  let postpone_due =
    [%rapper
      execute
        {sql| UPDATE kem_publication
              SET next_attempt_at = %int{until}, detail = %string{detail}, updated_at = %int{now}
              WHERE (next_attempt_at <= %int{now} OR next_attempt_at > %int{latest})
        |sql}]

  let start_attempt =
    [%rapper
      get_opt
        {sql| UPDATE kem_publication
              SET attempts = attempts + 1, updated_at = %int{now}
              WHERE did = %string{did} AND next_attempt_at IS NOT NULL
              RETURNING @State{state}, @int{attempts}, @Permission{restore}
        |sql}]

  (* a key is only put back or replaced once. if that's undone when we look again, it may
     have been on purpose *)
  let start_submitting =
    [%rapper
      get_opt
        {sql| UPDATE kem_publication SET state = 'submitting', restore = 0, updated_at = %int{now}
              WHERE did = %string{did} AND next_attempt_at IS NOT NULL
              RETURNING @string{did}
        |sql}]

  (* neither does anything if the request was withdrawn during the attempt *)
  let retry_later =
    [%rapper
      execute
        {sql| UPDATE kem_publication
              SET next_attempt_at = %int{next_attempt_at}, detail = %string{detail}, updated_at = %int{now}
              WHERE did = %string{did} AND next_attempt_at IS NOT NULL
        |sql}]

  let finish =
    [%rapper
      execute
        {sql| UPDATE kem_publication
              SET state = %State{state}, detail = %string?{detail}, next_attempt_at = NULL, updated_at = %int{now}
              WHERE did = %string{did} AND next_attempt_at IS NOT NULL
        |sql}]

  let hold =
    [%rapper
      execute
        {sql| INSERT INTO plc_operation_holds (did, held_until)
              VALUES (%string{did}, %int{held_until})
              ON CONFLICT (did) DO UPDATE SET held_until = excluded.held_until
        |sql}]

  let held_until =
    [%rapper
      get_opt
        {sql| SELECT @int{held_until} FROM plc_operation_holds
              WHERE did = %string{did}
        |sql}]
end

(* the account's owner was given a signed operation, which doesn't work anymore
   once we've submitted one *)
let hold_off ~did db =
  Util.Sqlite.use_pool db
  @@ Queries.hold ~did ~held_until:(Util.Time.now_ms () + Util.Time.hour)

let is_changing ~did db =
  match%lwt Util.Sqlite.use_pool db @@ Queries.held_until ~did with
  | Some held_until when Util.Time.now_ms () < held_until ->
      Lwt.return_true
  | _ ->
      Auth_code.is_pending ~purpose:Sign_plc_operation ~did db

type finding =
  | Listed  (** the document has the account's key already *)
  | Addable of
      { latest: Plc.latest_operation
      ; operation: Plc.signed_operation option
            (** adds the key; none if the account doesn't have one yet *) }
  | Blocked of obstacle

let is_this_server endpoint =
  let normalize endpoint =
    match String.lowercase_ascii endpoint with
    | "" ->
        ""
    | e when String.ends_with ~suffix:"/" e ->
        String.sub e 0 (String.length e - 1)
    | e ->
        e
  in
  normalize endpoint = normalize Env.host_endpoint

let is_served_here (services : Plc.service_map) =
  match List.assoc_opt "atproto_pds" services with
  | Some {endpoint; _} ->
      is_this_server endpoint
  | None ->
      false

(* whether the document had a key before, apart from other servers' keys. it isn't
   always the one we have, since that can be a new one after a backup was restored *)
let had_key ~held (past : Plc.past_operation list) =
  let is_here (op : Plc.past_operation) =
    Option.fold op.pds ~none:false ~some:is_this_server
  in
  let rec had_one_here = function
    | [] ->
        false
    | (op : Plc.past_operation) :: earlier ->
        if is_here op then op.kem_key <> None || had_one_here earlier
        else (* it moved here after that *) op.nullified && had_one_here earlier
  in
  List.exists
    (fun (op : Plc.past_operation) -> op.kem_key <> None && op.kem_key = held)
    past
  || had_one_here past

let set_key ~kem_did_key ~cid (op : Plc.signed_operation_op) =
  Plc.sign_operation Env.rotation_key
    (Operation
       { type'= op.type'
       ; rotation_keys= op.rotation_keys
       ; verification_methods=
           List.remove_assoc Plc.kem_method op.verification_methods
           @ [(Plc.kem_method, kem_did_key)]
       ; also_known_as= op.also_known_as
       ; services= op.services
       ; prev= Some cid } )

(* a last look at exactly what's going to be sent: apart from the new key, it has
   to say the same as the operation it follows *)
let only_sets_key ~kem_did_key ~(latest : Plc.latest_operation) operation =
  match
    ( latest.operation
    , Plc.signed_operation_to_yojson operation
      |> Yojson.Safe.to_string |> Yojson.Safe.from_string
      |> Plc.signed_operation_of_yojson )
  with
  | Operation before, Ok (Operation after) ->
      let sort map = List.sort compare map in
      after.prev = Some latest.cid
      && after.rotation_keys = before.rotation_keys
      && after.also_known_as = before.also_known_as
      && sort after.services = sort before.services
      && sort after.verification_methods
         = sort
             ( (Plc.kem_method, kem_did_key)
             :: List.remove_assoc Plc.kem_method before.verification_methods )
  | _ ->
      false

let find_in_plc ?endpoint ~permission (actor : Data_store.Types.actor) =
  let held = Option.map Plc.did_key_of_multikey actor.kem_key in
  let signing_key = Plc.did_key_of_multikey actor.signing_key in
  let rotation_key =
    Env.rotation_key |> Kleidos.derive_pubkey |> Kleidos.pubkey_to_did_key
  in
  Lwt_result.bind_result (Plc.fetch_latest_operation ?endpoint actor.did)
  @@ function
  | None ->
      Ok (Blocked Unregistered)
  | Some {operation= Tombstone _; _} ->
      Ok (Blocked Tombstoned)
  | Some ({operation= Operation op; cid; past} as latest) -> (
      if
        List.assoc_opt "atproto" op.verification_methods <> Some signing_key
        || not (is_served_here op.services)
      then Ok (Blocked Moved)
      else
        match List.assoc_opt Plc.kem_method op.verification_methods with
        | Some _ as listed when listed = held ->
            Ok Listed
        | listed when not (List.mem rotation_key op.rotation_keys) ->
            Ok
              (Blocked
                 (if listed = None then No_rotation_key else Unreplaceable_key)
              )
        | Some _ when permission <> Replace ->
            Ok (Blocked Foreign_key)
        | None when permission <> Restore && had_key ~held past ->
            Ok (Blocked Removed)
        | _ -> (
          match held with
          | None ->
              Ok (Addable {latest; operation= None})
          | Some kem_did_key ->
              let operation = set_key ~kem_did_key ~cid op in
              if only_sets_key ~kem_did_key ~latest operation then
                Ok (Addable {latest; operation= Some operation})
              else
                Error
                  (Plc.Refused
                     "the operation that adds the KEM key would also change \
                      other fields" ) ) )

let find_in_document (actor : Data_store.Types.actor) =
  let held = Option.map Plc.did_key_of_multikey actor.kem_key in
  let%lwt document = Id_resolver.Did.resolve ~skip_cache:true actor.did in
  match document with
  | Ok document
    when held <> None
         && Id_resolver.Did.Document.get_verification_key document
              ("#" ^ Plc.kem_method)
            |> Option.map (( ^ ) "did:key:")
            = held ->
      Lwt.return Listed
  | _ ->
      Lwt.return (Blocked Did_web)

(* only reads *)
let inspect ?endpoint ?(permission = Only_add) (actor : Data_store.Types.actor)
    db : (finding, Plc.directory_error) Lwt_result.t =
  let open Lwt_result.Syntax in
  let* () =
    match
      List.map Plc.did_key_of_multikey
        (actor.signing_key :: Option.to_list actor.kem_key)
    with
    | _ ->
        Lwt.return_ok ()
    | exception _ ->
        Lwt.return_error
          (Plc.Refused "its keys in this server's database can't be read")
  in
  let* finding =
    if String.starts_with ~prefix:"did:plc:" actor.did then
      find_in_plc ?endpoint ~permission actor
    else Lwt_result.ok (find_in_document actor)
  in
  match finding with
  | Listed ->
      Lwt.return_ok Listed
  | _ when actor.deactivated_at <> None ->
      (* it could be in the middle of moving *)
      Lwt.return_ok (Blocked Deactivated)
  | Addable _ ->
      if%lwt is_changing ~did:actor.did db then Lwt.return_ok (Blocked Changing)
      else Lwt.return_ok finding
  | Blocked _ ->
      Lwt.return_ok finding

type outcome =
  | Done
  | Obstructed of obstacle
  | Rejected of string
  | Postponed of {reason: string; directory: bool}
      (** [directory] is whether it would be the same for other accounts *)
  | Withdrawn

let new_key () = Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)

let postponed_by_directory e =
  Postponed
    { reason=
        Plc.with_directory
          ~otherwise:"the request to the PLC directory failed: "
          (Plc.directory_error_to_string e)
    ; directory= true }

let no_if_match =
  "it doesn't support If-Match, so a change by the account's owner at the same \
   time could be undone"

(* [submitted] is whether an operation of ours could be in the directory without
   anyone having been told. every step can be done again, so whatever interrupts
   this, it can start over *)
let rec attempt ?endpoint ?(tries = 3) ~permission ~submitted ~did db :
    outcome Lwt.t =
  let find () =
    match%lwt Data_store.get_actor_by_identifier did db with
    | None ->
        Lwt.return_none
    | Some actor ->
        inspect ?endpoint ~permission actor db |> Lwt.map Option.some
  in
  let announce ~submitted =
    Id_resolver.Did.forget did ;
    let%lwt () =
      if submitted then Lwt.map ignore (Sequencer.sequence_identity db ~did ())
      else Lwt.return_unit
    in
    Lwt.return Done
  in
  match%lwt find () with
  | None ->
      Lwt.return Withdrawn
  | Some (Error (Refused e)) ->
      Lwt.return (Rejected e)
  | Some (Error e) ->
      Lwt.return (postponed_by_directory e)
  | Some (Ok Listed) ->
      announce ~submitted
  | Some (Ok (Blocked obstacle)) ->
      Lwt.return (Obstructed obstacle)
  | Some (Ok (Addable _)) when tries = 0 ->
      Lwt.return
        (Postponed
           {reason= "the account's identity keeps changing"; directory= false}
        )
  | Some (Ok (Addable {operation= None; _})) ->
      Lwt.return
        (Postponed {reason= "the account has no KEM key"; directory= false})
  | Some (Ok (Addable {latest; operation= Some operation})) -> (
      let start_over ~permission ~submitted =
        attempt ?endpoint ~tries:(tries - 1) ~permission ~submitted ~did db
      in
      (* asking the directory again is the only way to tell whether it has our
         operation, except for when it says that it does *)
      let submit () =
        match%lwt Plc.submit_after ?endpoint ~cid:latest.cid did operation with
        | Error (Unavailable _ as e) ->
            Lwt.return (postponed_by_directory e)
        | Error (Outdated _) ->
            (* what it's outdated by can be the same operation, if something on
               the way sent it twice *)
            start_over ~permission:Only_add ~submitted:true
        | Error (Refused reason) -> (
          match%lwt find () with
          | Some (Ok Listed) ->
              announce ~submitted:true
          | Some (Ok (Addable {latest= {cid; _}; _})) when cid <> latest.cid ->
              start_over ~permission:Only_add ~submitted:true
          | _ ->
              Lwt.return
                (Rejected
                   (Plc.with_directory
                      ~otherwise:"the PLC directory returned an error: " reason )
                ) )
        | Ok () -> (
          match%lwt find () with
          | Some (Ok Listed) ->
              announce ~submitted:true
          | Some (Error e) ->
              Lwt.return (postponed_by_directory e)
          | _ ->
              Lwt.return
                (Postponed
                   { reason=
                       "the operation was submitted, but the key isn't in the \
                        PLC directory yet"
                   ; directory= false } ) )
      in
      match%lwt Plc.honours_if_match ?endpoint ~latest did with
      | Error (Outdated _) ->
          start_over ~permission ~submitted
      | Error e ->
          Lwt.return (postponed_by_directory e)
      | Ok false ->
          Lwt.return
            (Postponed
               { reason= "the PLC directory can't be used safely: " ^ no_if_match
               ; directory= true } )
      | Ok true -> (
          let now = Util.Time.now_ms () in
          match%lwt
            Util.Sqlite.use_pool db (fun conn ->
                Util.Sqlite.commit_to_disk conn
                  (Queries.start_submitting ~did ~now) )
          with
          | None ->
              Lwt.return Withdrawn
          | Some _ ->
              submit () ) )

let obstacle_to_string = function
  | Did_web ->
      "its owner has to add the key to their DID document"
  | Deactivated ->
      "it's deactivated"
  | Changing ->
      "its owner is changing or moving the account's identity"
  | Unregistered ->
      "its DID isn't in the PLC directory"
  | Tombstoned ->
      "its DID was deleted"
  | Moved ->
      "its DID document lists another PDS or another signing key"
  | No_rotation_key ->
      "this server's rotation key isn't in its DID document, so only its owner \
       can add the key"
  | Foreign_key ->
      "its DID document has a KEM key that this server doesn't have, so apps \
       can't verify its space data"
  | Unreplaceable_key ->
      "its DID document has a KEM key that this server doesn't have, so apps \
       can't verify its space data, and only its owner can replace the key, \
       because this server's rotation key isn't in the document"
  | Removed ->
      "its DID document had a KEM key before, which has been removed"

let max_retry_delay = Util.Time.hour

(* a minute, doubling *)
let retry_delay ~attempts =
  min max_retry_delay (Util.Time.minute * (1 lsl min 10 (max 0 (attempts - 1))))

let get ~did db = Util.Sqlite.use_pool db @@ Queries.get ~did

(* tries one account that's due, and records how that went *)
let process ?endpoint ~did db : outcome Lwt.t =
  let query q = Util.Sqlite.use_pool db q in
  match%lwt query (Queries.start_attempt ~did ~now:(Util.Time.now_ms ())) with
  | None ->
      Lwt.return Withdrawn
  | Some (state, attempts, permission) ->
      let%lwt outcome =
        try%lwt
          let%lwt () =
            match%lwt Data_store.get_actor_by_identifier did db with
            | Some {kem_key= None; _} ->
                Data_store.add_kem_key ~did ~kem_key:(new_key ()) db
            | _ ->
                Lwt.return_unit
          in
          Plc.with_update_lock did (fun () ->
              attempt ?endpoint ~permission ~submitted:(state = Submitting) ~did
                db )
        with exn ->
          Lwt.return
            (Postponed
               { reason=
                   Option.value
                     (Util.Sqlite.explain_error exn)
                     ~default:(Printexc.to_string exn)
               ; directory= false } )
      in
      let now = Util.Time.now_ms () in
      let finish state detail =
        query (Queries.finish ~did ~state ~detail ~now)
      in
      let%lwt () =
        match outcome with
        | Done ->
            Log.info (fun log -> log "%s has its KEM key in its document" did) ;
            finish Published None
        | Obstructed obstacle ->
            let reason = obstacle_to_string obstacle in
            ( match obstacle with
            (* these happen after an older main database was restored *)
            | Foreign_key ->
                Log.warn (fun log ->
                    log
                      "no KEM key added for %s: %s. run kem-keys publish %s to \
                       replace it"
                      did reason did )
            | Unreplaceable_key ->
                Log.warn (fun log ->
                    log "no KEM key added for %s: %s" did reason )
            | _ ->
                Log.info (fun log ->
                    log "no KEM key added for %s: %s" did reason ) ) ;
            finish Skipped (Some reason)
        | Rejected reason ->
            Log.err (fun log ->
                log "failed to add a KEM key for %s: %s" did reason ) ;
            finish Failed (Some reason)
        | Postponed {reason; _} ->
            Log.warn (fun log ->
                log "couldn't add a KEM key for %s yet: %s" did reason ) ;
            query
              (Queries.retry_later ~did ~detail:reason ~now
                 ~next_attempt_at:(now + retry_delay ~attempts) )
        | Withdrawn ->
            Lwt.return_unit
      in
      Lwt.return outcome

let requested : unit Lwt_condition.t = Lwt_condition.create ()

(* [did]'s key will be published in the background, even if that was tried before.
   if there's another one in the document, or it was removed from there, that takes an
   admin's [permission] *)
let request_now ?(permission = Only_add) ~did db =
  let%lwt () =
    Util.Sqlite.use_pool db
    @@ Queries.request ~did ~permission ~now:(Util.Time.now_ms ())
  in
  Lwt.return (Lwt_condition.broadcast requested ())

(* for when an account uses a space. returns without waiting for the directory, and
   can be called every time: an account that couldn't get its key may be able to
   by now, but that isn't checked more than once an hour *)
let request ~did db =
  match%lwt get ~did db with
  | Some {state= Queued | Submitting | Published; _} ->
      Lwt.return_unit
  | Some {updated_at; _}
  (* not if the clock was set back *)
    when abs (Util.Time.now_ms () - updated_at) < Util.Time.hour ->
      Lwt.return_unit
  | _ ->
      request_now ~did db

(* others need an account's kem key to trust what it has in spaces. nothing that uses
   those has to fail or wait because of this *)
let request_soon ~did db =
  Lwt.async (fun () ->
      try%lwt request ~did db
      with exn ->
        Log.err (fun log ->
            log "couldn't request a kem key for %s: %s" did
              (Printexc.to_string exn) ) ;
        Lwt.return_unit )

(* true if it wasn't too late to stop. [earlier] is what there was before the
   request, such as why the account failed *)
let withdraw ?earlier ~did db =
  Util.Sqlite.use_pool db
    ( match earlier with
    | Some
        { state= (Published | Skipped | Failed) as state
        ; detail
        ; attempts
        ; updated_at
        ; _ } ->
        Queries.put_back ~did ~state ~detail ~attempts ~updated_at
    | _ ->
        Queries.withdraw ~did )
  |> Lwt.map Option.is_some

(* how long to leave the directory alone once it had trouble with this many
   accounts in a row. one could be that account's fault, and is only tried again
   later itself. not too long, since accounts without trouble wait as well *)
let max_pause = 5 * Util.Time.minute

let pause ~accounts =
  if accounts <= 1 then 0
  else min max_pause (retry_delay ~attempts:(accounts - 1))

(* handles requests one at a time, including ones that another process puts in the
   database *)
let run ?endpoint ?(poll_interval = 5.) ?(spacing = 1.) db =
  (* [in_trouble] is the last account the directory had trouble with, unless
     another one went fine since *)
  let rec loop ~in_trouble ~failures ~paused_until ~reason =
    let now = Util.Time.now_ms () in
    let latest = now + max_retry_delay in
    match%lwt Util.Sqlite.use_pool db @@ Queries.next_due ~now ~latest with
    | None ->
        let%lwt () =
          Lwt.pick [Lwt_unix.sleep poll_interval; Lwt_condition.wait requested]
        in
        loop ~in_trouble ~failures ~paused_until ~reason
    (* it can only be longer if the clock was set back *)
    | Some _ when now < paused_until && paused_until <= now + max_pause ->
        let%lwt () =
          Util.Sqlite.use_pool db
          @@ Queries.postpone_due ~now ~latest ~until:paused_until
               ~detail:reason
        in
        loop ~in_trouble ~failures ~paused_until ~reason
    | Some did -> (
        let%lwt outcome = process ?endpoint ~did db in
        let%lwt () = Lwt_unix.sleep spacing in
        match outcome with
        | Postponed {directory= true; _} when in_trouble = Some did ->
            loop ~in_trouble ~failures ~paused_until ~reason
        | Postponed {directory= true; reason} ->
            let failures = failures + 1 in
            let paused_until = Util.Time.now_ms () + pause ~accounts:failures in
            loop ~in_trouble:(Some did) ~failures ~paused_until ~reason
        | _ ->
            loop ~in_trouble:None ~failures:0 ~paused_until:0 ~reason:"" )
  in
  let rec restart () =
    let%lwt () =
      try%lwt loop ~in_trouble:None ~failures:0 ~paused_until:0 ~reason:""
      with exn ->
        Log.err (fun log ->
            log "adding KEM keys was interrupted: %s" (Printexc.to_string exn) ) ;
        Util.Time.wait_to_start_over ()
    in
    restart ()
  in
  restart ()

let start db = Lwt.async (fun () -> run db)

(* until there are no more, or [f] says to stop *)
let fold_accounts f acc db =
  let rec go cursor acc = function
    | [] -> (
      match%lwt Data_store.list_actors_filtered ~cursor ~filter:"" db with
      | [] ->
          Lwt.return acc
      | actors ->
          go cursor acc actors )
    | (actor : Data_store.Types.actor) :: rest -> (
      match%lwt f acc actor with
      | `Continue acc ->
          go actor.did acc rest
      | `Stop acc ->
          Lwt.return acc )
  in
  go "" acc []

(* gives a key to every account that doesn't have one, without publishing any.
   returns how many there were *)
let generate_keys db =
  fold_accounts
    (fun count (actor : Data_store.Types.actor) ->
      if actor.kem_key <> None then Lwt.return (`Continue count)
      else
        let%lwt () =
          Data_store.add_kem_key ~did:actor.did ~kem_key:(new_key ()) db
        in
        Lwt.return (`Continue (count + 1)) )
    0 db

(* the accounts whose key isn't in a copy of the database *)
let missing_from_backup ~path db =
  let read database =
    let keys = Hashtbl.create 64 in
    let add row = Hashtbl.replace keys row.(0) row.(1) in
    match
      Sqlite3.exec_no_headers database
        ~cb:(fun row -> if Array.for_all Option.is_some row then add row)
        "SELECT did, kem_key FROM actors"
    with
    | OK ->
        Ok keys
    | _ ->
        Error (Sqlite3.errmsg database)
  in
  let result =
    match Util.Sqlite.with_copy path read with
    | result ->
        result
    | exception Sqlite3.Error e ->
        Error e
    | exception Unix.Unix_error (error, _, _) ->
        Error (Unix.error_message error)
  in
  (* sqlite has to put another file next to a -wal file to read it *)
  let is_read_only () =
    match
      let path = Unix.realpath path in
      ignore (Unix.stat (path ^ "-wal")) ;
      path
    with
    | exception Unix.Unix_error _ ->
        false
    | path -> (
      match Unix.access (Filename.dirname path) [W_OK] with
      | () ->
          false
      | exception Unix.Unix_error _ ->
          true )
  in
  match result with
  | Error _ when is_read_only () ->
      Lwt.return_error
        "it has a -wal file, which can't be read in a read-only folder. Copy \
         both files to another folder first."
  | Error e ->
      Lwt.return_error e
  | Ok keys ->
      fold_accounts
        (fun missing (actor : Data_store.Types.actor) ->
          Lwt.return
            (`Continue
               ( if
                   actor.kem_key = None
                   || Hashtbl.find_opt keys (Some actor.did)
                      = Some actor.kem_key
                 then missing
                 else actor :: missing ) ) )
        [] db
      |> Lwt.map (fun missing -> Ok (List.rev missing))
