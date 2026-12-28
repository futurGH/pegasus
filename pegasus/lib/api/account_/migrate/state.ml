(* migration state management *)

(* what to do with a repo that's already here from before *)
type local_repo =
  | Replace
  | Keep
  | Ask of {here: int; there: int}
      (** the one on the old PDS is so much smaller that the person should say
          which one to use; these are the numbers of records *)
[@@deriving yojson]

type t =
  { did: string
  ; handle: string
  ; old_pds: string
  ; session: Yojson.Safe.t
  ; email: string
  ; blobs_imported: int
  ; blobs_failed: int
  ; blobs_cursor: string
  ; plc_requested: bool
  ; blob_failures_blocked: bool [@default false]
  ; old_signing_key: string option [@default None]
        (** what the old PDS signs the repo with. the DID document of a did:web
            account already has the new key when the last changes are copied *)
  ; local_repo: local_repo [@default Replace]
  ; new_password_hash: string option [@default None]
        (** for an account that's already here with another password *) }
[@@deriving yojson]

let state_key = "pegasus.migration_state"

let get req =
  match Dream.session_field req state_key with
  | Some json -> (
    match of_yojson (Yojson.Safe.from_string json) with
    | Ok state ->
        Some state
    | Error _ ->
        None )
  | None ->
      None

let set req state =
  Dream.set_session_field req state_key
    (Yojson.Safe.to_string (to_yojson state))

let clear req = Dream.drop_session_field req state_key

let already_active =
  "This account is already active on this PDS. Try signing in instead."

(* for the steps that change what's here. a page that was left open in another
   browser can be from before the move was finished, and continuing from there
   would undo what the person did since *)
let get_unfinished req db =
  match get req with
  | None ->
      Lwt.return_error "Migration state not found. Please start over."
  | Some state -> (
    match%lwt Data_store.get_actor_by_identifier state.did db with
    | Some {deactivated_at= None; _} ->
        let%lwt () = clear req in
        Lwt.return_error already_active
    | _ ->
        Lwt.return_ok state )

(* possible states for resuming an existing deactivated account *)
type resume_state = NeedsImport | NeedsActivation | AlreadyActive

let normalize_endpoint s =
  let uri = Uri.of_string s in
  let scheme = Uri.scheme uri |> Option.map String.lowercase_ascii in
  let host = Uri.host uri |> Option.map String.lowercase_ascii in
  let port =
    match (scheme, Uri.port uri) with
    | Some "https", Some 443 | Some "http", Some 80 ->
        None
    | _, port ->
        port
  in
  Uri.make ?scheme ?host ?port ~path:"" () |> Uri.to_string

let check_identity_updated did =
  match%lwt Id_resolver.Did.resolve ~skip_cache:true did with
  | Error e ->
      Lwt.return_error ("Failed to resolve DID: " ^ e)
  | Ok doc -> (
    match Id_resolver.Did.Document.get_service doc "#atproto_pds" with
    | None ->
        Lwt.return_error "DID document missing PDS service"
    | Some endpoint ->
        let normalized_endpoint = normalize_endpoint endpoint in
        let normalized_host = normalize_endpoint Env.host_endpoint in
        if normalized_endpoint = normalized_host then Lwt.return_ok true
        else Lwt.return_ok false )

let check_resume_state ~did db =
  match%lwt Data_store.get_actor_by_identifier did db with
  | None ->
      Lwt.return_error "Account not found"
  | Some actor when actor.deactivated_at = None ->
      Lwt.return_ok AlreadyActive
  | Some _ -> (
      let%lwt has_repo =
        try%lwt
          let%lwt us = User_store.connect ~create:false did in
          let%lwt commit = User_store.get_commit us in
          Lwt.return (commit <> None)
        with _ -> Lwt.return_false
      in
      match%lwt check_identity_updated did with
      | Ok true when has_repo ->
          Lwt.return_ok NeedsActivation
      | _ ->
          (* a repo that's here can be from long ago, so it doesn't mean that the
             import is done *)
          Lwt.return_ok NeedsImport )
