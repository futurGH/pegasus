(* migration state management *)

(* what to do with a repo that's already here from before. [head] is the cid of its
   commit, because it can be replaced from another browser in the meantime *)
type local_repo =
  | Undecided
      (** the one on the old PDS replaces it, unless that's so much smaller that
          the person should say which one to use *)
  | Replace
      (** that's what the person chose, or it has been replaced already *)
  | Keep of {head: string}
  | Ask of {here: int; there: int; head: string}
      (** [here] and [there] are the numbers of records *)
[@@deriving yojson]

(* why the old PDS stopped sending blobs *)
type blob_problem = Too_many_requests | No_answer [@@deriving yojson]

type t =
  { did: string
  ; handle: string
  ; old_pds: string
  ; session: Yojson.Safe.t
  ; email: string
  ; blobs_imported: int
  ; blobs_failed: int
  ; blobs_cursor: string
        (** where to go on looking for blobs that aren't here yet *)
  ; blobs_wait_until: int [@default 0]
        (** the old PDS doesn't send more before that, as a unix time *)
  ; blob_problem: blob_problem option [@default None]
        (** if the old PDS stopped the last time without having sent any *)
  ; blobs_stalled: int [@default 0]
        (** how many times in a row that has happened *)
  ; blobs_refused: bool [@default false]
        (** the old PDS had too many requests for some that the cursor has passed *)
  ; blobs_tried: bool [@default false]  (** each of them, at least once *)
  ; blobs_untried: int [@default 0]
  ; plc_requested: bool
        (** only the identity is left to update, by the person entering their
            code or editing their did.json *)
  ; blob_failures_blocked: bool [@default false]
  ; deactivated_at: int option [@default None]
        (** changes if the account is used here after the move was started *)
  ; old_signing_key: string option [@default None]
        (** what the old PDS signs the repo with. the DID document of a did:web
            account already has the new key when the last changes are copied *)
  ; local_repo: local_repo [@default Undecided]
  ; imported_rev: string option [@default None]
        (** of the repo that was copied last *)
  ; head: string option [@default None]
        (** the cid of the commit that was copied or kept last. only this one
            becomes the account's repo *)
  ; missing_accepted: bool [@default false]
        (** the person chose to go on without the blobs that are missing *)
  ; preferences_copied: bool [@default false]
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

(* a page that was left open in another browser can be from before the move was
   finished, and continuing from there would undo what the person did since *)
let check_unfinished (state : t) db :
    (Data_store.Types.actor, string) Lwt_result.t =
  match%lwt Data_store.get_actor_by_identifier state.did db with
  | None ->
      Lwt.return_error
        "This account isn't on this PDS anymore. Please start over."
  | Some {deactivated_at= None; _} ->
      Lwt.return_error already_active
  | Some {deactivated_at; _}
    when state.deactivated_at <> None && state.deactivated_at <> deactivated_at
    ->
      Lwt.return_error
        "This account was used on this PDS after you started moving it. Please \
         start over."
  | Some actor ->
      Lwt.return_ok actor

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

let is_this_pds endpoint =
  normalize_endpoint endpoint = normalize_endpoint Env.host_endpoint

type identity =
  | Here
  | Here_with_other_key of string option
      (** the account can't be used like this. this is the published key *)
  | Elsewhere

(* where the account's DID document says it is *)
let check_identity ~(actor : Data_store.Types.actor) :
    (identity, string) Lwt_result.t =
  match%lwt Id_resolver.Did.resolve ~skip_cache:true actor.did with
  | Error e ->
      Lwt.return_error ("Failed to resolve DID: " ^ e)
  | Ok doc ->
      Lwt.return_ok
        ( match Id_resolver.Did.Document.get_service doc "#atproto_pds" with
        | Some endpoint when is_this_pds endpoint ->
            let key =
              Id_resolver.Did.Document.get_verification_key doc "#atproto"
            in
            if
              Option.map (( ^ ) "did:key:") key
              = Some (Plc.did_key_of_multikey actor.signing_key)
            then Here
            else Here_with_other_key key
        | _ ->
            Elsewhere )
