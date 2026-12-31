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

type spaces_step =
  | To_list  (** the old PDS has to say which ones there are *)
  | Copying of {since: int}
      (** all that were last checked before that are left, in milliseconds *)
  | Blocked  (** some can't be copied, so the person has to say what to do *)
  | Copied
[@@deriving yojson]

(* how far copying the account's spaces has got. what's known about each of them is in the
   account's database, see Space.Moving *)
type spaces =
  { step: spaces_step
  ; copied: int  (** out of [total] *)
  ; total: int
  ; wait_until: int [@default 0]  (** like [blobs_wait_until] *)
  ; stalled: int [@default 0]  (** like [blobs_stalled] *)
  ; unlisted: string option [@default None]
        (** why the old PDS didn't say which ones there are *)
  ; unlisted_accepted: bool [@default false]
        (** the person chose to go on without knowing that *)
  ; is_unknown_there: bool [@default false]
        (** the old PDS doesn't have spaces for anyone *) }
[@@deriving yojson]

let no_spaces =
  { step= To_list
  ; copied= 0
  ; total= 0
  ; wait_until= 0
  ; stalled= 0
  ; unlisted= None
  ; unlisted_accepted= false
  ; is_unknown_there= false }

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
  ; blobs_too_large: int [@default 0]
        (** how many of those that were tried are larger than this PDS allows *)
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
        (** for an account that's already here with another password *)
  ; spaces: spaces [@default no_spaces] }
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

let not_here =
  "Your account was deleted from this PDS during the migration. Please start \
   over."

let already_active =
  "Your account is already active on this PDS. Try signing in instead."

(* a page that was left open in another browser can be from before the move was
   finished, and continuing from there would undo what the person did since *)
let check_unfinished (state : t) db :
    (Data_store.Types.actor, string) Lwt_result.t =
  match%lwt Data_store.get_actor_by_identifier state.did db with
  | None ->
      Lwt.return_error not_here
  | Some {deactivated_at= None; _} ->
      Lwt.return_error already_active
  | Some {deactivated_at; _}
    when state.deactivated_at <> None && state.deactivated_at <> deactivated_at
    ->
      Lwt.return_error
        "Your account on this PDS has changed since you started migrating it \
         in this browser, for example because the migration was started again \
         in another browser. If it was, please continue there. Otherwise, \
         start over here."
  | Some actor ->
      Lwt.return_ok actor

let is_this_pds = Identity_util.is_this_pds

type identity = Identity_util.location =
  | Here
  | Here_with_other_key of string option
  | Elsewhere of string option

(* where the account's DID document says it is *)
let check_identity ~(actor : Data_store.Types.actor) :
    (identity, string) Lwt_result.t =
  match%lwt Id_resolver.Did.resolve ~skip_cache:true actor.did with
  | Error e ->
      Lwt.return_error ("Failed to resolve DID: " ^ e)
  | Ok doc ->
      Lwt.return_ok (Identity_util.find_location doc ~actor)
