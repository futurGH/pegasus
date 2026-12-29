(* who may use a space. its authority always can, or it could lock itself out *)

(* what an account can do in a space *)
type access = {read: bool; write: bool}

type t =
  | Personal  (** nobody else *)
  | Members of
      { public_read: bool
      ; public_write: bool
      ; allowed_apps: string list option
            (** the client ids of the only apps that can read it. none is all of
                them *)
      ; publish_policy: bool
      ; publish_members: bool }
  | Managed of
      { managing_app: string  (** the reference of a service that decides *)
      ; publish_policy: bool }

type error = Unsupported of string | Invalid of string

let personalspace = "com.atproto.personalspace.policy"

let memberspace = "com.atproto.memberspace.policy"

let managedspace = "com.atproto.managedspace.policy"

open struct
  module Lexicon = Lexicons.Com.Atproto

  let ( let* ) = Result.bind

  let is_true = Option.value ~default:false

  let parse main_of_yojson json =
    main_of_yojson json |> Result.map_error (fun _ -> Invalid "invalid policy")

  let parse_members json =
    let* ({ public_read
          ; public_write
          ; allowed_apps
          ; publish_policy
          ; publish_members } :
           Lexicon.Memberspace.Policy.main ) =
      parse Lexicon.Memberspace.Policy.main_of_yojson json
    in
    match
      List.find_opt
        (fun app -> not (Util.Syntax.is_uri app))
        (Option.value allowed_apps ~default:[])
    with
    | Some app ->
        Error (Invalid ("allowedApps must be client ids, got: " ^ app))
    | None ->
        Ok
          (Members
             { public_read= is_true public_read
             ; public_write= is_true public_write
             ; allowed_apps
             ; publish_policy= is_true publish_policy
             ; publish_members= is_true publish_members } )

  let parse_managed json =
    let* ({managing_app; publish_policy} : Lexicon.Managedspace.Policy.main) =
      parse Lexicon.Managedspace.Policy.main_of_yojson json
    in
    if Option.is_none (Util.Syntax.parse_service_ref managing_app) then
      Error
        (Invalid
           ( "managingApp must be a did#serviceId reference, got: "
           ^ managing_app ) )
    else Ok (Managed {managing_app; publish_policy= is_true publish_policy})
end

let of_yojson (json : Yojson.Safe.t) : (t, error) result =
  match json with
  | `Assoc fields -> (
    match List.assoc_opt "$type" fields with
    | Some (`String name) when name = personalspace ->
        Ok Personal
    | Some (`String name) when name = memberspace ->
        parse_members json
    | Some (`String name) when name = managedspace ->
        parse_managed json
    | Some (`String name) ->
        Error (Unsupported name)
    | _ ->
        Error (Invalid "policy has no $type") )
  | _ ->
      Error (Invalid "invalid policy")

(* also what's stored, so everything that can be left out is there *)
let to_yojson : t -> Yojson.Safe.t = function
  | Personal ->
      `Assoc [("$type", `String personalspace)]
  | Members
      {public_read; public_write; allowed_apps; publish_policy; publish_members}
    ->
      let allowed_apps =
        match allowed_apps with
        | None ->
            []
        | Some apps ->
            [("allowedApps", `List (List.map (fun app -> `String app) apps))]
      in
      `Assoc
        ( [ ("$type", `String memberspace)
          ; ("publicRead", `Bool public_read)
          ; ("publicWrite", `Bool public_write) ]
        @ allowed_apps
        @ [ ("publishPolicy", `Bool publish_policy)
          ; ("publishMembers", `Bool publish_members) ] )
  | Managed {managing_app; publish_policy} ->
      `Assoc
        [ ("$type", `String managedspace)
        ; ("managingApp", `String managing_app)
        ; ("publishPolicy", `Bool publish_policy) ]

(* the policy that a client asks for. raises if that's not one that this server
   enforces. what it doesn't know about a policy is left out, since anything that
   can't be ignored would be a new kind of policy *)
let of_input (json : Yojson.Safe.t) : t =
  match of_yojson json with
  | Ok policy ->
      policy
  | Error (Unsupported name) ->
      Errors.invalid_request ~name:"UnsupportedPolicy"
        ("this server doesn't support the policy " ^ name)
  | Error (Invalid reason) ->
      Errors.invalid_request reason

type decision =
  | Allowed
  | Refused
  | Ask of string  (** the managing app decides *)

let allow_if condition = if condition then Allowed else Refused

(* [did] is none for someone who hasn't said who they are. [member] is what the list
   of members says about them *)
let may_read policy (space : Util.Space_uri.space) ~did ~member : decision =
  if did = Some space.authority then Allowed
  else
    match policy with
    | Personal ->
        Refused
    | Members {public_read; _} ->
        allow_if
          (public_read || Option.fold member ~none:false ~some:(fun m -> m.read))
    | Managed {managing_app; _} ->
        Ask managing_app

(* whether what [did] writes becomes part of the space. everyone can write to their own
   repo, but others only get to hear of it if this allows it *)
let may_write policy (space : Util.Space_uri.space) ~did ~member : decision =
  if did = space.authority then Allowed
  else
    match policy with
    | Personal ->
        Refused
    | Members {public_write; _} ->
        (* members can be excluded even if everyone else can write *)
        allow_if (Option.fold member ~none:public_write ~some:(fun m -> m.write))
    | Managed {managing_app; _} ->
        Ask managing_app

(* whether the app [client_id] may read what its user can. none is one that hasn't
   proven which app it is *)
let allows_app policy ~client_id =
  match policy with
  | Members {allowed_apps= Some apps; _} ->
      Option.fold client_id ~none:false ~some:(fun id -> List.mem id apps)
  | Members {allowed_apps= None; _} | Personal | Managed _ ->
      true

(* a policy can ask for itself and the list of members to be shown to readers, as
   records in the authority's repo. only the server writes these *)

let publishes_policy = function
  | Members {publish_policy; _} | Managed {publish_policy; _} ->
      publish_policy
  | Personal ->
      false

let publishes_members = function
  | Members {publish_members; _} ->
      publish_members
  | Personal | Managed _ ->
      false

(* what someone who isn't on the list of members can do *)
let default_access = function
  | Members {public_read; public_write; _} ->
      {read= public_read; write= public_write}
  | Personal | Managed _ ->
      {read= false; write= false}

let gives_more ~before {read; write} =
  (read && not before.read) || (write && not before.write)

module String_set = Set.Make (String)

(* whether this can't give anyone something that they didn't have with [before]. an owner
   can always do that, so it must not be possible to do it over and over again: any two
   policies that differ only do in one direction *)
let only_takes_away ~before policy =
  let is_narrower before after = before || not after in
  match (before, policy) with
  | _, Personal ->
      true
  | Members before, Members after -> (
      is_narrower before.public_read after.public_read
      && is_narrower before.public_write after.public_write
      && is_narrower before.publish_policy after.publish_policy
      && is_narrower before.publish_members after.publish_members
      &&
      match (before.allowed_apps, after.allowed_apps) with
      | None, _ ->
          true
      | Some _, None ->
          false
      | Some before, Some after ->
          before = after
          || List.compare_lengths after before < 0
             &&
             let before = String_set.of_list before in
             List.for_all (fun app -> String_set.mem app before) after )
  | Managed before, Managed after ->
      before.managing_app = after.managing_app
      && is_narrower before.publish_policy after.publish_policy
  | (Personal | Managed _), Members _ | (Personal | Members _), Managed _ ->
      false

let policy_collection = "com.atproto.space.policy"

let member_collection = "com.atproto.memberspace.member"

let published_collections = [policy_collection; member_collection]
