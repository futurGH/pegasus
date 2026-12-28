(* generated from com.atproto.space.notifySpaceUpdate *)

type registration_expired =
  {
    space_rev: string [@key "spaceRev"];
  }
[@@deriving yojson {strict= false}]

type space_deleted = unit
let space_deleted_of_yojson _ = Ok ()
let space_deleted_to_yojson () = `Assoc []

(** Notify a syncing service of an update to a space. Sent by the space host to the notification endpoint registered through authorizeSpaceSync. *)
module Main = struct
  let nsid = "com.atproto.space.notifySpaceUpdate"

  type params = unit
  let params_to_yojson () = `Assoc []

  type update =
  | RepoWrite of Com_atproto_space_defs.repo_write
  | RepoRemoved of Com_atproto_space_defs.repo_removed
  | SpaceDeleted of space_deleted
  | RegistrationExpired of registration_expired
  | Unknown of Yojson.Safe.t

let update_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "com.atproto.space.defs#repoWrite" ->
        (match Com_atproto_space_defs.repo_write_of_yojson json with
         | Ok v -> Ok (RepoWrite v)
         | Error e -> Error e)
    | "com.atproto.space.defs#repoRemoved" ->
        (match Com_atproto_space_defs.repo_removed_of_yojson json with
         | Ok v -> Ok (RepoRemoved v)
         | Error e -> Error e)
    | "com.atproto.space.notifySpaceUpdate#spaceDeleted" ->
        (match space_deleted_of_yojson json with
         | Ok v -> Ok (SpaceDeleted v)
         | Error e -> Error e)
    | "com.atproto.space.notifySpaceUpdate#registrationExpired" ->
        (match registration_expired_of_yojson json with
         | Ok v -> Ok (RegistrationExpired v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let update_to_yojson = function
  | RepoWrite v ->
      (match Com_atproto_space_defs.repo_write_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "com.atproto.space.defs#repoWrite") :: fields)
       | other -> other)
  | RepoRemoved v ->
      (match Com_atproto_space_defs.repo_removed_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "com.atproto.space.defs#repoRemoved") :: fields)
       | other -> other)
  | SpaceDeleted v ->
      (match space_deleted_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "com.atproto.space.notifySpaceUpdate#spaceDeleted") :: fields)
       | other -> other)
  | RegistrationExpired v ->
      (match registration_expired_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "com.atproto.space.notifySpaceUpdate#registrationExpired") :: fields)
       | other -> other)
  | Unknown j -> j

type input =
    {
      space: string;
      token: string;
      update: update;
    }
  [@@deriving yojson {strict= false}]

  type output = unit
  let output_of_yojson _ = Ok ()

  let call
      ~space
      ~token
      ~update
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space; token; update} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

