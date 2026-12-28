(* generated from com.atproto.space.createSpace *)

(** Create a new space, with the authenticated account as its authority. Requires auth, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.createSpace"

  type params = unit
  let params_to_yojson () = `Assoc []

  type policy =
  | PersonalspacePolicy of Com_atproto_personalspace_policy.main
  | MemberspacePolicy of Com_atproto_memberspace_policy.main
  | ManagedspacePolicy of Com_atproto_managedspace_policy.main
  | Unknown of Yojson.Safe.t

let policy_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "com.atproto.personalspace.policy" ->
        (match Com_atproto_personalspace_policy.main_of_yojson json with
         | Ok v -> Ok (PersonalspacePolicy v)
         | Error e -> Error e)
    | "com.atproto.memberspace.policy" ->
        (match Com_atproto_memberspace_policy.main_of_yojson json with
         | Ok v -> Ok (MemberspacePolicy v)
         | Error e -> Error e)
    | "com.atproto.managedspace.policy" ->
        (match Com_atproto_managedspace_policy.main_of_yojson json with
         | Ok v -> Ok (ManagedspacePolicy v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let policy_to_yojson = function
  | PersonalspacePolicy v ->
      (match Com_atproto_personalspace_policy.main_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "com.atproto.personalspace.policy") :: fields)
       | other -> other)
  | MemberspacePolicy v ->
      (match Com_atproto_memberspace_policy.main_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "com.atproto.memberspace.policy") :: fields)
       | other -> other)
  | ManagedspacePolicy v ->
      (match Com_atproto_managedspace_policy.main_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "com.atproto.managedspace.policy") :: fields)
       | other -> other)
  | Unknown j -> j

type input =
    {
      space_type: string [@key "spaceType"];
      skey: string option [@default None];
      policy: policy;
    }
  [@@deriving yojson {strict= false}]

  type output =
  {
    space: string;
  }
[@@deriving yojson {strict= false}]

  let call
      ~space_type
      ?skey
      ~policy
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space_type; skey; policy} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

