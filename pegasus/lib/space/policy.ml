(* who may use a space. its authority always can *)

let personalspace = "com.atproto.personalspace.policy"

(* what to store for a policy that a client sends, which is only what this server
   enforces. raises if that wouldn't be what the client asked for *)
let normalize (policy : Yojson.Safe.t) : Yojson.Safe.t =
  match policy with
  | `Assoc fields -> (
    match List.assoc_opt "$type" fields with
    | Some (`String name) when name = personalspace ->
        `Assoc [("$type", `String personalspace)]
    | Some (`String name) ->
        Errors.invalid_request ~name:"UnsupportedPolicy"
          ("this server doesn't support the policy " ^ name)
    | _ ->
        Errors.invalid_request "policy has no $type" )
  | _ ->
      Errors.invalid_request "invalid policy"

(* a policy can ask for itself and the list of members to be shown to readers, as
   records in the authority's repo. only the server writes these *)
let published_collections =
  ["com.atproto.space.policy"; "com.atproto.memberspace.member"]
