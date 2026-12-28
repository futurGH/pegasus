(* generated from com.atproto.space.listWriters *)

(** List the repos in a space's writer set, with the latest known state of each: its current revision, or its removal from the writer set. Requires a space credential, implemented by the space host. *)
module Main = struct
  let nsid = "com.atproto.space.listWriters"

  type params =
  {
    space: string;
    limit: int option [@default None];
    cursor: string option [@default None];
  }
[@@xrpc_query]

  type repos_item =
  | RepoWrite of Com_atproto_space_defs.repo_write
  | RepoRemoved of Com_atproto_space_defs.repo_removed
  | Unknown of Yojson.Safe.t

let repos_item_of_yojson json =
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
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let repos_item_to_yojson = function
  | RepoWrite v ->
      (match Com_atproto_space_defs.repo_write_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "com.atproto.space.defs#repoWrite") :: fields)
       | other -> other)
  | RepoRemoved v ->
      (match Com_atproto_space_defs.repo_removed_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "com.atproto.space.defs#repoRemoved") :: fields)
       | other -> other)
  | Unknown j -> j

type output =
  {
    repos: repos_item list;
    cursor: string option [@default None];
  }
[@@deriving yojson {strict= false}]

  let call
      ~space
      ?limit
      ?cursor
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space; limit; cursor} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

