(* generated from com.atproto.space.listRepoOps *)

type op_entry =
  {
    rev: string;
    collection: string;
    rkey: string;
    cid: string option [@default None];
    prev: string option [@default None];
    value: Yojson.Safe.t option [@default None];
  }
[@@deriving yojson {strict= false}]

(** List operations on a space repo after a given revision. Used for incremental sync. Hosts may truncate the log, so use getRepo for a full sync. Responses are authenticated with a MAC. Requires auth as the repo's account or with a space credential; implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.listRepoOps"

  type params =
  {
    space: string;
    repo: string;
    since: string option [@default None];
    limit: int option [@default None];
    cursor: string option [@default None];
    exclude_values: bool option [@key "excludeValues"] [@default None];
  }
[@@xrpc_query]

  type output =
  {
    ops: op_entry list;
    commit: Com_atproto_space_defs.commit;
    cursor: string option [@default None];
  }
[@@deriving yojson {strict= false}]

  let call
      ~space
      ~repo
      ?since
      ?limit
      ?cursor
      ?exclude_values
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space; repo; since; limit; cursor; exclude_values} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

