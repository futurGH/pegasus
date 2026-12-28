(* generated from com.atproto.space.getLatestCommit *)

(** Get the current commit of a space repo. Responses are authenticated with a MAC. Requires auth as the repo's account or with a space credential; implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.getLatestCommit"

  type params =
  {
    space: string;
    repo: string;
  }
[@@xrpc_query]

  type output =
  {
    commit: Com_atproto_space_defs.commit;
  }
[@@deriving yojson {strict= false}]

  let call
      ~space
      ~repo
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space; repo} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

