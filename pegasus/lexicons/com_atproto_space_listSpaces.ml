(* generated from com.atproto.space.listSpaces *)

type space_view =
  {
    space: string;
    repo_rev: string option [@key "repoRev"] [@default None];
    data: Hermes.lex_bytes option [@default None];
    space_rev: string option [@key "spaceRev"] [@default None];
  }
[@@deriving yojson {strict= false}]

(** List spaces that the authenticated account has written to or is the authority for. Requires auth, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.listSpaces"

  type params =
  {
    space_did: string option [@key "spaceDid"] [@default None];
    space_type: string option [@key "spaceType"] [@default None];
    limit: int option [@default None];
    cursor: string option [@default None];
  }
[@@xrpc_query]

  type output =
  {
    cursor: string option [@default None];
    spaces: space_view list;
  }
[@@deriving yojson {strict= false}]

  let call
      ?space_did
      ?space_type
      ?limit
      ?cursor
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space_did; space_type; limit; cursor} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

