(* generated from com.atproto.space.listBlobs *)

(** List blob CIDs referenced by records in a space repo. Requires auth as the repo's account or with a space credential; implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.listBlobs"

  type params =
  {
    space: string;
    repo: string;
    limit: int option [@default None];
    cursor: string option [@default None];
  }
[@@xrpc_query]

  type output =
  {
    cursor: string option [@default None];
    cids: string list;
  }
[@@deriving yojson {strict= false}]

  let call
      ~space
      ~repo
      ?limit
      ?cursor
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space; repo; limit; cursor} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

