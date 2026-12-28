(* generated from com.atproto.space.getRecord *)

(** Get a single record from a space repo. Responses are authenticated with a MAC. Requires auth as the repo's account or with a space credential; implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.getRecord"

  type params =
  {
    space: string;
    repo: string;
    collection: string;
    rkey: string;
  }
[@@xrpc_query]

  type output =
  {
    uri: string;
    cid: string;
    value: Yojson.Safe.t;
  }
[@@deriving yojson {strict= false}]

  let call
      ~space
      ~repo
      ~collection
      ~rkey
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space; repo; collection; rkey} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

