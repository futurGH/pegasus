(* generated from app.bsky.feed.getPostVersions *)

(** Get the version history of a post. Only versions the AppView accepted as valid edits are included. *)
module Main = struct
  let nsid = "app.bsky.feed.getPostVersions"

  type params =
  {
    uri: string;
  }
[@@xrpc_query]

  type output =
  {
    uri: string;
    versions: App_bsky_feed_defs.post_view list;
  }
[@@deriving yojson {strict= false}]

  let call
      ~uri
      (client : Hermes.client) : output Lwt.t =
    let params : params = {uri} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

