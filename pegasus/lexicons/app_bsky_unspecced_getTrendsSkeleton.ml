(* generated from app.bsky.unspecced.getTrendsSkeleton *)

(** Get the skeleton of trends on the network. Intended to be called and then hydrated through app.bsky.unspecced.getTrends *)
module Main = struct
  let nsid = "app.bsky.unspecced.getTrendsSkeleton"

  type params =
  {
    viewer: string option [@default None];
    limit: int option [@default None];
  }
[@@xrpc_query]

  type output =
  {
    trends: App_bsky_unspecced_defs.skeleton_trend list;
    rec_id_str: string option [@key "recIdStr"] [@default None];
  }
[@@deriving yojson {strict= false}]

  let call
      ?viewer
      ?limit
      (client : Hermes.client) : output Lwt.t =
    let params : params = {viewer; limit} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

