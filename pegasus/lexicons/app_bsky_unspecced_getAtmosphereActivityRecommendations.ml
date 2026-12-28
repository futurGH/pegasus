(* generated from app.bsky.unspecced.getAtmosphereActivityRecommendations *)

type item =
  {
    uri: string;
    feed_context: string option [@key "feedContext"] [@default None];
  }
[@@deriving yojson {strict= false}]

(** Get an ordered skeleton of recommended Standard.site articles and Grain galleries. Intended to be called and hydrated by app.bsky.unspecced.getAtmosphereRecommendedActivity. *)
module Main = struct
  let nsid = "app.bsky.unspecced.getAtmosphereActivityRecommendations"

  type params =
  {
    viewer: string option [@default None];
    limit: int option [@default None];
  }
[@@xrpc_query]

  type output =
  {
    items: item list;
    rec_id_str: string [@key "recIdStr"];
  }
[@@deriving yojson {strict= false}]

  let call
      ?viewer
      ?limit
      (client : Hermes.client) : output Lwt.t =
    let params : params = {viewer; limit} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

