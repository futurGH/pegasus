(* generated from app.bsky.unspecced.getAtmosphereExploreArticleRecommendations *)

type article =
  {
    uri: string;
  }
[@@deriving yojson {strict= false}]

(** Get a skeleton of recommended Atmosphere Explore articles. Intended to be called and hydrated by app.bsky.unspecced.getAtmosphereExploreTab *)
module Main = struct
  let nsid = "app.bsky.unspecced.getAtmosphereExploreArticleRecommendations"

  type params =
  {
    viewer: string option [@default None];
    limit: int option [@default None];
  }
[@@xrpc_query]

  type output =
  {
    articles: article list;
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

