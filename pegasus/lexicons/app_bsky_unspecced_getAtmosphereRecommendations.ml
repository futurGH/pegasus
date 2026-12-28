(* generated from app.bsky.unspecced.getAtmosphereRecommendations *)

type view =
  | ViewArticle of App_bsky_embed_external.view_article
  | ViewArticlePublication of App_bsky_embed_external.view_article_publication
  | ViewGallery of App_bsky_embed_external.view_gallery
  | Unknown of Yojson.Safe.t

let view_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.embed.external#viewArticle" ->
        (match App_bsky_embed_external.view_article_of_yojson json with
         | Ok v -> Ok (ViewArticle v)
         | Error e -> Error e)
    | "app.bsky.embed.external#viewArticlePublication" ->
        (match App_bsky_embed_external.view_article_publication_of_yojson json with
         | Ok v -> Ok (ViewArticlePublication v)
         | Error e -> Error e)
    | "app.bsky.embed.external#viewGallery" ->
        (match App_bsky_embed_external.view_gallery_of_yojson json with
         | Ok v -> Ok (ViewGallery v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let view_to_yojson = function
  | ViewArticle v ->
      (match App_bsky_embed_external.view_article_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external#viewArticle") :: fields)
       | other -> other)
  | ViewArticlePublication v ->
      (match App_bsky_embed_external.view_article_publication_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external#viewArticlePublication") :: fields)
       | other -> other)
  | ViewGallery v ->
      (match App_bsky_embed_external.view_gallery_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external#viewGallery") :: fields)
       | other -> other)
  | Unknown j -> j

type item =
  {
    view: view;
    feed_context: string option [@key "feedContext"] [@default None];
  }
[@@deriving yojson {strict= false}]

(** Get dedicated Atmosphere recommendations of a single kind in recommendation order. Authentication is optional. Unavailable items are omitted, so the response may contain fewer than the requested limit. Send feedback for the returned items to feedUri via feedDid. *)
module Main = struct
  let nsid = "app.bsky.unspecced.getAtmosphereRecommendations"

  type params =
  {
    kind: string;
    limit: int option [@default None];
    langs: string list option [@default None];
  }
[@@xrpc_query]

  type output =
  {
    items: item list;
    rec_id_str: string [@key "recIdStr"];
    feed_uri: string [@key "feedUri"];
    feed_did: string [@key "feedDid"];
  }
[@@deriving yojson {strict= false}]

  let call
      ~kind
      ?limit
      ?langs
      (client : Hermes.client) : output Lwt.t =
    let params : params = {kind; limit; langs} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

