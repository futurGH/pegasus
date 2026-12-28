(* generated from app.bsky.unspecced.getAtmosphereExploreTab *)

type app_card =
  {
    id: string option [@default None];
    title: string option [@default None];
    description: string option [@default None];
    logo: string option [@default None];
    background_image: string option [@key "backgroundImage"] [@default None];
    overlay_color: string option [@key "overlayColor"] [@default None];
    text_color: string option [@key "textColor"] [@default None];
    url: string option [@default None];
    category: string option [@default None];
    profile: App_bsky_actor_defs.profile_view_detailed option [@default None];
  }
[@@deriving yojson {strict= false}]

type livestream_item =
  {
    featured: bool;
    bsky_post_ref: Com_atproto_repo_strongRef.main option [@key "bskyPostRef"] [@default None];
    view_bsky_post: App_bsky_feed_defs.post_view option [@key "viewBskyPost"] [@default None];
    view: App_bsky_embed_external.view_livestream;
  }
[@@deriving yojson {strict= false}]

type livestream_list =
  {
    items: livestream_item list;
    rec_id_str: string option [@key "recIdStr"] [@default None];
  }
[@@deriving yojson {strict= false}]

type gallery_item =
  {
    featured: bool;
    view: App_bsky_embed_external.view_gallery;
  }
[@@deriving yojson {strict= false}]

type gallery_list =
  {
    items: gallery_item list;
    rec_id_str: string option [@key "recIdStr"] [@default None];
  }
[@@deriving yojson {strict= false}]

type publication_item =
  {
    featured: bool;
    view: App_bsky_embed_external.view_article_publication;
  }
[@@deriving yojson {strict= false}]

type publication_list =
  {
    items: publication_item list;
    rec_id_str: string option [@key "recIdStr"] [@default None];
  }
[@@deriving yojson {strict= false}]

type article_item =
  {
    featured: bool;
    bsky_post_ref: Com_atproto_repo_strongRef.main option [@key "bskyPostRef"] [@default None];
    view_bsky_post: App_bsky_feed_defs.post_view option [@key "viewBskyPost"] [@default None];
    view: App_bsky_embed_external.view_article;
  }
[@@deriving yojson {strict= false}]

type article_list =
  {
    items: article_item list;
    rec_id_str: string option [@key "recIdStr"] [@default None];
  }
[@@deriving yojson {strict= false}]

type announcement_banner =
  {
    id: string option [@default None];
    title: string option [@default None];
    description: string option [@default None];
    url: string option [@default None];
    image: string option [@default None];
    overlay_color: string option [@key "overlayColor"] [@default None];
    text_color: string option [@key "textColor"] [@default None];
  }
[@@deriving yojson {strict= false}]

(** Get Atmosphere Explore content. Articles and photo galleries are recommended when their algorithmic recommendations are enabled for the request, and curated otherwise; other sections are curated. Curated content is selected using the x-atproto-bsky-geo-country, x-atproto-bsky-geo-region, and x-atproto-bsky-topics request headers. Authentication is optional; authenticated requests include viewer-specific profile state. *)
module Main = struct
  let nsid = "app.bsky.unspecced.getAtmosphereExploreTab"

  type params =
  {
    langs: string list option [@default None];
  }
[@@xrpc_query]

  type output =
  {
    announcement_banner: announcement_banner option [@key "announcementBanner"] [@default None];
    articles: article_list;
    publications: publication_list;
    photos: gallery_list;
    livestreams: livestream_list;
    apps: app_card list;
  }
[@@deriving yojson {strict= false}]

  let call
      ?langs
      (client : Hermes.client) : output Lwt.t =
    let params : params = {langs} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

