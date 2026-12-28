(* generated from app.bsky.unspecced.getAtmosphereTimelineV2 *)

type activity_subject_group_item =
  {
    ref_: Com_atproto_repo_strongRef.main [@key "ref"];
    indexed_at: string [@key "indexedAt"];
    actor: string;
  }
[@@deriving yojson {strict= false}]

type view =
  | ViewArticle of App_bsky_embed_external.view_article
  | ViewArticlePublication of App_bsky_embed_external.view_article_publication
  | ViewGallery of App_bsky_embed_external.view_gallery
  | ViewLivestream of App_bsky_embed_external.view_livestream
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
    | "app.bsky.embed.external#viewLivestream" ->
        (match App_bsky_embed_external.view_livestream_of_yojson json with
         | Ok v -> Ok (ViewLivestream v)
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
  | ViewLivestream v ->
      (match App_bsky_embed_external.view_livestream_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external#viewLivestream") :: fields)
       | other -> other)
  | Unknown j -> j

type activity_subject =
  {
    ref_: Com_atproto_repo_strongRef.main [@key "ref"];
    view: view;
    bsky_post_ref: Com_atproto_repo_strongRef.main option [@key "bskyPostRef"] [@default None];
    bsky_post_view: App_bsky_feed_defs.post_view option [@key "bskyPostView"] [@default None];
  }
[@@deriving yojson {strict= false}]

type activity_subject_group =
  {
    collection: string;
    indexed_at: string [@key "indexedAt"];
    subject: activity_subject;
    activities: activity_subject_group_item list;
  }
[@@deriving yojson {strict= false}]

type activity_actor_group_item =
  {
    ref_: Com_atproto_repo_strongRef.main [@key "ref"];
    indexed_at: string [@key "indexedAt"];
    subject: string;
  }
[@@deriving yojson {strict= false}]

type activity_actor_group =
  {
    collection: string;
    indexed_at: string [@key "indexedAt"];
    actor: string;
    subjects: activity_subject list;
    activities: activity_actor_group_item list;
  }
[@@deriving yojson {strict= false}]

type activity_item_related_activity =
  {
    ref_: Com_atproto_repo_strongRef.main [@key "ref"];
    collection: string;
    indexed_at: string [@key "indexedAt"];
    actor: string;
  }
[@@deriving yojson {strict= false}]

type activity_item =
  {
    ref_: Com_atproto_repo_strongRef.main [@key "ref"];
    collection: string;
    indexed_at: string [@key "indexedAt"];
    actor: string;
    subject: activity_subject;
    related_activity: activity_item_related_activity list option [@key "relatedActivity"] [@default None];
  }
[@@deriving yojson {strict= false}]

(** Get the requesting account's Atmosphere activity timeline, pre-grouped for rendering. Requires auth. *)
module Main = struct
  let nsid = "app.bsky.unspecced.getAtmosphereTimelineV2"

  type params =
  {
    cursor: string option [@default None];
  }
[@@xrpc_query]

  type related_views_item =
  | ProfileViewBasic of App_bsky_actor_defs.profile_view_basic
  | Unknown of Yojson.Safe.t

let related_views_item_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.actor.defs#profileViewBasic" ->
        (match App_bsky_actor_defs.profile_view_basic_of_yojson json with
         | Ok v -> Ok (ProfileViewBasic v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let related_views_item_to_yojson = function
  | ProfileViewBasic v ->
      (match App_bsky_actor_defs.profile_view_basic_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#profileViewBasic") :: fields)
       | other -> other)
  | Unknown j -> j

type feed_item =
  | ActivityItem of activity_item
  | ActivityActorGroup of activity_actor_group
  | ActivitySubjectGroup of activity_subject_group
  | Unknown of Yojson.Safe.t

let feed_item_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.unspecced.getAtmosphereTimelineV2#activityItem" ->
        (match activity_item_of_yojson json with
         | Ok v -> Ok (ActivityItem v)
         | Error e -> Error e)
    | "app.bsky.unspecced.getAtmosphereTimelineV2#activityActorGroup" ->
        (match activity_actor_group_of_yojson json with
         | Ok v -> Ok (ActivityActorGroup v)
         | Error e -> Error e)
    | "app.bsky.unspecced.getAtmosphereTimelineV2#activitySubjectGroup" ->
        (match activity_subject_group_of_yojson json with
         | Ok v -> Ok (ActivitySubjectGroup v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let feed_item_to_yojson = function
  | ActivityItem v ->
      (match activity_item_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.unspecced.getAtmosphereTimelineV2#activityItem") :: fields)
       | other -> other)
  | ActivityActorGroup v ->
      (match activity_actor_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.unspecced.getAtmosphereTimelineV2#activityActorGroup") :: fields)
       | other -> other)
  | ActivitySubjectGroup v ->
      (match activity_subject_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.unspecced.getAtmosphereTimelineV2#activitySubjectGroup") :: fields)
       | other -> other)
  | Unknown j -> j

type output =
  {
    cursor: string option [@default None];
    feed: feed_item list;
    related_views: related_views_item list [@key "relatedViews"];
  }
[@@deriving yojson {strict= false}]

  let call
      ?cursor
      (client : Hermes.client) : output Lwt.t =
    let params : params = {cursor} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

