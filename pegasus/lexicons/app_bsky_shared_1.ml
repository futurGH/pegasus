(* shared module for lexicons: app.bsky.actor.defs, app.bsky.embed.external, app.bsky.embed.record, app.bsky.embed.recordWithMedia, app.bsky.feed.defs, app.bsky.graph.defs, app.bsky.labeler.defs *)

type view_gallery_image =
  {
    thumbnail: string;
    fullsize: string;
    alt: string option [@default None];
    aspect_ratio: App_bsky_embed_defs.aspect_ratio option [@key "aspectRatio"] [@default None];
  }
[@@deriving yojson {strict= false}]

type items_item =
  | ViewGalleryImage of view_gallery_image
  | Unknown of Yojson.Safe.t

let items_item_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.embed.external#viewGalleryImage" ->
        (match view_gallery_image_of_yojson json with
         | Ok v -> Ok (ViewGalleryImage v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let items_item_to_yojson = function
  | ViewGalleryImage v ->
      (match view_gallery_image_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external#viewGalleryImage") :: fields)
       | other -> other)
  | Unknown j -> j

type view_article_publication_theme =
  {
    background: string option [@default None];
    foreground: string option [@default None];
    accent: string option [@default None];
    accent_foreground: string option [@key "accentForeground"] [@default None];
  }
[@@deriving yojson {strict= false}]

type color_r_g_b =
  {
    r: int;
    g: int;
    b: int;
  }
[@@deriving yojson {strict= false}]

type view_external_source_theme =
  {
    background_r_g_b: color_r_g_b option [@key "backgroundRGB"] [@default None];
    foreground_r_g_b: color_r_g_b option [@key "foregroundRGB"] [@default None];
    accent_r_g_b: color_r_g_b option [@key "accentRGB"] [@default None];
    accent_foreground_r_g_b: color_r_g_b option [@key "accentForegroundRGB"] [@default None];
  }
[@@deriving yojson {strict= false}]

type view_external_source =
  {
    uri: string;
    icon: string option [@default None];
    title: string;
    description: string option [@default None];
    theme: view_external_source_theme option [@default None];
  }
[@@deriving yojson {strict= false}]

type verification_view =
  {
    issuer: string;
    issuer_display_name: string option [@key "issuerDisplayName"] [@default None];
    issuer_handle: string option [@key "issuerHandle"] [@default None];
    uri: string;
    is_valid: bool [@key "isValid"];
    created_at: string [@key "createdAt"];
  }
[@@deriving yojson {strict= false}]

type verification_state =
  {
    verifications: verification_view list;
    verified_status: string [@key "verifiedStatus"];
    trusted_verifier_status: string [@key "trustedVerifierStatus"];
  }
[@@deriving yojson {strict= false}]

type list_viewer_state =
  {
    muted: bool option [@default None];
    blocked: string option [@default None];
    reference_list_opt_out: string option [@key "referenceListOptOut"] [@default None];
  }
[@@deriving yojson {strict= false}]

(** string type with known values *)
type list_purpose = string
let list_purpose_of_yojson = function
  | `String s -> Ok s
  | _ -> Error "list_purpose: expected string"
let list_purpose_to_yojson s = `String s

type list_view_basic =
  {
    uri: string;
    cid: string;
    name: string;
    purpose: list_purpose;
    avatar: string option [@default None];
    list_item_count: int option [@key "listItemCount"] [@default None];
    labels: Com_atproto_label_defs.label list option [@default None];
    viewer: list_viewer_state option [@default None];
    indexed_at: string option [@key "indexedAt"] [@default None];
  }
[@@deriving yojson {strict= false}]

type profile_associated_germ =
  {
    message_me_url: string [@key "messageMeUrl"];
    show_button_to: string [@key "showButtonTo"];
  }
[@@deriving yojson {strict= false}]

type profile_associated_activity_subscription =
  {
    allow_subscriptions: string [@key "allowSubscriptions"];
  }
[@@deriving yojson {strict= false}]

type profile_associated_chat =
  {
    allow_incoming: string [@key "allowIncoming"];
    allow_group_invites: string option [@key "allowGroupInvites"] [@default None];
  }
[@@deriving yojson {strict= false}]

type profile_associated =
  {
    lists: int option [@default None];
    feedgens: int option [@default None];
    starter_packs: int option [@key "starterPacks"] [@default None];
    labeler: bool option [@default None];
    chat: profile_associated_chat option [@default None];
    activity_subscription: profile_associated_activity_subscription option [@key "activitySubscription"] [@default None];
    germ: profile_associated_germ option [@default None];
  }
[@@deriving yojson {strict= false}]

type data =
  | ViewArticle of view_article
  | ViewArticlePublication of view_article_publication
  | ViewGallery of view_gallery
  | ViewLivestream of view_livestream
  | Unknown of Yojson.Safe.t
and actor_embed =
  | ExternalView of external_view
  | Unknown of Yojson.Safe.t
and profile_view_basic = {
  did: string;
  handle: string;
  display_name: string option [@key "displayName"] [@default None];
  pronouns: string option [@default None];
  avatar: string option [@default None];
  banner: string option [@default None];
  associated: profile_associated option [@default None];
  viewer: actor_viewer_state option [@default None];
  labels: Com_atproto_label_defs.label list option [@default None];
  created_at: string option [@key "createdAt"] [@default None];
  verification: verification_state option [@default None];
  status: status_view option [@default None];
  debug: Yojson.Safe.t option [@default None];
}
and status_view = {
  uri: string option [@default None];
  cid: string option [@default None];
  status: string;
  record: Yojson.Safe.t;
  embed: actor_embed option [@default None];
  labels: Com_atproto_label_defs.label list option [@default None];
  expires_at: string option [@key "expiresAt"] [@default None];
  is_active: bool option [@key "isActive"] [@default None];
  is_disabled: bool option [@key "isDisabled"] [@default None];
}
and external_view = {
  external_: view_external [@key "external"];
  data: data option [@default None];
}
and view_livestream = {
  provider_id: string option [@key "providerId"] [@default None];
  uri: string;
  title: string;
  description: string;
  created_at: string option [@key "createdAt"] [@default None];
  updated_at: string option [@key "updatedAt"] [@default None];
  labels: Com_atproto_label_defs.label list option [@default None];
  associated_refs: Com_atproto_repo_strongRef.main list option [@key "associatedRefs"] [@default None];
  associated_profiles: profile_view_basic list option [@key "associatedProfiles"] [@default None];
  image: string option [@default None];
  active: bool;
  started_at: string option [@key "startedAt"] [@default None];
  ended_at: string option [@key "endedAt"] [@default None];
  last_seen_at: string option [@key "lastSeenAt"] [@default None];
}
and view_gallery = {
  provider_id: string option [@key "providerId"] [@default None];
  uri: string;
  title: string;
  description: string;
  created_at: string option [@key "createdAt"] [@default None];
  updated_at: string option [@key "updatedAt"] [@default None];
  labels: Com_atproto_label_defs.label list option [@default None];
  associated_refs: Com_atproto_repo_strongRef.main list option [@key "associatedRefs"] [@default None];
  associated_profiles: profile_view_basic list option [@key "associatedProfiles"] [@default None];
  items: items_item list;
  photo_count: int option [@key "photoCount"] [@default None];
  viewer: view_gallery_viewer_state option [@default None];
  like_count: int option [@key "likeCount"] [@default None];
  likers: profile_view_basic list option [@default None];
}
and view_gallery_viewer_state = {
  like: string option [@default None];
  known_likers: profile_view_basic list option [@key "knownLikers"] [@default None];
  known_liker_count: int option [@key "knownLikerCount"] [@default None];
}
and view_article_publication = {
  provider_id: string option [@key "providerId"] [@default None];
  uri: string;
  title: string;
  description: string;
  created_at: string option [@key "createdAt"] [@default None];
  updated_at: string option [@key "updatedAt"] [@default None];
  labels: Com_atproto_label_defs.label list option [@default None];
  associated_refs: Com_atproto_repo_strongRef.main list option [@key "associatedRefs"] [@default None];
  associated_profiles: profile_view_basic list option [@key "associatedProfiles"] [@default None];
  logo: string option [@default None];
  image: string option [@default None];
  theme: view_article_publication_theme option [@default None];
  viewer: view_article_publication_viewer_state option [@default None];
  subscription_count: int option [@key "subscriptionCount"] [@default None];
  subscribers: profile_view_basic list option [@default None];
}
and view_article_publication_viewer_state = {
  subscription: string option [@default None];
  known_subscribers: profile_view_basic list option [@key "knownSubscribers"] [@default None];
  known_subscriber_count: int option [@key "knownSubscriberCount"] [@default None];
}
and view_article = {
  provider_id: string option [@key "providerId"] [@default None];
  uri: string;
  title: string;
  description: string;
  created_at: string option [@key "createdAt"] [@default None];
  updated_at: string option [@key "updatedAt"] [@default None];
  labels: Com_atproto_label_defs.label list option [@default None];
  associated_refs: Com_atproto_repo_strongRef.main list option [@key "associatedRefs"] [@default None];
  associated_profiles: profile_view_basic list option [@key "associatedProfiles"] [@default None];
  image: string option [@default None];
  publisher: view_article_publication option [@default None];
  reading_time: int option [@key "readingTime"] [@default None];
  viewer: view_article_viewer_state option [@default None];
  like_count: int option [@key "likeCount"] [@default None];
  likers: profile_view_basic list option [@default None];
}
and view_article_viewer_state = {
  like: string option [@default None];
  known_likers: profile_view_basic list option [@key "knownLikers"] [@default None];
  known_liker_count: int option [@key "knownLikerCount"] [@default None];
}
and view_external = {
  uri: string;
  title: string;
  description: string;
  thumb: string option [@default None];
  created_at: string option [@key "createdAt"] [@default None];
  updated_at: string option [@key "updatedAt"] [@default None];
  reading_time: int option [@key "readingTime"] [@default None];
  labels: Com_atproto_label_defs.label list option [@default None];
  source: view_external_source option [@default None];
  associated_refs: Com_atproto_repo_strongRef.main list option [@key "associatedRefs"] [@default None];
  associated_profiles: profile_view_basic list option [@key "associatedProfiles"] [@default None];
}
and actor_viewer_state = {
  muted: bool option [@default None];
  muted_only_reposts: bool option [@key "mutedOnlyReposts"] [@default None];
  muted_only_quoteposts: bool option [@key "mutedOnlyQuoteposts"] [@default None];
  muted_by_list: list_view_basic option [@key "mutedByList"] [@default None];
  blocked_by: bool option [@key "blockedBy"] [@default None];
  blocking: string option [@default None];
  blocking_by_list: list_view_basic option [@key "blockingByList"] [@default None];
  following: string option [@default None];
  followed_by: string option [@key "followedBy"] [@default None];
  known_followers: known_followers option [@key "knownFollowers"] [@default None];
  activity_subscription: App_bsky_notification_defs.activity_subscription option [@key "activitySubscription"] [@default None];
}
and known_followers = {
  count: int;
  followers: profile_view_basic list;
}

let rec data_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.embed.external#viewArticle" ->
        (match view_article_of_yojson json with
         | Ok v -> Ok (ViewArticle v)
         | Error e -> Error e)
    | "app.bsky.embed.external#viewArticlePublication" ->
        (match view_article_publication_of_yojson json with
         | Ok v -> Ok (ViewArticlePublication v)
         | Error e -> Error e)
    | "app.bsky.embed.external#viewGallery" ->
        (match view_gallery_of_yojson json with
         | Ok v -> Ok (ViewGallery v)
         | Error e -> Error e)
    | "app.bsky.embed.external#viewLivestream" ->
        (match view_livestream_of_yojson json with
         | Ok v -> Ok (ViewLivestream v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

and actor_embed_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.embed.external#view" ->
        (match external_view_of_yojson json with
         | Ok v -> Ok (ExternalView v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

and profile_view_basic_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let did = json |> member "did" |> to_string in
    let handle = json |> member "handle" |> to_string in
    let display_name = json |> member "displayName" |> to_option to_string in
    let pronouns = json |> member "pronouns" |> to_option to_string in
    let avatar = json |> member "avatar" |> to_option to_string in
    let banner = json |> member "banner" |> to_option to_string in
    let associated = json |> member "associated" |> to_option (fun x -> match profile_associated_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let viewer = json |> member "viewer" |> to_option (fun x -> match actor_viewer_state_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let labels = json |> member "labels" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_label_defs.label_of_yojson x with Ok v -> Some v | _ -> None)) in
    let created_at = json |> member "createdAt" |> to_option to_string in
    let verification = json |> member "verification" |> to_option (fun x -> match verification_state_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let status = json |> member "status" |> to_option (fun x -> match status_view_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let debug = json |> member "debug" |> to_option (fun j -> j) in
    Ok { did; handle; display_name; pronouns; avatar; banner; associated; viewer; labels; created_at; verification; status; debug }
  with e -> Error (Printexc.to_string e)

and status_view_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let uri = json |> member "uri" |> to_option to_string in
    let cid = json |> member "cid" |> to_option to_string in
    let status = json |> member "status" |> to_string in
    let record = json |> member "record" |> (fun j -> j) in
    let embed = json |> member "embed" |> to_option (fun x -> match actor_embed_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let labels = json |> member "labels" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_label_defs.label_of_yojson x with Ok v -> Some v | _ -> None)) in
    let expires_at = json |> member "expiresAt" |> to_option to_string in
    let is_active = json |> member "isActive" |> to_option to_bool in
    let is_disabled = json |> member "isDisabled" |> to_option to_bool in
    Ok { uri; cid; status; record; embed; labels; expires_at; is_active; is_disabled }
  with e -> Error (Printexc.to_string e)

and external_view_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let external_ = json |> member "external" |> view_external_of_yojson |> Result.get_ok in
    let data = json |> member "data" |> to_option (fun x -> match data_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    Ok { external_; data }
  with e -> Error (Printexc.to_string e)

and view_livestream_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let provider_id = json |> member "providerId" |> to_option to_string in
    let uri = json |> member "uri" |> to_string in
    let title = json |> member "title" |> to_string in
    let description = json |> member "description" |> to_string in
    let created_at = json |> member "createdAt" |> to_option to_string in
    let updated_at = json |> member "updatedAt" |> to_option to_string in
    let labels = json |> member "labels" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_label_defs.label_of_yojson x with Ok v -> Some v | _ -> None)) in
    let associated_refs = json |> member "associatedRefs" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_repo_strongRef.main_of_yojson x with Ok v -> Some v | _ -> None)) in
    let associated_profiles = json |> member "associatedProfiles" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match profile_view_basic_of_yojson x with Ok v -> Some v | _ -> None)) in
    let image = json |> member "image" |> to_option to_string in
    let active = json |> member "active" |> to_bool in
    let started_at = json |> member "startedAt" |> to_option to_string in
    let ended_at = json |> member "endedAt" |> to_option to_string in
    let last_seen_at = json |> member "lastSeenAt" |> to_option to_string in
    Ok { provider_id; uri; title; description; created_at; updated_at; labels; associated_refs; associated_profiles; image; active; started_at; ended_at; last_seen_at }
  with e -> Error (Printexc.to_string e)

and view_gallery_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let provider_id = json |> member "providerId" |> to_option to_string in
    let uri = json |> member "uri" |> to_string in
    let title = json |> member "title" |> to_string in
    let description = json |> member "description" |> to_string in
    let created_at = json |> member "createdAt" |> to_option to_string in
    let updated_at = json |> member "updatedAt" |> to_option to_string in
    let labels = json |> member "labels" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_label_defs.label_of_yojson x with Ok v -> Some v | _ -> None)) in
    let associated_refs = json |> member "associatedRefs" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_repo_strongRef.main_of_yojson x with Ok v -> Some v | _ -> None)) in
    let associated_profiles = json |> member "associatedProfiles" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match profile_view_basic_of_yojson x with Ok v -> Some v | _ -> None)) in
    let items = json |> member "items" |> (fun j -> to_list j |> List.filter_map (fun x -> match items_item_of_yojson x with Ok v -> Some v | _ -> None)) in
    let photo_count = json |> member "photoCount" |> to_option to_int in
    let viewer = json |> member "viewer" |> to_option (fun x -> match view_gallery_viewer_state_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let like_count = json |> member "likeCount" |> to_option to_int in
    let likers = json |> member "likers" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match profile_view_basic_of_yojson x with Ok v -> Some v | _ -> None)) in
    Ok { provider_id; uri; title; description; created_at; updated_at; labels; associated_refs; associated_profiles; items; photo_count; viewer; like_count; likers }
  with e -> Error (Printexc.to_string e)

and view_gallery_viewer_state_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let like = json |> member "like" |> to_option to_string in
    let known_likers = json |> member "knownLikers" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match profile_view_basic_of_yojson x with Ok v -> Some v | _ -> None)) in
    let known_liker_count = json |> member "knownLikerCount" |> to_option to_int in
    Ok { like; known_likers; known_liker_count }
  with e -> Error (Printexc.to_string e)

and view_article_publication_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let provider_id = json |> member "providerId" |> to_option to_string in
    let uri = json |> member "uri" |> to_string in
    let title = json |> member "title" |> to_string in
    let description = json |> member "description" |> to_string in
    let created_at = json |> member "createdAt" |> to_option to_string in
    let updated_at = json |> member "updatedAt" |> to_option to_string in
    let labels = json |> member "labels" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_label_defs.label_of_yojson x with Ok v -> Some v | _ -> None)) in
    let associated_refs = json |> member "associatedRefs" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_repo_strongRef.main_of_yojson x with Ok v -> Some v | _ -> None)) in
    let associated_profiles = json |> member "associatedProfiles" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match profile_view_basic_of_yojson x with Ok v -> Some v | _ -> None)) in
    let logo = json |> member "logo" |> to_option to_string in
    let image = json |> member "image" |> to_option to_string in
    let theme = json |> member "theme" |> to_option (fun x -> match view_article_publication_theme_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let viewer = json |> member "viewer" |> to_option (fun x -> match view_article_publication_viewer_state_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let subscription_count = json |> member "subscriptionCount" |> to_option to_int in
    let subscribers = json |> member "subscribers" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match profile_view_basic_of_yojson x with Ok v -> Some v | _ -> None)) in
    Ok { provider_id; uri; title; description; created_at; updated_at; labels; associated_refs; associated_profiles; logo; image; theme; viewer; subscription_count; subscribers }
  with e -> Error (Printexc.to_string e)

and view_article_publication_viewer_state_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let subscription = json |> member "subscription" |> to_option to_string in
    let known_subscribers = json |> member "knownSubscribers" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match profile_view_basic_of_yojson x with Ok v -> Some v | _ -> None)) in
    let known_subscriber_count = json |> member "knownSubscriberCount" |> to_option to_int in
    Ok { subscription; known_subscribers; known_subscriber_count }
  with e -> Error (Printexc.to_string e)

and view_article_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let provider_id = json |> member "providerId" |> to_option to_string in
    let uri = json |> member "uri" |> to_string in
    let title = json |> member "title" |> to_string in
    let description = json |> member "description" |> to_string in
    let created_at = json |> member "createdAt" |> to_option to_string in
    let updated_at = json |> member "updatedAt" |> to_option to_string in
    let labels = json |> member "labels" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_label_defs.label_of_yojson x with Ok v -> Some v | _ -> None)) in
    let associated_refs = json |> member "associatedRefs" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_repo_strongRef.main_of_yojson x with Ok v -> Some v | _ -> None)) in
    let associated_profiles = json |> member "associatedProfiles" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match profile_view_basic_of_yojson x with Ok v -> Some v | _ -> None)) in
    let image = json |> member "image" |> to_option to_string in
    let publisher = json |> member "publisher" |> to_option (fun x -> match view_article_publication_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let reading_time = json |> member "readingTime" |> to_option to_int in
    let viewer = json |> member "viewer" |> to_option (fun x -> match view_article_viewer_state_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let like_count = json |> member "likeCount" |> to_option to_int in
    let likers = json |> member "likers" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match profile_view_basic_of_yojson x with Ok v -> Some v | _ -> None)) in
    Ok { provider_id; uri; title; description; created_at; updated_at; labels; associated_refs; associated_profiles; image; publisher; reading_time; viewer; like_count; likers }
  with e -> Error (Printexc.to_string e)

and view_article_viewer_state_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let like = json |> member "like" |> to_option to_string in
    let known_likers = json |> member "knownLikers" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match profile_view_basic_of_yojson x with Ok v -> Some v | _ -> None)) in
    let known_liker_count = json |> member "knownLikerCount" |> to_option to_int in
    Ok { like; known_likers; known_liker_count }
  with e -> Error (Printexc.to_string e)

and view_external_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let uri = json |> member "uri" |> to_string in
    let title = json |> member "title" |> to_string in
    let description = json |> member "description" |> to_string in
    let thumb = json |> member "thumb" |> to_option to_string in
    let created_at = json |> member "createdAt" |> to_option to_string in
    let updated_at = json |> member "updatedAt" |> to_option to_string in
    let reading_time = json |> member "readingTime" |> to_option to_int in
    let labels = json |> member "labels" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_label_defs.label_of_yojson x with Ok v -> Some v | _ -> None)) in
    let source = json |> member "source" |> to_option (fun x -> match view_external_source_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let associated_refs = json |> member "associatedRefs" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_repo_strongRef.main_of_yojson x with Ok v -> Some v | _ -> None)) in
    let associated_profiles = json |> member "associatedProfiles" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match profile_view_basic_of_yojson x with Ok v -> Some v | _ -> None)) in
    Ok { uri; title; description; thumb; created_at; updated_at; reading_time; labels; source; associated_refs; associated_profiles }
  with e -> Error (Printexc.to_string e)

and actor_viewer_state_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let muted = json |> member "muted" |> to_option to_bool in
    let muted_only_reposts = json |> member "mutedOnlyReposts" |> to_option to_bool in
    let muted_only_quoteposts = json |> member "mutedOnlyQuoteposts" |> to_option to_bool in
    let muted_by_list = json |> member "mutedByList" |> to_option (fun x -> match list_view_basic_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let blocked_by = json |> member "blockedBy" |> to_option to_bool in
    let blocking = json |> member "blocking" |> to_option to_string in
    let blocking_by_list = json |> member "blockingByList" |> to_option (fun x -> match list_view_basic_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let following = json |> member "following" |> to_option to_string in
    let followed_by = json |> member "followedBy" |> to_option to_string in
    let known_followers = json |> member "knownFollowers" |> to_option (fun x -> match known_followers_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let activity_subscription = json |> member "activitySubscription" |> to_option (fun x -> match App_bsky_notification_defs.activity_subscription_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    Ok { muted; muted_only_reposts; muted_only_quoteposts; muted_by_list; blocked_by; blocking; blocking_by_list; following; followed_by; known_followers; activity_subscription }
  with e -> Error (Printexc.to_string e)

and known_followers_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let count = json |> member "count" |> to_int in
    let followers = json |> member "followers" |> (fun j -> to_list j |> List.filter_map (fun x -> match profile_view_basic_of_yojson x with Ok v -> Some v | _ -> None)) in
    Ok { count; followers }
  with e -> Error (Printexc.to_string e)

and data_to_yojson = function
  | ViewArticle v ->
      (match view_article_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external#viewArticle") :: fields)
       | other -> other)
  | ViewArticlePublication v ->
      (match view_article_publication_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external#viewArticlePublication") :: fields)
       | other -> other)
  | ViewGallery v ->
      (match view_gallery_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external#viewGallery") :: fields)
       | other -> other)
  | ViewLivestream v ->
      (match view_livestream_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external#viewLivestream") :: fields)
       | other -> other)
  | Unknown j -> j

and actor_embed_to_yojson = function
  | ExternalView v ->
      (match external_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external#view") :: fields)
       | other -> other)
  | Unknown j -> j

and profile_view_basic_to_yojson (r : profile_view_basic) =
  `Assoc [
    ("did", (fun s -> `String s) r.did);
    ("handle", (fun s -> `String s) r.handle);
    ("displayName", match r.display_name with Some v -> (fun s -> `String s) v | None -> `Null);
    ("pronouns", match r.pronouns with Some v -> (fun s -> `String s) v | None -> `Null);
    ("avatar", match r.avatar with Some v -> (fun s -> `String s) v | None -> `Null);
    ("banner", match r.banner with Some v -> (fun s -> `String s) v | None -> `Null);
    ("associated", match r.associated with Some v -> profile_associated_to_yojson v | None -> `Null);
    ("viewer", match r.viewer with Some v -> actor_viewer_state_to_yojson v | None -> `Null);
    ("labels", match r.labels with Some v -> (fun l -> `List (List.map Com_atproto_label_defs.label_to_yojson l)) v | None -> `Null);
    ("createdAt", match r.created_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("verification", match r.verification with Some v -> verification_state_to_yojson v | None -> `Null);
    ("status", match r.status with Some v -> status_view_to_yojson v | None -> `Null);
    ("debug", match r.debug with Some v -> (fun j -> j) v | None -> `Null)
  ]

and status_view_to_yojson (r : status_view) =
  `Assoc [
    ("uri", match r.uri with Some v -> (fun s -> `String s) v | None -> `Null);
    ("cid", match r.cid with Some v -> (fun s -> `String s) v | None -> `Null);
    ("status", (fun s -> `String s) r.status);
    ("record", (fun j -> j) r.record);
    ("embed", match r.embed with Some v -> actor_embed_to_yojson v | None -> `Null);
    ("labels", match r.labels with Some v -> (fun l -> `List (List.map Com_atproto_label_defs.label_to_yojson l)) v | None -> `Null);
    ("expiresAt", match r.expires_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("isActive", match r.is_active with Some v -> (fun b -> `Bool b) v | None -> `Null);
    ("isDisabled", match r.is_disabled with Some v -> (fun b -> `Bool b) v | None -> `Null)
  ]

and external_view_to_yojson (r : external_view) =
  `Assoc [
    ("external", view_external_to_yojson r.external_);
    ("data", match r.data with Some v -> data_to_yojson v | None -> `Null)
  ]

and view_livestream_to_yojson (r : view_livestream) =
  `Assoc [
    ("providerId", match r.provider_id with Some v -> (fun s -> `String s) v | None -> `Null);
    ("uri", (fun s -> `String s) r.uri);
    ("title", (fun s -> `String s) r.title);
    ("description", (fun s -> `String s) r.description);
    ("createdAt", match r.created_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("updatedAt", match r.updated_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("labels", match r.labels with Some v -> (fun l -> `List (List.map Com_atproto_label_defs.label_to_yojson l)) v | None -> `Null);
    ("associatedRefs", match r.associated_refs with Some v -> (fun l -> `List (List.map Com_atproto_repo_strongRef.main_to_yojson l)) v | None -> `Null);
    ("associatedProfiles", match r.associated_profiles with Some v -> (fun l -> `List (List.map profile_view_basic_to_yojson l)) v | None -> `Null);
    ("image", match r.image with Some v -> (fun s -> `String s) v | None -> `Null);
    ("active", (fun b -> `Bool b) r.active);
    ("startedAt", match r.started_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("endedAt", match r.ended_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("lastSeenAt", match r.last_seen_at with Some v -> (fun s -> `String s) v | None -> `Null)
  ]

and view_gallery_to_yojson (r : view_gallery) =
  `Assoc [
    ("providerId", match r.provider_id with Some v -> (fun s -> `String s) v | None -> `Null);
    ("uri", (fun s -> `String s) r.uri);
    ("title", (fun s -> `String s) r.title);
    ("description", (fun s -> `String s) r.description);
    ("createdAt", match r.created_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("updatedAt", match r.updated_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("labels", match r.labels with Some v -> (fun l -> `List (List.map Com_atproto_label_defs.label_to_yojson l)) v | None -> `Null);
    ("associatedRefs", match r.associated_refs with Some v -> (fun l -> `List (List.map Com_atproto_repo_strongRef.main_to_yojson l)) v | None -> `Null);
    ("associatedProfiles", match r.associated_profiles with Some v -> (fun l -> `List (List.map profile_view_basic_to_yojson l)) v | None -> `Null);
    ("items", (fun l -> `List (List.map items_item_to_yojson l)) r.items);
    ("photoCount", match r.photo_count with Some v -> (fun i -> `Int i) v | None -> `Null);
    ("viewer", match r.viewer with Some v -> view_gallery_viewer_state_to_yojson v | None -> `Null);
    ("likeCount", match r.like_count with Some v -> (fun i -> `Int i) v | None -> `Null);
    ("likers", match r.likers with Some v -> (fun l -> `List (List.map profile_view_basic_to_yojson l)) v | None -> `Null)
  ]

and view_gallery_viewer_state_to_yojson (r : view_gallery_viewer_state) =
  `Assoc [
    ("like", match r.like with Some v -> (fun s -> `String s) v | None -> `Null);
    ("knownLikers", match r.known_likers with Some v -> (fun l -> `List (List.map profile_view_basic_to_yojson l)) v | None -> `Null);
    ("knownLikerCount", match r.known_liker_count with Some v -> (fun i -> `Int i) v | None -> `Null)
  ]

and view_article_publication_to_yojson (r : view_article_publication) =
  `Assoc [
    ("providerId", match r.provider_id with Some v -> (fun s -> `String s) v | None -> `Null);
    ("uri", (fun s -> `String s) r.uri);
    ("title", (fun s -> `String s) r.title);
    ("description", (fun s -> `String s) r.description);
    ("createdAt", match r.created_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("updatedAt", match r.updated_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("labels", match r.labels with Some v -> (fun l -> `List (List.map Com_atproto_label_defs.label_to_yojson l)) v | None -> `Null);
    ("associatedRefs", match r.associated_refs with Some v -> (fun l -> `List (List.map Com_atproto_repo_strongRef.main_to_yojson l)) v | None -> `Null);
    ("associatedProfiles", match r.associated_profiles with Some v -> (fun l -> `List (List.map profile_view_basic_to_yojson l)) v | None -> `Null);
    ("logo", match r.logo with Some v -> (fun s -> `String s) v | None -> `Null);
    ("image", match r.image with Some v -> (fun s -> `String s) v | None -> `Null);
    ("theme", match r.theme with Some v -> view_article_publication_theme_to_yojson v | None -> `Null);
    ("viewer", match r.viewer with Some v -> view_article_publication_viewer_state_to_yojson v | None -> `Null);
    ("subscriptionCount", match r.subscription_count with Some v -> (fun i -> `Int i) v | None -> `Null);
    ("subscribers", match r.subscribers with Some v -> (fun l -> `List (List.map profile_view_basic_to_yojson l)) v | None -> `Null)
  ]

and view_article_publication_viewer_state_to_yojson (r : view_article_publication_viewer_state) =
  `Assoc [
    ("subscription", match r.subscription with Some v -> (fun s -> `String s) v | None -> `Null);
    ("knownSubscribers", match r.known_subscribers with Some v -> (fun l -> `List (List.map profile_view_basic_to_yojson l)) v | None -> `Null);
    ("knownSubscriberCount", match r.known_subscriber_count with Some v -> (fun i -> `Int i) v | None -> `Null)
  ]

and view_article_to_yojson (r : view_article) =
  `Assoc [
    ("providerId", match r.provider_id with Some v -> (fun s -> `String s) v | None -> `Null);
    ("uri", (fun s -> `String s) r.uri);
    ("title", (fun s -> `String s) r.title);
    ("description", (fun s -> `String s) r.description);
    ("createdAt", match r.created_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("updatedAt", match r.updated_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("labels", match r.labels with Some v -> (fun l -> `List (List.map Com_atproto_label_defs.label_to_yojson l)) v | None -> `Null);
    ("associatedRefs", match r.associated_refs with Some v -> (fun l -> `List (List.map Com_atproto_repo_strongRef.main_to_yojson l)) v | None -> `Null);
    ("associatedProfiles", match r.associated_profiles with Some v -> (fun l -> `List (List.map profile_view_basic_to_yojson l)) v | None -> `Null);
    ("image", match r.image with Some v -> (fun s -> `String s) v | None -> `Null);
    ("publisher", match r.publisher with Some v -> view_article_publication_to_yojson v | None -> `Null);
    ("readingTime", match r.reading_time with Some v -> (fun i -> `Int i) v | None -> `Null);
    ("viewer", match r.viewer with Some v -> view_article_viewer_state_to_yojson v | None -> `Null);
    ("likeCount", match r.like_count with Some v -> (fun i -> `Int i) v | None -> `Null);
    ("likers", match r.likers with Some v -> (fun l -> `List (List.map profile_view_basic_to_yojson l)) v | None -> `Null)
  ]

and view_article_viewer_state_to_yojson (r : view_article_viewer_state) =
  `Assoc [
    ("like", match r.like with Some v -> (fun s -> `String s) v | None -> `Null);
    ("knownLikers", match r.known_likers with Some v -> (fun l -> `List (List.map profile_view_basic_to_yojson l)) v | None -> `Null);
    ("knownLikerCount", match r.known_liker_count with Some v -> (fun i -> `Int i) v | None -> `Null)
  ]

and view_external_to_yojson (r : view_external) =
  `Assoc [
    ("uri", (fun s -> `String s) r.uri);
    ("title", (fun s -> `String s) r.title);
    ("description", (fun s -> `String s) r.description);
    ("thumb", match r.thumb with Some v -> (fun s -> `String s) v | None -> `Null);
    ("createdAt", match r.created_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("updatedAt", match r.updated_at with Some v -> (fun s -> `String s) v | None -> `Null);
    ("readingTime", match r.reading_time with Some v -> (fun i -> `Int i) v | None -> `Null);
    ("labels", match r.labels with Some v -> (fun l -> `List (List.map Com_atproto_label_defs.label_to_yojson l)) v | None -> `Null);
    ("source", match r.source with Some v -> view_external_source_to_yojson v | None -> `Null);
    ("associatedRefs", match r.associated_refs with Some v -> (fun l -> `List (List.map Com_atproto_repo_strongRef.main_to_yojson l)) v | None -> `Null);
    ("associatedProfiles", match r.associated_profiles with Some v -> (fun l -> `List (List.map profile_view_basic_to_yojson l)) v | None -> `Null)
  ]

and actor_viewer_state_to_yojson (r : actor_viewer_state) =
  `Assoc [
    ("muted", match r.muted with Some v -> (fun b -> `Bool b) v | None -> `Null);
    ("mutedOnlyReposts", match r.muted_only_reposts with Some v -> (fun b -> `Bool b) v | None -> `Null);
    ("mutedOnlyQuoteposts", match r.muted_only_quoteposts with Some v -> (fun b -> `Bool b) v | None -> `Null);
    ("mutedByList", match r.muted_by_list with Some v -> list_view_basic_to_yojson v | None -> `Null);
    ("blockedBy", match r.blocked_by with Some v -> (fun b -> `Bool b) v | None -> `Null);
    ("blocking", match r.blocking with Some v -> (fun s -> `String s) v | None -> `Null);
    ("blockingByList", match r.blocking_by_list with Some v -> list_view_basic_to_yojson v | None -> `Null);
    ("following", match r.following with Some v -> (fun s -> `String s) v | None -> `Null);
    ("followedBy", match r.followed_by with Some v -> (fun s -> `String s) v | None -> `Null);
    ("knownFollowers", match r.known_followers with Some v -> known_followers_to_yojson v | None -> `Null);
    ("activitySubscription", match r.activity_subscription with Some v -> App_bsky_notification_defs.activity_subscription_to_yojson v | None -> `Null)
  ]

and known_followers_to_yojson (r : known_followers) =
  `Assoc [
    ("count", (fun i -> `Int i) r.count);
    ("followers", (fun l -> `List (List.map profile_view_basic_to_yojson l)) r.followers)
  ]

type profile_view =
  {
    did: string;
    handle: string;
    display_name: string option [@key "displayName"] [@default None];
    pronouns: string option [@default None];
    description: string option [@default None];
    avatar: string option [@default None];
    banner: string option [@default None];
    associated: profile_associated option [@default None];
    indexed_at: string option [@key "indexedAt"] [@default None];
    created_at: string option [@key "createdAt"] [@default None];
    viewer: actor_viewer_state option [@default None];
    labels: Com_atproto_label_defs.label list option [@default None];
    verification: verification_state option [@default None];
    status: status_view option [@default None];
    debug: Yojson.Safe.t option [@default None];
  }
[@@deriving yojson {strict= false}]

type profile_link_view =
  {
    uri: string;
    cid: string;
    url: string;
    title: string option [@default None];
    icon: string option [@default None];
    labels: Com_atproto_label_defs.label list option [@default None];
  }
[@@deriving yojson {strict= false}]

type starter_pack_view_basic =
  {
    uri: string;
    cid: string;
    record: Yojson.Safe.t;
    creator: profile_view_basic;
    list_item_count: int option [@key "listItemCount"] [@default None];
    joined_week_count: int option [@key "joinedWeekCount"] [@default None];
    joined_all_time_count: int option [@key "joinedAllTimeCount"] [@default None];
    labels: Com_atproto_label_defs.label list option [@default None];
    indexed_at: string [@key "indexedAt"];
  }
[@@deriving yojson {strict= false}]

type profile_view_detailed =
  {
    did: string;
    handle: string;
    display_name: string option [@key "displayName"] [@default None];
    description: string option [@default None];
    pronouns: string option [@default None];
    website: string option [@default None];
    avatar: string option [@default None];
    banner: string option [@default None];
    followers_count: int option [@key "followersCount"] [@default None];
    follows_count: int option [@key "followsCount"] [@default None];
    posts_count: int option [@key "postsCount"] [@default None];
    associated: profile_associated option [@default None];
    joined_via_starter_pack: starter_pack_view_basic option [@key "joinedViaStarterPack"] [@default None];
    indexed_at: string option [@key "indexedAt"] [@default None];
    created_at: string option [@key "createdAt"] [@default None];
    viewer: actor_viewer_state option [@default None];
    labels: Com_atproto_label_defs.label list option [@default None];
    pinned_post: Com_atproto_repo_strongRef.main option [@key "pinnedPost"] [@default None];
    links: profile_link_view list option [@default None];
    verification: verification_state option [@default None];
    status: status_view option [@default None];
    debug: Yojson.Safe.t option [@default None];
  }
[@@deriving yojson {strict= false}]

type live_event_preferences =
  {
    hidden_feed_ids: string list option [@key "hiddenFeedIds"] [@default None];
    hide_all_feeds: bool option [@key "hideAllFeeds"] [@default None];
  }
[@@deriving yojson {strict= false}]

type verification_prefs =
  {
    hide_badges: bool option [@key "hideBadges"] [@default None];
  }
[@@deriving yojson {strict= false}]

type postgate_embedding_rules_item =
  | PostgateDisableRule of App_bsky_feed_postgate.disable_rule
  | Unknown of Yojson.Safe.t

let postgate_embedding_rules_item_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.feed.postgate#disableRule" ->
        (match App_bsky_feed_postgate.disable_rule_of_yojson json with
         | Ok v -> Ok (PostgateDisableRule v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let postgate_embedding_rules_item_to_yojson = function
  | PostgateDisableRule v ->
      (match App_bsky_feed_postgate.disable_rule_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.postgate#disableRule") :: fields)
       | other -> other)
  | Unknown j -> j

type threadgate_allow_rules_item =
  | ThreadgateMentionRule of App_bsky_feed_threadgate.mention_rule
  | ThreadgateFollowerRule of App_bsky_feed_threadgate.follower_rule
  | ThreadgateFollowingRule of App_bsky_feed_threadgate.following_rule
  | ThreadgateListRule of App_bsky_feed_threadgate.list_rule
  | Unknown of Yojson.Safe.t

let threadgate_allow_rules_item_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.feed.threadgate#mentionRule" ->
        (match App_bsky_feed_threadgate.mention_rule_of_yojson json with
         | Ok v -> Ok (ThreadgateMentionRule v)
         | Error e -> Error e)
    | "app.bsky.feed.threadgate#followerRule" ->
        (match App_bsky_feed_threadgate.follower_rule_of_yojson json with
         | Ok v -> Ok (ThreadgateFollowerRule v)
         | Error e -> Error e)
    | "app.bsky.feed.threadgate#followingRule" ->
        (match App_bsky_feed_threadgate.following_rule_of_yojson json with
         | Ok v -> Ok (ThreadgateFollowingRule v)
         | Error e -> Error e)
    | "app.bsky.feed.threadgate#listRule" ->
        (match App_bsky_feed_threadgate.list_rule_of_yojson json with
         | Ok v -> Ok (ThreadgateListRule v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let threadgate_allow_rules_item_to_yojson = function
  | ThreadgateMentionRule v ->
      (match App_bsky_feed_threadgate.mention_rule_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.threadgate#mentionRule") :: fields)
       | other -> other)
  | ThreadgateFollowerRule v ->
      (match App_bsky_feed_threadgate.follower_rule_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.threadgate#followerRule") :: fields)
       | other -> other)
  | ThreadgateFollowingRule v ->
      (match App_bsky_feed_threadgate.following_rule_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.threadgate#followingRule") :: fields)
       | other -> other)
  | ThreadgateListRule v ->
      (match App_bsky_feed_threadgate.list_rule_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.threadgate#listRule") :: fields)
       | other -> other)
  | Unknown j -> j

type post_interaction_settings_pref =
  {
    threadgate_allow_rules: threadgate_allow_rules_item list option [@key "threadgateAllowRules"] [@default None];
    postgate_embedding_rules: postgate_embedding_rules_item list option [@key "postgateEmbeddingRules"] [@default None];
  }
[@@deriving yojson {strict= false}]

type labeler_pref_item =
  {
    did: string;
  }
[@@deriving yojson {strict= false}]

type labelers_pref =
  {
    labelers: labeler_pref_item list;
  }
[@@deriving yojson {strict= false}]

type nux =
  {
    id: string;
    completed: bool;
    data: string option [@default None];
    expires_at: string option [@key "expiresAt"] [@default None];
  }
[@@deriving yojson {strict= false}]

type bsky_app_progress_guide =
  {
    guide: string;
  }
[@@deriving yojson {strict= false}]

type bsky_app_state_pref =
  {
    active_progress_guide: bsky_app_progress_guide option [@key "activeProgressGuide"] [@default None];
    hide_post_view_counts: bool option [@key "hidePostViewCounts"] [@default None];
    is_beta_user: bool option [@key "isBetaUser"] [@default None];
    queued_nudges: string list option [@key "queuedNudges"] [@default None];
    nuxs: nux list option [@default None];
  }
[@@deriving yojson {strict= false}]

type hidden_posts_pref =
  {
    items: string list;
  }
[@@deriving yojson {strict= false}]

(** string type with known values *)
type muted_word_target = string
let muted_word_target_of_yojson = function
  | `String s -> Ok s
  | _ -> Error "muted_word_target: expected string"
let muted_word_target_to_yojson s = `String s

type muted_word =
  {
    id: string option [@default None];
    value: string;
    targets: muted_word_target list;
    actor_target: string option [@key "actorTarget"] [@default None];
    expires_at: string option [@key "expiresAt"] [@default None];
  }
[@@deriving yojson {strict= false}]

type muted_words_pref =
  {
    items: muted_word list;
  }
[@@deriving yojson {strict= false}]

type interests_pref =
  {
    updated_at: string option [@key "updatedAt"] [@default None];
    tags: string list;
  }
[@@deriving yojson {strict= false}]

type thread_view_pref =
  {
    sort: string option [@default None];
  }
[@@deriving yojson {strict= false}]

type feed_view_pref =
  {
    feed: string;
    hide_replies: bool option [@key "hideReplies"] [@default None];
    hide_replies_by_unfollowed: bool option [@key "hideRepliesByUnfollowed"] [@default None];
    hide_replies_by_like_count: int option [@key "hideRepliesByLikeCount"] [@default None];
    hide_reposts: bool option [@key "hideReposts"] [@default None];
    hide_quote_posts: bool option [@key "hideQuotePosts"] [@default None];
  }
[@@deriving yojson {strict= false}]

type declared_age_pref =
  {
    is_over_age13: bool option [@key "isOverAge13"] [@default None];
    is_over_age16: bool option [@key "isOverAge16"] [@default None];
    is_over_age18: bool option [@key "isOverAge18"] [@default None];
  }
[@@deriving yojson {strict= false}]

type personal_details_pref =
  {
    birth_date: string option [@key "birthDate"] [@default None];
  }
[@@deriving yojson {strict= false}]

type saved_feed =
  {
    id: string;
    type_: string [@key "type"];
    value: string;
    pinned: bool;
  }
[@@deriving yojson {strict= false}]

type saved_feeds_pref_v2 =
  {
    items: saved_feed list;
  }
[@@deriving yojson {strict= false}]

type saved_feeds_pref =
  {
    pinned: string list;
    saved: string list;
    timeline_index: int option [@key "timelineIndex"] [@default None];
  }
[@@deriving yojson {strict= false}]

type content_label_pref =
  {
    labeler_did: string option [@key "labelerDid"] [@default None];
    label: string;
    visibility: string;
  }
[@@deriving yojson {strict= false}]

type adult_content_pref =
  {
    enabled: bool;
  }
[@@deriving yojson {strict= false}]

type preferences_item =
  | AdultContentPref of adult_content_pref
  | ContentLabelPref of content_label_pref
  | SavedFeedsPref of saved_feeds_pref
  | SavedFeedsPrefV2 of saved_feeds_pref_v2
  | PersonalDetailsPref of personal_details_pref
  | DeclaredAgePref of declared_age_pref
  | FeedViewPref of feed_view_pref
  | ThreadViewPref of thread_view_pref
  | InterestsPref of interests_pref
  | MutedWordsPref of muted_words_pref
  | HiddenPostsPref of hidden_posts_pref
  | BskyAppStatePref of bsky_app_state_pref
  | LabelersPref of labelers_pref
  | PostInteractionSettingsPref of post_interaction_settings_pref
  | VerificationPrefs of verification_prefs
  | LiveEventPreferences of live_event_preferences
  | Unknown of Yojson.Safe.t

let preferences_item_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.actor.defs#adultContentPref" ->
        (match adult_content_pref_of_yojson json with
         | Ok v -> Ok (AdultContentPref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#contentLabelPref" ->
        (match content_label_pref_of_yojson json with
         | Ok v -> Ok (ContentLabelPref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#savedFeedsPref" ->
        (match saved_feeds_pref_of_yojson json with
         | Ok v -> Ok (SavedFeedsPref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#savedFeedsPrefV2" ->
        (match saved_feeds_pref_v2_of_yojson json with
         | Ok v -> Ok (SavedFeedsPrefV2 v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#personalDetailsPref" ->
        (match personal_details_pref_of_yojson json with
         | Ok v -> Ok (PersonalDetailsPref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#declaredAgePref" ->
        (match declared_age_pref_of_yojson json with
         | Ok v -> Ok (DeclaredAgePref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#feedViewPref" ->
        (match feed_view_pref_of_yojson json with
         | Ok v -> Ok (FeedViewPref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#threadViewPref" ->
        (match thread_view_pref_of_yojson json with
         | Ok v -> Ok (ThreadViewPref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#interestsPref" ->
        (match interests_pref_of_yojson json with
         | Ok v -> Ok (InterestsPref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#mutedWordsPref" ->
        (match muted_words_pref_of_yojson json with
         | Ok v -> Ok (MutedWordsPref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#hiddenPostsPref" ->
        (match hidden_posts_pref_of_yojson json with
         | Ok v -> Ok (HiddenPostsPref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#bskyAppStatePref" ->
        (match bsky_app_state_pref_of_yojson json with
         | Ok v -> Ok (BskyAppStatePref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#labelersPref" ->
        (match labelers_pref_of_yojson json with
         | Ok v -> Ok (LabelersPref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#postInteractionSettingsPref" ->
        (match post_interaction_settings_pref_of_yojson json with
         | Ok v -> Ok (PostInteractionSettingsPref v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#verificationPrefs" ->
        (match verification_prefs_of_yojson json with
         | Ok v -> Ok (VerificationPrefs v)
         | Error e -> Error e)
    | "app.bsky.actor.defs#liveEventPreferences" ->
        (match live_event_preferences_of_yojson json with
         | Ok v -> Ok (LiveEventPreferences v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let preferences_item_to_yojson = function
  | AdultContentPref v ->
      (match adult_content_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#adultContentPref") :: fields)
       | other -> other)
  | ContentLabelPref v ->
      (match content_label_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#contentLabelPref") :: fields)
       | other -> other)
  | SavedFeedsPref v ->
      (match saved_feeds_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#savedFeedsPref") :: fields)
       | other -> other)
  | SavedFeedsPrefV2 v ->
      (match saved_feeds_pref_v2_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#savedFeedsPrefV2") :: fields)
       | other -> other)
  | PersonalDetailsPref v ->
      (match personal_details_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#personalDetailsPref") :: fields)
       | other -> other)
  | DeclaredAgePref v ->
      (match declared_age_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#declaredAgePref") :: fields)
       | other -> other)
  | FeedViewPref v ->
      (match feed_view_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#feedViewPref") :: fields)
       | other -> other)
  | ThreadViewPref v ->
      (match thread_view_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#threadViewPref") :: fields)
       | other -> other)
  | InterestsPref v ->
      (match interests_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#interestsPref") :: fields)
       | other -> other)
  | MutedWordsPref v ->
      (match muted_words_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#mutedWordsPref") :: fields)
       | other -> other)
  | HiddenPostsPref v ->
      (match hidden_posts_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#hiddenPostsPref") :: fields)
       | other -> other)
  | BskyAppStatePref v ->
      (match bsky_app_state_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#bskyAppStatePref") :: fields)
       | other -> other)
  | LabelersPref v ->
      (match labelers_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#labelersPref") :: fields)
       | other -> other)
  | PostInteractionSettingsPref v ->
      (match post_interaction_settings_pref_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#postInteractionSettingsPref") :: fields)
       | other -> other)
  | VerificationPrefs v ->
      (match verification_prefs_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#verificationPrefs") :: fields)
       | other -> other)
  | LiveEventPreferences v ->
      (match live_event_preferences_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#liveEventPreferences") :: fields)
       | other -> other)
  | Unknown j -> j

type preferences = preferences_item list
let preferences_of_yojson json =
  let open Yojson.Safe.Util in
  Ok (to_list json |> List.filter_map (fun x -> match preferences_item_of_yojson x with Ok v -> Some v | _ -> None))
let preferences_to_yojson l = `List (List.map preferences_item_to_yojson l)

type external_ =
  {
    uri: string;
    title: string;
    description: string;
    thumb: Hermes.blob option [@default None];
    associated_refs: Com_atproto_repo_strongRef.main list option [@key "associatedRefs"] [@default None];
  }
[@@deriving yojson {strict= false}]

type external_main =
  {
    external_: external_ [@key "external"];
  }
[@@deriving yojson {strict= false}]

type record_main =
  {
    record: Com_atproto_repo_strongRef.main;
  }
[@@deriving yojson {strict= false}]

type labeler_viewer_state =
  {
    like: string option [@default None];
  }
[@@deriving yojson {strict= false}]

type labeler_view =
  {
    uri: string;
    cid: string;
    creator: profile_view;
    like_count: int option [@key "likeCount"] [@default None];
    viewer: labeler_viewer_state option [@default None];
    indexed_at: string [@key "indexedAt"];
    labels: Com_atproto_label_defs.label list option [@default None];
  }
[@@deriving yojson {strict= false}]

type list_view =
  {
    uri: string;
    cid: string;
    creator: profile_view;
    name: string;
    purpose: list_purpose;
    description: string option [@default None];
    description_facets: App_bsky_richtext_facet.main list option [@key "descriptionFacets"] [@default None];
    avatar: string option [@default None];
    list_item_count: int option [@key "listItemCount"] [@default None];
    labels: Com_atproto_label_defs.label list option [@default None];
    viewer: list_viewer_state option [@default None];
    indexed_at: string [@key "indexedAt"];
  }
[@@deriving yojson {strict= false}]

type generator_viewer_state =
  {
    like: string option [@default None];
  }
[@@deriving yojson {strict= false}]

type generator_view =
  {
    uri: string;
    cid: string;
    did: string;
    creator: profile_view;
    display_name: string [@key "displayName"];
    description: string option [@default None];
    description_facets: App_bsky_richtext_facet.main list option [@key "descriptionFacets"] [@default None];
    avatar: string option [@default None];
    like_count: int option [@key "likeCount"] [@default None];
    accepts_interactions: bool option [@key "acceptsInteractions"] [@default None];
    labels: Com_atproto_label_defs.label list option [@default None];
    viewer: generator_viewer_state option [@default None];
    content_mode: string option [@key "contentMode"] [@default None];
    indexed_at: string [@key "indexedAt"];
  }
[@@deriving yojson {strict= false}]

type view_detached =
  {
    uri: string;
    detached: bool;
  }
[@@deriving yojson {strict= false}]

type blocked_author =
  {
    did: string;
    viewer: actor_viewer_state option [@default None];
  }
[@@deriving yojson {strict= false}]

type view_blocked =
  {
    uri: string;
    blocked: bool;
    author: blocked_author;
  }
[@@deriving yojson {strict= false}]

type view_not_found =
  {
    uri: string;
    not_found: bool [@key "notFound"];
  }
[@@deriving yojson {strict= false}]

type record_with_media_media =
  | Images of App_bsky_embed_images.main
  | Video of App_bsky_embed_video.main
  | Gallery of App_bsky_embed_gallery.main
  | External of external_main
  | Unknown of Yojson.Safe.t

let record_with_media_media_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.embed.images" ->
        (match App_bsky_embed_images.main_of_yojson json with
         | Ok v -> Ok (Images v)
         | Error e -> Error e)
    | "app.bsky.embed.video" ->
        (match App_bsky_embed_video.main_of_yojson json with
         | Ok v -> Ok (Video v)
         | Error e -> Error e)
    | "app.bsky.embed.gallery" ->
        (match App_bsky_embed_gallery.main_of_yojson json with
         | Ok v -> Ok (Gallery v)
         | Error e -> Error e)
    | "app.bsky.embed.external" ->
        (match external_main_of_yojson json with
         | Ok v -> Ok (External v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let record_with_media_media_to_yojson = function
  | Images v ->
      (match App_bsky_embed_images.main_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.images") :: fields)
       | other -> other)
  | Video v ->
      (match App_bsky_embed_video.main_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.video") :: fields)
       | other -> other)
  | Gallery v ->
      (match App_bsky_embed_gallery.main_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.gallery") :: fields)
       | other -> other)
  | External v ->
      (match external_main_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external") :: fields)
       | other -> other)
  | Unknown j -> j

type embeds_item =
  | ImagesView of App_bsky_embed_images.view
  | VideoView of App_bsky_embed_video.view
  | GalleryView of App_bsky_embed_gallery.view
  | ExternalView of external_view
  | RecordView of record_view
  | RecordWithMediaView of record_with_media_view
  | Unknown of Yojson.Safe.t
and record =
  | ViewRecord of view_record
  | ViewNotFound of view_not_found
  | ViewBlocked of view_blocked
  | ViewDetached of view_detached
  | DefsGeneratorView of generator_view
  | DefsListView of list_view
  | DefsLabelerView of labeler_view
  | DefsStarterPackViewBasic of starter_pack_view_basic
  | Unknown of Yojson.Safe.t
and record_view = {
  record: record;
}
and view_record = {
  uri: string;
  cid: string;
  author: profile_view_basic;
  value: Yojson.Safe.t;
  labels: Com_atproto_label_defs.label list option [@default None];
  reply_count: int option [@key "replyCount"] [@default None];
  repost_count: int option [@key "repostCount"] [@default None];
  like_count: int option [@key "likeCount"] [@default None];
  quote_count: int option [@key "quoteCount"] [@default None];
  op_thread_post_index: int option [@key "opThreadPostIndex"] [@default None];
  op_thread_post_count: int option [@key "opThreadPostCount"] [@default None];
  embeds: embeds_item list option [@default None];
  indexed_at: string [@key "indexedAt"];
  edited_at: string option [@key "editedAt"] [@default None];
}
and record_with_media_view = {
  record: record_view;
  media: record_with_media_media;
}

let rec embeds_item_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.embed.images#view" ->
        (match App_bsky_embed_images.view_of_yojson json with
         | Ok v -> Ok (ImagesView v)
         | Error e -> Error e)
    | "app.bsky.embed.video#view" ->
        (match App_bsky_embed_video.view_of_yojson json with
         | Ok v -> Ok (VideoView v)
         | Error e -> Error e)
    | "app.bsky.embed.gallery#view" ->
        (match App_bsky_embed_gallery.view_of_yojson json with
         | Ok v -> Ok (GalleryView v)
         | Error e -> Error e)
    | "app.bsky.embed.external#view" ->
        (match external_view_of_yojson json with
         | Ok v -> Ok (ExternalView v)
         | Error e -> Error e)
    | "app.bsky.embed.record#view" ->
        (match record_view_of_yojson json with
         | Ok v -> Ok (RecordView v)
         | Error e -> Error e)
    | "app.bsky.embed.recordWithMedia#view" ->
        (match record_with_media_view_of_yojson json with
         | Ok v -> Ok (RecordWithMediaView v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

and record_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.embed.record#viewRecord" ->
        (match view_record_of_yojson json with
         | Ok v -> Ok (ViewRecord v)
         | Error e -> Error e)
    | "app.bsky.embed.record#viewNotFound" ->
        (match view_not_found_of_yojson json with
         | Ok v -> Ok (ViewNotFound v)
         | Error e -> Error e)
    | "app.bsky.embed.record#viewBlocked" ->
        (match view_blocked_of_yojson json with
         | Ok v -> Ok (ViewBlocked v)
         | Error e -> Error e)
    | "app.bsky.embed.record#viewDetached" ->
        (match view_detached_of_yojson json with
         | Ok v -> Ok (ViewDetached v)
         | Error e -> Error e)
    | "app.bsky.feed.defs#generatorView" ->
        (match generator_view_of_yojson json with
         | Ok v -> Ok (DefsGeneratorView v)
         | Error e -> Error e)
    | "app.bsky.graph.defs#listView" ->
        (match list_view_of_yojson json with
         | Ok v -> Ok (DefsListView v)
         | Error e -> Error e)
    | "app.bsky.labeler.defs#labelerView" ->
        (match labeler_view_of_yojson json with
         | Ok v -> Ok (DefsLabelerView v)
         | Error e -> Error e)
    | "app.bsky.graph.defs#starterPackViewBasic" ->
        (match starter_pack_view_basic_of_yojson json with
         | Ok v -> Ok (DefsStarterPackViewBasic v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

and record_view_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let record = json |> member "record" |> record_of_yojson |> Result.get_ok in
    Ok { record }
  with e -> Error (Printexc.to_string e)

and view_record_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let uri = json |> member "uri" |> to_string in
    let cid = json |> member "cid" |> to_string in
    let author = json |> member "author" |> profile_view_basic_of_yojson |> Result.get_ok in
    let value = json |> member "value" |> (fun j -> j) in
    let labels = json |> member "labels" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match Com_atproto_label_defs.label_of_yojson x with Ok v -> Some v | _ -> None)) in
    let reply_count = json |> member "replyCount" |> to_option to_int in
    let repost_count = json |> member "repostCount" |> to_option to_int in
    let like_count = json |> member "likeCount" |> to_option to_int in
    let quote_count = json |> member "quoteCount" |> to_option to_int in
    let op_thread_post_index = json |> member "opThreadPostIndex" |> to_option to_int in
    let op_thread_post_count = json |> member "opThreadPostCount" |> to_option to_int in
    let embeds = json |> member "embeds" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match embeds_item_of_yojson x with Ok v -> Some v | _ -> None)) in
    let indexed_at = json |> member "indexedAt" |> to_string in
    let edited_at = json |> member "editedAt" |> to_option to_string in
    Ok { uri; cid; author; value; labels; reply_count; repost_count; like_count; quote_count; op_thread_post_index; op_thread_post_count; embeds; indexed_at; edited_at }
  with e -> Error (Printexc.to_string e)

and record_with_media_view_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let record = json |> member "record" |> record_view_of_yojson |> Result.get_ok in
    let media = json |> member "media" |> record_with_media_media_of_yojson |> Result.get_ok in
    Ok { record; media }
  with e -> Error (Printexc.to_string e)

and embeds_item_to_yojson = function
  | ImagesView v ->
      (match App_bsky_embed_images.view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.images#view") :: fields)
       | other -> other)
  | VideoView v ->
      (match App_bsky_embed_video.view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.video#view") :: fields)
       | other -> other)
  | GalleryView v ->
      (match App_bsky_embed_gallery.view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.gallery#view") :: fields)
       | other -> other)
  | ExternalView v ->
      (match external_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external#view") :: fields)
       | other -> other)
  | RecordView v ->
      (match record_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.record#view") :: fields)
       | other -> other)
  | RecordWithMediaView v ->
      (match record_with_media_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.recordWithMedia#view") :: fields)
       | other -> other)
  | Unknown j -> j

and record_to_yojson = function
  | ViewRecord v ->
      (match view_record_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.record#viewRecord") :: fields)
       | other -> other)
  | ViewNotFound v ->
      (match view_not_found_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.record#viewNotFound") :: fields)
       | other -> other)
  | ViewBlocked v ->
      (match view_blocked_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.record#viewBlocked") :: fields)
       | other -> other)
  | ViewDetached v ->
      (match view_detached_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.record#viewDetached") :: fields)
       | other -> other)
  | DefsGeneratorView v ->
      (match generator_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#generatorView") :: fields)
       | other -> other)
  | DefsListView v ->
      (match list_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.graph.defs#listView") :: fields)
       | other -> other)
  | DefsLabelerView v ->
      (match labeler_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.labeler.defs#labelerView") :: fields)
       | other -> other)
  | DefsStarterPackViewBasic v ->
      (match starter_pack_view_basic_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.graph.defs#starterPackViewBasic") :: fields)
       | other -> other)
  | Unknown j -> j

and record_view_to_yojson (r : record_view) =
  `Assoc [
    ("record", record_to_yojson r.record)
  ]

and view_record_to_yojson (r : view_record) =
  `Assoc [
    ("uri", (fun s -> `String s) r.uri);
    ("cid", (fun s -> `String s) r.cid);
    ("author", profile_view_basic_to_yojson r.author);
    ("value", (fun j -> j) r.value);
    ("labels", match r.labels with Some v -> (fun l -> `List (List.map Com_atproto_label_defs.label_to_yojson l)) v | None -> `Null);
    ("replyCount", match r.reply_count with Some v -> (fun i -> `Int i) v | None -> `Null);
    ("repostCount", match r.repost_count with Some v -> (fun i -> `Int i) v | None -> `Null);
    ("likeCount", match r.like_count with Some v -> (fun i -> `Int i) v | None -> `Null);
    ("quoteCount", match r.quote_count with Some v -> (fun i -> `Int i) v | None -> `Null);
    ("opThreadPostIndex", match r.op_thread_post_index with Some v -> (fun i -> `Int i) v | None -> `Null);
    ("opThreadPostCount", match r.op_thread_post_count with Some v -> (fun i -> `Int i) v | None -> `Null);
    ("embeds", match r.embeds with Some v -> (fun l -> `List (List.map embeds_item_to_yojson l)) v | None -> `Null);
    ("indexedAt", (fun s -> `String s) r.indexed_at);
    ("editedAt", match r.edited_at with Some v -> (fun s -> `String s) v | None -> `Null)
  ]

and record_with_media_view_to_yojson (r : record_with_media_view) =
  `Assoc [
    ("record", record_view_to_yojson r.record);
    ("media", record_with_media_media_to_yojson r.media)
  ]

type record_with_media_main =
  {
    record: record_main;
    media: record_with_media_media;
  }
[@@deriving yojson {strict= false}]

type threadgate_view =
  {
    uri: string option [@default None];
    cid: string option [@default None];
    record: Yojson.Safe.t option [@default None];
    lists: list_view_basic list option [@default None];
  }
[@@deriving yojson {strict= false}]

type known_likers =
  {
    count: int;
    actors: profile_view_basic list;
  }
[@@deriving yojson {strict= false}]

type feed_viewer_state =
  {
    repost: string option [@default None];
    like: string option [@default None];
    bookmarked: bool option [@default None];
    thread_muted: bool option [@key "threadMuted"] [@default None];
    reply_disabled: bool option [@key "replyDisabled"] [@default None];
    embedding_disabled: bool option [@key "embeddingDisabled"] [@default None];
    pinned: bool option [@default None];
    known_likers: known_likers option [@key "knownLikers"] [@default None];
  }
[@@deriving yojson {strict= false}]

type feed_embed =
  | ImagesView of App_bsky_embed_images.view
  | VideoView of App_bsky_embed_video.view
  | GalleryView of App_bsky_embed_gallery.view
  | ExternalView of external_view
  | RecordView of record_view
  | RecordWithMediaView of record_with_media_view
  | Unknown of Yojson.Safe.t

let feed_embed_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.embed.images#view" ->
        (match App_bsky_embed_images.view_of_yojson json with
         | Ok v -> Ok (ImagesView v)
         | Error e -> Error e)
    | "app.bsky.embed.video#view" ->
        (match App_bsky_embed_video.view_of_yojson json with
         | Ok v -> Ok (VideoView v)
         | Error e -> Error e)
    | "app.bsky.embed.gallery#view" ->
        (match App_bsky_embed_gallery.view_of_yojson json with
         | Ok v -> Ok (GalleryView v)
         | Error e -> Error e)
    | "app.bsky.embed.external#view" ->
        (match external_view_of_yojson json with
         | Ok v -> Ok (ExternalView v)
         | Error e -> Error e)
    | "app.bsky.embed.record#view" ->
        (match record_view_of_yojson json with
         | Ok v -> Ok (RecordView v)
         | Error e -> Error e)
    | "app.bsky.embed.recordWithMedia#view" ->
        (match record_with_media_view_of_yojson json with
         | Ok v -> Ok (RecordWithMediaView v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let feed_embed_to_yojson = function
  | ImagesView v ->
      (match App_bsky_embed_images.view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.images#view") :: fields)
       | other -> other)
  | VideoView v ->
      (match App_bsky_embed_video.view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.video#view") :: fields)
       | other -> other)
  | GalleryView v ->
      (match App_bsky_embed_gallery.view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.gallery#view") :: fields)
       | other -> other)
  | ExternalView v ->
      (match external_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.external#view") :: fields)
       | other -> other)
  | RecordView v ->
      (match record_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.record#view") :: fields)
       | other -> other)
  | RecordWithMediaView v ->
      (match record_with_media_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.recordWithMedia#view") :: fields)
       | other -> other)
  | Unknown j -> j

type post_view =
  {
    uri: string;
    cid: string;
    author: profile_view_basic;
    record: Yojson.Safe.t;
    embed: embeds_item option [@default None];
    bookmark_count: int option [@key "bookmarkCount"] [@default None];
    reply_count: int option [@key "replyCount"] [@default None];
    repost_count: int option [@key "repostCount"] [@default None];
    like_count: int option [@key "likeCount"] [@default None];
    quote_count: int option [@key "quoteCount"] [@default None];
    view_count: int option [@key "viewCount"] [@default None];
    indexed_at: string [@key "indexedAt"];
    edited_at: string option [@key "editedAt"] [@default None];
    viewer: feed_viewer_state option [@default None];
    labels: Com_atproto_label_defs.label list option [@default None];
    threadgate: threadgate_view option [@default None];
    debug: Yojson.Safe.t option [@default None];
  }
[@@deriving yojson {strict= false}]

type thread_context =
  {
    root_author_like: string option [@key "rootAuthorLike"] [@default None];
  }
[@@deriving yojson {strict= false}]

type reason_pin = unit
let reason_pin_of_yojson _ = Ok ()
let reason_pin_to_yojson () = `Assoc []

type reason_repost =
  {
    by: profile_view_basic;
    uri: string option [@default None];
    cid: string option [@default None];
    indexed_at: string [@key "indexedAt"];
  }
[@@deriving yojson {strict= false}]

type blocked_post =
  {
    uri: string;
    blocked: bool;
    author: blocked_author;
  }
[@@deriving yojson {strict= false}]

type not_found_post =
  {
    uri: string;
    not_found: bool [@key "notFound"];
  }
[@@deriving yojson {strict= false}]

type feed_parent =
  | PostView of post_view
  | NotFoundPost of not_found_post
  | BlockedPost of blocked_post
  | Unknown of Yojson.Safe.t

let feed_parent_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.feed.defs#postView" ->
        (match post_view_of_yojson json with
         | Ok v -> Ok (PostView v)
         | Error e -> Error e)
    | "app.bsky.feed.defs#notFoundPost" ->
        (match not_found_post_of_yojson json with
         | Ok v -> Ok (NotFoundPost v)
         | Error e -> Error e)
    | "app.bsky.feed.defs#blockedPost" ->
        (match blocked_post_of_yojson json with
         | Ok v -> Ok (BlockedPost v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let feed_parent_to_yojson = function
  | PostView v ->
      (match post_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#postView") :: fields)
       | other -> other)
  | NotFoundPost v ->
      (match not_found_post_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#notFoundPost") :: fields)
       | other -> other)
  | BlockedPost v ->
      (match blocked_post_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#blockedPost") :: fields)
       | other -> other)
  | Unknown j -> j

type root =
  | PostView of post_view
  | NotFoundPost of not_found_post
  | BlockedPost of blocked_post
  | Unknown of Yojson.Safe.t

let root_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.feed.defs#postView" ->
        (match post_view_of_yojson json with
         | Ok v -> Ok (PostView v)
         | Error e -> Error e)
    | "app.bsky.feed.defs#notFoundPost" ->
        (match not_found_post_of_yojson json with
         | Ok v -> Ok (NotFoundPost v)
         | Error e -> Error e)
    | "app.bsky.feed.defs#blockedPost" ->
        (match blocked_post_of_yojson json with
         | Ok v -> Ok (BlockedPost v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let root_to_yojson = function
  | PostView v ->
      (match post_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#postView") :: fields)
       | other -> other)
  | NotFoundPost v ->
      (match not_found_post_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#notFoundPost") :: fields)
       | other -> other)
  | BlockedPost v ->
      (match blocked_post_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#blockedPost") :: fields)
       | other -> other)
  | Unknown j -> j

type reply_ref =
  {
    root: feed_parent;
    parent: feed_parent;
    grandparent_author: profile_view_basic option [@key "grandparentAuthor"] [@default None];
  }
[@@deriving yojson {strict= false}]

type feed_reason =
  | ReasonRepost of reason_repost
  | ReasonPin of reason_pin
  | Unknown of Yojson.Safe.t

let feed_reason_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.feed.defs#reasonRepost" ->
        (match reason_repost_of_yojson json with
         | Ok v -> Ok (ReasonRepost v)
         | Error e -> Error e)
    | "app.bsky.feed.defs#reasonPin" ->
        (match reason_pin_of_yojson json with
         | Ok v -> Ok (ReasonPin v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let feed_reason_to_yojson = function
  | ReasonRepost v ->
      (match reason_repost_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#reasonRepost") :: fields)
       | other -> other)
  | ReasonPin v ->
      (match reason_pin_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#reasonPin") :: fields)
       | other -> other)
  | Unknown j -> j

type feed_view_post =
  {
    post: post_view;
    reply: reply_ref option [@default None];
    op_thread_post_index: int option [@key "opThreadPostIndex"] [@default None];
    op_thread_post_count: int option [@key "opThreadPostCount"] [@default None];
    reason: feed_reason option [@default None];
    feed_context: string option [@key "feedContext"] [@default None];
    req_id: string option [@key "reqId"] [@default None];
  }
[@@deriving yojson {strict= false}]

type replies_item =
  | ThreadViewPost of thread_view_post
  | NotFoundPost of not_found_post
  | BlockedPost of blocked_post
  | Unknown of Yojson.Safe.t
and thread_view_post = {
  post: post_view;
  parent: replies_item option [@default None];
  replies: replies_item list option [@default None];
  thread_context: thread_context option [@key "threadContext"] [@default None];
}

let rec replies_item_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.feed.defs#threadViewPost" ->
        (match thread_view_post_of_yojson json with
         | Ok v -> Ok (ThreadViewPost v)
         | Error e -> Error e)
    | "app.bsky.feed.defs#notFoundPost" ->
        (match not_found_post_of_yojson json with
         | Ok v -> Ok (NotFoundPost v)
         | Error e -> Error e)
    | "app.bsky.feed.defs#blockedPost" ->
        (match blocked_post_of_yojson json with
         | Ok v -> Ok (BlockedPost v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

and thread_view_post_of_yojson json =
  let open Yojson.Safe.Util in
  try
    let post = json |> member "post" |> post_view_of_yojson |> Result.get_ok in
    let parent = json |> member "parent" |> to_option (fun x -> match replies_item_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    let replies = json |> member "replies" |> to_option (fun j -> to_list j |> List.filter_map (fun x -> match replies_item_of_yojson x with Ok v -> Some v | _ -> None)) in
    let thread_context = json |> member "threadContext" |> to_option (fun x -> match thread_context_of_yojson x with Ok v -> Some v | _ -> None) |> Option.join in
    Ok { post; parent; replies; thread_context }
  with e -> Error (Printexc.to_string e)

and replies_item_to_yojson = function
  | ThreadViewPost v ->
      (match thread_view_post_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#threadViewPost") :: fields)
       | other -> other)
  | NotFoundPost v ->
      (match not_found_post_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#notFoundPost") :: fields)
       | other -> other)
  | BlockedPost v ->
      (match blocked_post_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#blockedPost") :: fields)
       | other -> other)
  | Unknown j -> j

and thread_view_post_to_yojson (r : thread_view_post) =
  `Assoc [
    ("post", post_view_to_yojson r.post);
    ("parent", match r.parent with Some v -> replies_item_to_yojson v | None -> `Null);
    ("replies", match r.replies with Some v -> (fun l -> `List (List.map replies_item_to_yojson l)) v | None -> `Null);
    ("threadContext", match r.thread_context with Some v -> thread_context_to_yojson v | None -> `Null)
  ]

type skeleton_reason_pin = unit
let skeleton_reason_pin_of_yojson _ = Ok ()
let skeleton_reason_pin_to_yojson () = `Assoc []

type skeleton_reason_repost =
  {
    repost: string;
  }
[@@deriving yojson {strict= false}]

type skeleton_feed_post =
  {
    post: string;
    reason: feed_reason option [@default None];
    feed_context: string option [@key "feedContext"] [@default None];
  }
[@@deriving yojson {strict= false}]

type interaction =
  {
    item: string option [@default None];
    event: string option [@default None];
    view_context: string option [@key "viewContext"] [@default None];
    payload: Yojson.Safe.t option [@default None];
    feed_context: string option [@key "feedContext"] [@default None];
    req_id: string option [@key "reqId"] [@default None];
  }
[@@deriving yojson {strict= false}]

(** Request that less content like the given feed item be shown in the feed *)
let request_less = "app.bsky.feed.defs#requestLess"

(** Request that more content like the given feed item be shown in the feed *)
let request_more = "app.bsky.feed.defs#requestMore"

(** User clicked through to the feed item *)
let clickthrough_item = "app.bsky.feed.defs#clickthroughItem"

(** User clicked through to the author of the feed item *)
let clickthrough_author = "app.bsky.feed.defs#clickthroughAuthor"

(** User clicked through to the reposter of the feed item *)
let clickthrough_reposter = "app.bsky.feed.defs#clickthroughReposter"

(** User clicked through to the embedded content of the feed item *)
let clickthrough_embed = "app.bsky.feed.defs#clickthroughEmbed"

(** Declares the feed generator returns any types of posts. *)
let content_mode_unspecified = "app.bsky.feed.defs#contentModeUnspecified"

(** Declares the feed generator returns posts containing app.bsky.embed.video embeds. *)
let content_mode_video = "app.bsky.feed.defs#contentModeVideo"

(** Feed item was seen by user *)
let interaction_seen = "app.bsky.feed.defs#interactionSeen"

(** User liked the feed item *)
let interaction_like = "app.bsky.feed.defs#interactionLike"

(** User reposted the feed item *)
let interaction_repost = "app.bsky.feed.defs#interactionRepost"

(** User replied to the feed item *)
let interaction_reply = "app.bsky.feed.defs#interactionReply"

(** User quoted the feed item *)
let interaction_quote = "app.bsky.feed.defs#interactionQuote"

(** User shared the feed item *)
let interaction_share = "app.bsky.feed.defs#interactionShare"

(** User followed the author of the feed item *)
let interaction_follow = "app.bsky.feed.defs#interactionFollow"

(** Application-defined interaction with the feed item *)
let interaction_unspecced = "app.bsky.feed.defs#interactionUnspecced"

type list_item_view =
  {
    uri: string;
    subject: profile_view;
    subject_opted_out: bool option [@key "subjectOptedOut"] [@default None];
  }
[@@deriving yojson {strict= false}]

type starter_pack_view =
  {
    uri: string;
    cid: string;
    record: Yojson.Safe.t;
    creator: profile_view_basic;
    list_: list_view_basic option [@key "list"] [@default None];
    list_items_sample: list_item_view list option [@key "listItemsSample"] [@default None];
    feeds: generator_view list option [@default None];
    joined_week_count: int option [@key "joinedWeekCount"] [@default None];
    joined_all_time_count: int option [@key "joinedAllTimeCount"] [@default None];
    labels: Com_atproto_label_defs.label list option [@default None];
    indexed_at: string [@key "indexedAt"];
  }
[@@deriving yojson {strict= false}]

(** A list of actors to apply an aggregate moderation action (mute/block) on. *)
let modlist = "app.bsky.graph.defs#modlist"

(** A list of actors used for curation purposes such as list feeds or interaction gating. *)
let curatelist = "app.bsky.graph.defs#curatelist"

(** A list of actors used for only for reference purposes such as within a starter pack. *)
let referencelist = "app.bsky.graph.defs#referencelist"

type not_found_actor =
  {
    actor: string;
    not_found: bool [@key "notFound"];
  }
[@@deriving yojson {strict= false}]

type relationship =
  {
    did: string;
    following: string option [@default None];
    followed_by: string option [@key "followedBy"] [@default None];
    blocking: string option [@default None];
    blocked_by: string option [@key "blockedBy"] [@default None];
    blocking_by_list: string option [@key "blockingByList"] [@default None];
    blocked_by_list: string option [@key "blockedByList"] [@default None];
  }
[@@deriving yojson {strict= false}]

type labeler_policies =
  {
    label_values: Com_atproto_label_defs.label_value list [@key "labelValues"];
    label_value_definitions: Com_atproto_label_defs.label_value_definition list option [@key "labelValueDefinitions"] [@default None];
  }
[@@deriving yojson {strict= false}]

type labeler_view_detailed =
  {
    uri: string;
    cid: string;
    creator: profile_view;
    policies: labeler_policies;
    like_count: int option [@key "likeCount"] [@default None];
    viewer: labeler_viewer_state option [@default None];
    indexed_at: string [@key "indexedAt"];
    labels: Com_atproto_label_defs.label list option [@default None];
    reason_types: Com_atproto_moderation_defs.reason_type list option [@key "reasonTypes"] [@default None];
    subject_types: Com_atproto_moderation_defs.subject_type list option [@key "subjectTypes"] [@default None];
    subject_collections: string list option [@key "subjectCollections"] [@default None];
  }
[@@deriving yojson {strict= false}]

