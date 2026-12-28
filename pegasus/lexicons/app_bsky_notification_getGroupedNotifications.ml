(* generated from app.bsky.notification.getGroupedNotifications *)

type contact_match_notification =
  {
    actor: string;
  }
[@@deriving yojson {strict= false}]

type starter_pack_joined_notification =
  {
    actor: string;
    starter_pack: string [@key "starterPack"];
  }
[@@deriving yojson {strict= false}]

type unverified_notification =
  {
    actor: string;
  }
[@@deriving yojson {strict= false}]

type verified_notification =
  {
    actor: string;
  }
[@@deriving yojson {strict= false}]

type follow_back_notification =
  {
    actor: string;
    starter_pack: string option [@key "starterPack"] [@default None];
  }
[@@deriving yojson {strict= false}]

type mention_notification =
  {
    post: string;
    parent: string option [@default None];
  }
[@@deriving yojson {strict= false}]

type quote_notification =
  {
    post: string;
    parent: string option [@default None];
  }
[@@deriving yojson {strict= false}]

type reply_notification =
  {
    post: string;
    parent: string;
  }
[@@deriving yojson {strict= false}]

type generator_like_item =
  {
    actor: string;
  }
[@@deriving yojson {strict= false}]

type generator_like_group =
  {
    generator: string;
    items: generator_like_item list;
  }
[@@deriving yojson {strict= false}]

type subscribed_post_item =
  {
    actor: string;
    post: string;
    parent: string option [@default None];
  }
[@@deriving yojson {strict= false}]

type subscribed_post_group =
  {
    items: subscribed_post_item list;
  }
[@@deriving yojson {strict= false}]

type follow_item =
  {
    actor: string;
    starter_pack: string option [@key "starterPack"] [@default None];
  }
[@@deriving yojson {strict= false}]

type follow_group =
  {
    items: follow_item list;
  }
[@@deriving yojson {strict= false}]

type repost_via_repost_item =
  {
    actor: string;
  }
[@@deriving yojson {strict= false}]

type repost_via_repost_group =
  {
    post: string;
    via_repost: string [@key "viaRepost"];
    items: repost_via_repost_item list;
  }
[@@deriving yojson {strict= false}]

type like_via_repost_item =
  {
    actor: string;
  }
[@@deriving yojson {strict= false}]

type like_via_repost_group =
  {
    post: string;
    via_repost: string [@key "viaRepost"];
    items: like_via_repost_item list;
  }
[@@deriving yojson {strict= false}]

type repost_item =
  {
    actor: string;
  }
[@@deriving yojson {strict= false}]

type repost_group =
  {
    post: string;
    items: repost_item list;
  }
[@@deriving yojson {strict= false}]

type multi_post_repost_via_repost_item =
  {
    post: string;
    via_repost: string [@key "viaRepost"];
  }
[@@deriving yojson {strict= false}]

type multi_post_repost_via_repost_group =
  {
    actor: string;
    items: multi_post_repost_via_repost_item list;
  }
[@@deriving yojson {strict= false}]

type multi_post_like_via_repost_item =
  {
    post: string;
    via_repost: string [@key "viaRepost"];
  }
[@@deriving yojson {strict= false}]

type multi_post_like_via_repost_group =
  {
    actor: string;
    items: multi_post_like_via_repost_item list;
  }
[@@deriving yojson {strict= false}]

type multi_post_repost_item =
  {
    post: string;
  }
[@@deriving yojson {strict= false}]

type multi_post_repost_group =
  {
    actor: string;
    items: multi_post_repost_item list;
  }
[@@deriving yojson {strict= false}]

type multi_post_like_item =
  {
    post: string;
  }
[@@deriving yojson {strict= false}]

type multi_post_like_group =
  {
    actor: string;
    items: multi_post_like_item list;
  }
[@@deriving yojson {strict= false}]

type like_item =
  {
    actor: string;
  }
[@@deriving yojson {strict= false}]

type like_group =
  {
    post: string;
    items: like_item list;
  }
[@@deriving yojson {strict= false}]

type kind =
  | LikeGroup of like_group
  | MultiPostLikeGroup of multi_post_like_group
  | MultiPostRepostGroup of multi_post_repost_group
  | MultiPostLikeViaRepostGroup of multi_post_like_via_repost_group
  | MultiPostRepostViaRepostGroup of multi_post_repost_via_repost_group
  | RepostGroup of repost_group
  | LikeViaRepostGroup of like_via_repost_group
  | RepostViaRepostGroup of repost_via_repost_group
  | FollowGroup of follow_group
  | SubscribedPostGroup of subscribed_post_group
  | GeneratorLikeGroup of generator_like_group
  | ReplyNotification of reply_notification
  | QuoteNotification of quote_notification
  | MentionNotification of mention_notification
  | FollowBackNotification of follow_back_notification
  | VerifiedNotification of verified_notification
  | UnverifiedNotification of unverified_notification
  | StarterPackJoinedNotification of starter_pack_joined_notification
  | ContactMatchNotification of contact_match_notification
  | Unknown of Yojson.Safe.t

let kind_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.notification.getGroupedNotifications#likeGroup" ->
        (match like_group_of_yojson json with
         | Ok v -> Ok (LikeGroup v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#multiPostLikeGroup" ->
        (match multi_post_like_group_of_yojson json with
         | Ok v -> Ok (MultiPostLikeGroup v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#multiPostRepostGroup" ->
        (match multi_post_repost_group_of_yojson json with
         | Ok v -> Ok (MultiPostRepostGroup v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#multiPostLikeViaRepostGroup" ->
        (match multi_post_like_via_repost_group_of_yojson json with
         | Ok v -> Ok (MultiPostLikeViaRepostGroup v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#multiPostRepostViaRepostGroup" ->
        (match multi_post_repost_via_repost_group_of_yojson json with
         | Ok v -> Ok (MultiPostRepostViaRepostGroup v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#repostGroup" ->
        (match repost_group_of_yojson json with
         | Ok v -> Ok (RepostGroup v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#likeViaRepostGroup" ->
        (match like_via_repost_group_of_yojson json with
         | Ok v -> Ok (LikeViaRepostGroup v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#repostViaRepostGroup" ->
        (match repost_via_repost_group_of_yojson json with
         | Ok v -> Ok (RepostViaRepostGroup v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#followGroup" ->
        (match follow_group_of_yojson json with
         | Ok v -> Ok (FollowGroup v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#subscribedPostGroup" ->
        (match subscribed_post_group_of_yojson json with
         | Ok v -> Ok (SubscribedPostGroup v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#generatorLikeGroup" ->
        (match generator_like_group_of_yojson json with
         | Ok v -> Ok (GeneratorLikeGroup v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#replyNotification" ->
        (match reply_notification_of_yojson json with
         | Ok v -> Ok (ReplyNotification v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#quoteNotification" ->
        (match quote_notification_of_yojson json with
         | Ok v -> Ok (QuoteNotification v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#mentionNotification" ->
        (match mention_notification_of_yojson json with
         | Ok v -> Ok (MentionNotification v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#followBackNotification" ->
        (match follow_back_notification_of_yojson json with
         | Ok v -> Ok (FollowBackNotification v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#verifiedNotification" ->
        (match verified_notification_of_yojson json with
         | Ok v -> Ok (VerifiedNotification v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#unverifiedNotification" ->
        (match unverified_notification_of_yojson json with
         | Ok v -> Ok (UnverifiedNotification v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#starterPackJoinedNotification" ->
        (match starter_pack_joined_notification_of_yojson json with
         | Ok v -> Ok (StarterPackJoinedNotification v)
         | Error e -> Error e)
    | "app.bsky.notification.getGroupedNotifications#contactMatchNotification" ->
        (match contact_match_notification_of_yojson json with
         | Ok v -> Ok (ContactMatchNotification v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let kind_to_yojson = function
  | LikeGroup v ->
      (match like_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#likeGroup") :: fields)
       | other -> other)
  | MultiPostLikeGroup v ->
      (match multi_post_like_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#multiPostLikeGroup") :: fields)
       | other -> other)
  | MultiPostRepostGroup v ->
      (match multi_post_repost_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#multiPostRepostGroup") :: fields)
       | other -> other)
  | MultiPostLikeViaRepostGroup v ->
      (match multi_post_like_via_repost_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#multiPostLikeViaRepostGroup") :: fields)
       | other -> other)
  | MultiPostRepostViaRepostGroup v ->
      (match multi_post_repost_via_repost_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#multiPostRepostViaRepostGroup") :: fields)
       | other -> other)
  | RepostGroup v ->
      (match repost_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#repostGroup") :: fields)
       | other -> other)
  | LikeViaRepostGroup v ->
      (match like_via_repost_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#likeViaRepostGroup") :: fields)
       | other -> other)
  | RepostViaRepostGroup v ->
      (match repost_via_repost_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#repostViaRepostGroup") :: fields)
       | other -> other)
  | FollowGroup v ->
      (match follow_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#followGroup") :: fields)
       | other -> other)
  | SubscribedPostGroup v ->
      (match subscribed_post_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#subscribedPostGroup") :: fields)
       | other -> other)
  | GeneratorLikeGroup v ->
      (match generator_like_group_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#generatorLikeGroup") :: fields)
       | other -> other)
  | ReplyNotification v ->
      (match reply_notification_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#replyNotification") :: fields)
       | other -> other)
  | QuoteNotification v ->
      (match quote_notification_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#quoteNotification") :: fields)
       | other -> other)
  | MentionNotification v ->
      (match mention_notification_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#mentionNotification") :: fields)
       | other -> other)
  | FollowBackNotification v ->
      (match follow_back_notification_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#followBackNotification") :: fields)
       | other -> other)
  | VerifiedNotification v ->
      (match verified_notification_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#verifiedNotification") :: fields)
       | other -> other)
  | UnverifiedNotification v ->
      (match unverified_notification_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#unverifiedNotification") :: fields)
       | other -> other)
  | StarterPackJoinedNotification v ->
      (match starter_pack_joined_notification_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#starterPackJoinedNotification") :: fields)
       | other -> other)
  | ContactMatchNotification v ->
      (match contact_match_notification_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.notification.getGroupedNotifications#contactMatchNotification") :: fields)
       | other -> other)
  | Unknown j -> j

type group =
  {
    id: string;
    is_read: bool [@key "isRead"];
    indexed_at: string [@key "indexedAt"];
    count: int;
    kind: kind;
  }
[@@deriving yojson {strict= false}]

(** [UNSTABLE - DO NOT USE THIS ENDPOINT WHILE THIS NOTE IS HERE] Enumerate notifications for the requesting account, pre-grouped for rendering. Supersedes listNotifications. Requires auth. *)
module Main = struct
  let nsid = "app.bsky.notification.getGroupedNotifications"

  type params =
  {
    feed: string option [@default None];
    limit: int option [@default None];
    cursor: string option [@default None];
  }
[@@xrpc_query]

  type related_views_item =
  | ProfileViewBasic of App_bsky_actor_defs.profile_view_basic
  | BlockedPost of App_bsky_feed_defs.blocked_post
  | GeneratorView of App_bsky_feed_defs.generator_view
  | NotFoundPost of App_bsky_feed_defs.not_found_post
  | PostView of App_bsky_feed_defs.post_view
  | StarterPackViewBasic of App_bsky_graph_defs.starter_pack_view_basic
  | Unknown of Yojson.Safe.t

let related_views_item_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.actor.defs#profileViewBasic" ->
        (match App_bsky_actor_defs.profile_view_basic_of_yojson json with
         | Ok v -> Ok (ProfileViewBasic v)
         | Error e -> Error e)
    | "app.bsky.feed.defs#blockedPost" ->
        (match App_bsky_feed_defs.blocked_post_of_yojson json with
         | Ok v -> Ok (BlockedPost v)
         | Error e -> Error e)
    | "app.bsky.feed.defs#generatorView" ->
        (match App_bsky_feed_defs.generator_view_of_yojson json with
         | Ok v -> Ok (GeneratorView v)
         | Error e -> Error e)
    | "app.bsky.feed.defs#notFoundPost" ->
        (match App_bsky_feed_defs.not_found_post_of_yojson json with
         | Ok v -> Ok (NotFoundPost v)
         | Error e -> Error e)
    | "app.bsky.feed.defs#postView" ->
        (match App_bsky_feed_defs.post_view_of_yojson json with
         | Ok v -> Ok (PostView v)
         | Error e -> Error e)
    | "app.bsky.graph.defs#starterPackViewBasic" ->
        (match App_bsky_graph_defs.starter_pack_view_basic_of_yojson json with
         | Ok v -> Ok (StarterPackViewBasic v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let related_views_item_to_yojson = function
  | ProfileViewBasic v ->
      (match App_bsky_actor_defs.profile_view_basic_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.actor.defs#profileViewBasic") :: fields)
       | other -> other)
  | BlockedPost v ->
      (match App_bsky_feed_defs.blocked_post_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#blockedPost") :: fields)
       | other -> other)
  | GeneratorView v ->
      (match App_bsky_feed_defs.generator_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#generatorView") :: fields)
       | other -> other)
  | NotFoundPost v ->
      (match App_bsky_feed_defs.not_found_post_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#notFoundPost") :: fields)
       | other -> other)
  | PostView v ->
      (match App_bsky_feed_defs.post_view_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.feed.defs#postView") :: fields)
       | other -> other)
  | StarterPackViewBasic v ->
      (match App_bsky_graph_defs.starter_pack_view_basic_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.graph.defs#starterPackViewBasic") :: fields)
       | other -> other)
  | Unknown j -> j

type output =
  {
    cursor: string option [@default None];
    groups: group list;
    seen_at: string option [@key "seenAt"] [@default None];
    related_views: related_views_item list option [@key "relatedViews"] [@default None];
  }
[@@deriving yojson {strict= false}]

  let call
      ?feed
      ?limit
      ?cursor
      (client : Hermes.client) : output Lwt.t =
    let params : params = {feed; limit; cursor} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

