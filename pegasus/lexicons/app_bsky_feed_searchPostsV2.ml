(* generated from app.bsky.feed.searchPostsV2 *)

(** Find posts matching a search query or filters, returning search hits for matching post records. *)
module Main = struct
  let nsid = "app.bsky.feed.searchPostsV2"

  type params =
  {
    cursor: string option [@default None];
    limit: int option [@default None];
    query: string option [@default None];
    sort: string option [@default None];
    authors: string list option [@default None];
    mentions: string list option [@default None];
    domains: string list option [@default None];
    urls: string list option [@default None];
    embedded_at_uris: string list option [@key "embeddedAtUris"] [@default None];
    hashtags: string list option [@default None];
    topics: string list option [@default None];
    exclude_authors: string list option [@key "excludeAuthors"] [@default None];
    exclude_mentions: string list option [@key "excludeMentions"] [@default None];
    exclude_domains: string list option [@key "excludeDomains"] [@default None];
    exclude_urls: string list option [@key "excludeUrls"] [@default None];
    exclude_embedded_at_uris: string list option [@key "excludeEmbeddedAtUris"] [@default None];
    exclude_hashtags: string list option [@key "excludeHashtags"] [@default None];
    since: string option [@default None];
    until: string option [@default None];
    all_time: bool option [@key "allTime"] [@default None];
    languages: string list option [@default None];
    exclude_languages: string list option [@key "excludeLanguages"] [@default None];
    has_media: bool option [@key "hasMedia"] [@default None];
    has_video: bool option [@key "hasVideo"] [@default None];
    reply_parent_uri: string option [@key "replyParentUri"] [@default None];
    thread_root_uri: string option [@key "threadRootUri"] [@default None];
    exclude_replies: bool option [@key "excludeReplies"] [@default None];
    replies_only: bool option [@key "repliesOnly"] [@default None];
    following: bool option [@default None];
    query_language: string option [@key "queryLanguage"] [@default None];
  }
[@@xrpc_query]

  type output =
  {
    cursor: string option [@default None];
    hits_total: int option [@key "hitsTotal"] [@default None];
    posts: App_bsky_feed_defs.post_view list;
    detected_query_languages: string list option [@key "detectedQueryLanguages"] [@default None];
  }
[@@deriving yojson {strict= false}]

  let call
      ?cursor
      ?limit
      ?query
      ?sort
      ?authors
      ?mentions
      ?domains
      ?urls
      ?embedded_at_uris
      ?hashtags
      ?topics
      ?exclude_authors
      ?exclude_mentions
      ?exclude_domains
      ?exclude_urls
      ?exclude_embedded_at_uris
      ?exclude_hashtags
      ?since
      ?until
      ?all_time
      ?languages
      ?exclude_languages
      ?has_media
      ?has_video
      ?reply_parent_uri
      ?thread_root_uri
      ?exclude_replies
      ?replies_only
      ?following
      ?query_language
      (client : Hermes.client) : output Lwt.t =
    let params : params = {cursor; limit; query; sort; authors; mentions; domains; urls; embedded_at_uris; hashtags; topics; exclude_authors; exclude_mentions; exclude_domains; exclude_urls; exclude_embedded_at_uris; exclude_hashtags; since; until; all_time; languages; exclude_languages; has_media; has_video; reply_parent_uri; thread_root_uri; exclude_replies; replies_only; following; query_language} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

