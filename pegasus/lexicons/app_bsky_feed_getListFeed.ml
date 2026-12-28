(* generated from app.bsky.feed.getListFeed *)

(** Get a feed of recent posts from a list (posts and reposts from any actors on the list). Does not require auth. *)
module Main = struct
  let nsid = "app.bsky.feed.getListFeed"

  type params =
  {
    list_: string [@key "list"];
    limit: int option [@default None];
    cursor: string option [@default None];
    since: string option [@default None];
  }
[@@xrpc_query]

  type output =
  {
    cursor: string option [@default None];
    start_cursor: string option [@key "startCursor"] [@default None];
    feed: App_bsky_feed_defs.feed_view_post list;
  }
[@@deriving yojson {strict= false}]

  let call
      ~list_
      ?limit
      ?cursor
      ?since
      (client : Hermes.client) : output Lwt.t =
    let params : params = {list_; limit; cursor; since} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

