(* generated from app.bsky.feed.searchTopics *)

type topic_view =
  {
    value: string;
    post_count: int [@key "postCount"];
    post_count_window: int [@key "postCountWindow"];
  }
[@@deriving yojson {strict= false}]

(** Find topic suggestions for a prefix search term. Expected use is for auto-completion during topic selection. *)
module Main = struct
  let nsid = "app.bsky.feed.searchTopics"

  type params =
  {
    q: string option [@default None];
    limit: int option [@default None];
  }
[@@xrpc_query]

  type output =
  {
    topics: topic_view list;
  }
[@@deriving yojson {strict= false}]

  let call
      ?q
      ?limit
      (client : Hermes.client) : output Lwt.t =
    let params : params = {q; limit} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

