(* generated from app.bsky.unspecced.getAtmosphereRecordView *)

(** Get a hydrated view of one Atmosphere record. Requires authentication. Without `cid` the latest version of the record is returned; with `cid` exactly that version is returned, never another. Dependencies of the record are always latest. Returns an empty object when the record is missing or not visible. When the record is visible but cannot produce a view, only the associations are returned. *)
module Main = struct
  let nsid = "app.bsky.unspecced.getAtmosphereRecordView"

  type params =
  {
    uri: string;
    cid: string option [@default None];
  }
[@@xrpc_query]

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

type output =
  {
    view: view option [@default None];
    associated_refs: Com_atproto_repo_strongRef.main list option [@key "associatedRefs"] [@default None];
    associated_records: Yojson.Safe.t list option [@key "associatedRecords"] [@default None];
  }
[@@deriving yojson {strict= false}]

  let call
      ~uri
      ?cid
      (client : Hermes.client) : output Lwt.t =
    let params : params = {uri; cid} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

