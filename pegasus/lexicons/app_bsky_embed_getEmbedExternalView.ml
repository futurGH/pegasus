(* generated from app.bsky.embed.getEmbedExternalView *)

type validation_error =
  {
    code: string;
    message: string;
  }
[@@deriving yojson {strict= false}]

(** Resolve one AT-URI record into the data needed to render an enhanced external embed. URL eligibility checks are not independent website confirmation. When validation passes, returns data, associatedRefs and associatedRecords, plus a legacy view for Standard.site records only. Failed validation returns validationErrors and, when available, unverifiedAssociatedRefs and unverifiedAssociatedRecords; no view or data is built. An empty response means no usable record URI was selected. *)
module Main = struct
  let nsid = "app.bsky.embed.getEmbedExternalView"

  type params =
  {
    url: string;
    canonical_uri: string option [@key "canonicalUri"] [@default None];
    uris: string list option [@default None];
  }
[@@xrpc_query]

  type data =
  | ViewArticle of App_bsky_embed_external.view_article
  | ViewArticlePublication of App_bsky_embed_external.view_article_publication
  | ViewGallery of App_bsky_embed_external.view_gallery
  | ViewLivestream of App_bsky_embed_external.view_livestream
  | Unknown of Yojson.Safe.t

let data_of_yojson json =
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

let data_to_yojson = function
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
    view: App_bsky_embed_external.view option [@default None];
    data: data option [@default None];
    associated_refs: Com_atproto_repo_strongRef.main list option [@key "associatedRefs"] [@default None];
    associated_records: Yojson.Safe.t list option [@key "associatedRecords"] [@default None];
    unverified_associated_refs: Com_atproto_repo_strongRef.main list option [@key "unverifiedAssociatedRefs"] [@default None];
    unverified_associated_records: Yojson.Safe.t list option [@key "unverifiedAssociatedRecords"] [@default None];
    validation_errors: validation_error list option [@key "validationErrors"] [@default None];
  }
[@@deriving yojson {strict= false}]

  let call
      ~url
      ?canonical_uri
      ?uris
      (client : Hermes.client) : output Lwt.t =
    let params : params = {url; canonical_uri; uris} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

