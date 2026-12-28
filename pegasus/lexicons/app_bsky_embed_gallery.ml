(* generated from app.bsky.embed.gallery *)

type image =
  {
    image: Hermes.blob;
    alt: string;
    aspect_ratio: App_bsky_embed_defs.aspect_ratio [@key "aspectRatio"];
  }
[@@deriving yojson {strict= false}]

type items_item =
  | Image of image
  | Unknown of Yojson.Safe.t

let items_item_of_yojson json =
  let open Yojson.Safe.Util in
  try
    match json |> member "$type" |> to_string with
    | "app.bsky.embed.gallery#image" ->
        (match image_of_yojson json with
         | Ok v -> Ok (Image v)
         | Error e -> Error e)
    | _ -> Ok (Unknown json)
  with _ -> Error "failed to parse union"

let items_item_to_yojson = function
  | Image v ->
      (match image_to_yojson v with
       | `Assoc fields -> `Assoc (("$type", `String "app.bsky.embed.gallery#image") :: fields)
       | other -> other)
  | Unknown j -> j

type main =
  {
    items: items_item list;
  }
[@@deriving yojson {strict= false}]

type view_image =
  {
    thumbnail: string;
    fullsize: string;
    alt: string;
    aspect_ratio: App_bsky_embed_defs.aspect_ratio [@key "aspectRatio"];
  }
[@@deriving yojson {strict= false}]

type view =
  {
    items: items_item list;
  }
[@@deriving yojson {strict= false}]

