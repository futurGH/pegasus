(* generated from app.bsky.unspecced.getAtmosphereApps *)

type app_card =
  {
    id: string option [@default None];
    title: string option [@default None];
    description: string option [@default None];
    logo: string option [@default None];
    banner: string option [@default None];
    url: string option [@default None];
    category: string option [@default None];
    overlay_color: string option [@key "overlayColor"] [@default None];
    profile: App_bsky_actor_defs.profile_view_detailed option [@default None];
  }
[@@deriving yojson {strict= false}]

(** Get curated Atmosphere apps. Authentication is optional; authenticated requests include viewer-specific profile state and known followers. *)
module Main = struct
  let nsid = "app.bsky.unspecced.getAtmosphereApps"

  type params =
  {
    category: string option [@default None];
  }
[@@xrpc_query]

  type output =
  {
    apps: app_card list;
  }
[@@deriving yojson {strict= false}]

  let call
      ?category
      (client : Hermes.client) : output Lwt.t =
    let params : params = {category} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

