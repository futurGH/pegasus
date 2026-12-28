(* generated from app.bsky.actor.contentVisibilityDeclaration *)

type main =
  {
    hide_from_algorithmic_recommendations: bool [@key "hideFromAlgorithmicRecommendations"];
  }
[@@deriving yojson {strict= false}]

