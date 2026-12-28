(* generated from com.atproto.managedspace.policy *)

type main =
  {
    managing_app: string [@key "managingApp"];
    publish_policy: bool option [@key "publishPolicy"] [@default None];
  }
[@@deriving yojson {strict= false}]

