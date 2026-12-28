(* generated from com.atproto.memberspace.policy *)

type main =
  {
    public_read: bool option [@key "publicRead"] [@default None];
    public_write: bool option [@key "publicWrite"] [@default None];
    allowed_apps: string list option [@key "allowedApps"] [@default None];
    publish_policy: bool option [@key "publishPolicy"] [@default None];
    publish_members: bool option [@key "publishMembers"] [@default None];
  }
[@@deriving yojson {strict= false}]

