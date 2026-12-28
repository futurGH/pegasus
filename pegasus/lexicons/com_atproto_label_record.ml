(* generated from com.atproto.label.record *)

type main =
  {
    uri: string;
    cid: string option [@default None];
    val_: string [@key "val"];
    cts: string;
    exp: string option [@default None];
  }
[@@deriving yojson {strict= false}]

