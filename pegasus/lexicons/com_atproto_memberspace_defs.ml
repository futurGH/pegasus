(* generated from com.atproto.memberspace.defs *)

type member =
  {
    did: string;
    read: bool;
    write: bool;
  }
[@@deriving yojson {strict= false}]

