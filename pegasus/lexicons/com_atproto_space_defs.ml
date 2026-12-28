(* generated from com.atproto.space.defs *)

type commit =
  {
    ver: int;
    repo: string;
    space: string;
    rev: string;
    data: Hermes.lex_bytes;
  }
[@@deriving yojson {strict= false}]

type repo_write =
  {
    repo: string;
    repo_rev: string [@key "repoRev"];
    data: Hermes.lex_bytes;
    space_rev: string [@key "spaceRev"];
    prev_space_rev: string option [@key "prevSpaceRev"] [@default None];
  }
[@@deriving yojson {strict= false}]

type repo_removed =
  {
    repo: string;
    space_rev: string [@key "spaceRev"];
    prev_space_rev: string option [@key "prevSpaceRev"] [@default None];
  }
[@@deriving yojson {strict= false}]

