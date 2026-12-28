(* generated from app.bsky.graph.referencelistoptout *)

type main =
  {
    subject: string;
    created_at: string [@key "createdAt"];
  }
[@@deriving yojson {strict= false}]

