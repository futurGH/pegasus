(* generated from com.atproto.space.listRecords *)

type record =
  {
    collection: string;
    rkey: string;
    cid: string;
    value: Yojson.Safe.t option [@default None];
  }
[@@deriving yojson {strict= false}]

(** List records in a space repo, optionally filtered by collection. Requires auth as the repo's account or with a space credential; implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.listRecords"

  type params =
  {
    space: string;
    repo: string;
    collection: string option [@default None];
    limit: int option [@default None];
    cursor: string option [@default None];
    exclude_values: bool option [@key "excludeValues"] [@default None];
  }
[@@xrpc_query]

  type output =
  {
    cursor: string option [@default None];
    records: record list;
  }
[@@deriving yojson {strict= false}]

  let call
      ~space
      ~repo
      ?collection
      ?limit
      ?cursor
      ?exclude_values
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space; repo; collection; limit; cursor; exclude_values} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

