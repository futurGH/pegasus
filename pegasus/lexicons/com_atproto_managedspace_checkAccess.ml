(* generated from com.atproto.managedspace.checkAccess *)

(** Check an account's read and write access to a managed space. Called by the space host, implemented by the space's managing app. Requires service auth. *)
module Main = struct
  let nsid = "com.atproto.managedspace.checkAccess"

  type params =
  {
    space: string;
    repo: string option [@default None];
    client_id: string option [@key "clientId"] [@default None];
  }
[@@xrpc_query]

  type output =
  {
    read: bool;
    write: bool;
  }
[@@deriving yojson {strict= false}]

  let call
      ~space
      ?repo
      ?client_id
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space; repo; client_id} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

