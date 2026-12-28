(* generated from com.atproto.space.exportSpaceMeta *)

(** Export a space's state, such as its policy and member list, as a STAR file for account migration. Requires auth as the space authority, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.exportSpaceMeta"

  type params =
  {
    space: string;
  }
[@@xrpc_query]

  (** raw bytes output with content type *)
  type output = bytes * string

  let call
      ~space
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space} in
    Hermes.query_bytes client nsid (params_to_yojson params)
end

