(* generated from com.atproto.space.getBlob *)

(** Get a blob referenced by a record in a space repo. Returns the full blob as originally uploaded. Requires auth as the repo's account or with a space credential; implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.getBlob"

  type params =
  {
    space: string;
    repo: string;
    cid: string;
  }
[@@xrpc_query]

  (** raw bytes output with content type *)
  type output = bytes * string

  let call
      ~space
      ~repo
      ~cid
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space; repo; cid} in
    Hermes.query_bytes client nsid (params_to_yojson params)
end

