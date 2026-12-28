(* generated from com.atproto.space.getRepo *)

(** Download a space repo as a STAR file. Responses are authenticated with a MAC. Requires auth as the repo's account or with a space credential; implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.getRepo"

  type params =
  {
    space: string;
    repo: string;
  }
[@@xrpc_query]

  (** raw bytes output with content type *)
  type output = bytes * string

  let call
      ~space
      ~repo
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space; repo} in
    Hermes.query_bytes client nsid (params_to_yojson params)
end

