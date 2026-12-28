(* generated from com.atproto.space.getDelegationToken *)

(** Get a delegation token for a space, to exchange with the space host for a space credential. Requires auth, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.getDelegationToken"

  type params =
  {
    space: string;
  }
[@@xrpc_query]

  type output =
  {
    token: string;
  }
[@@deriving yojson {strict= false}]

  let call
      ~space
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

