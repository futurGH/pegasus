(* generated from com.atproto.memberspace.listMembers *)

(** List the members of a space with a memberspace policy. Requires auth as the space authority, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.memberspace.listMembers"

  type params =
  {
    space: string;
    limit: int option [@default None];
    cursor: string option [@default None];
  }
[@@xrpc_query]

  type output =
  {
    cursor: string option [@default None];
    members: Com_atproto_memberspace_defs.member list;
  }
[@@deriving yojson {strict= false}]

  let call
      ~space
      ?limit
      ?cursor
      (client : Hermes.client) : output Lwt.t =
    let params : params = {space; limit; cursor} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

