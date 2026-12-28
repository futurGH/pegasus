(* generated from com.atproto.memberspace.putMembers *)

(** Add members to a space, or update existing members' access, in a single commit. Requires auth as the space authority, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.memberspace.putMembers"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      space: string;
      members: Com_atproto_memberspace_defs.member list;
    }
  [@@deriving yojson {strict= false}]

  type output = unit
  let output_of_yojson _ = Ok ()

  let call
      ~space
      ~members
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space; members} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

