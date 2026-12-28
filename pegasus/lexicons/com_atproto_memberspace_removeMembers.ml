(* generated from com.atproto.memberspace.removeMembers *)

(** Remove members from a space in a single commit. DIDs that are not members are ignored. Requires auth as the space authority, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.memberspace.removeMembers"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      space: string;
      dids: string list;
    }
  [@@deriving yojson {strict= false}]

  type output = unit
  let output_of_yojson _ = Ok ()

  let call
      ~space
      ~dids
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space; dids} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

