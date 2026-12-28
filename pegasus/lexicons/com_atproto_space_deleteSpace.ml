(* generated from com.atproto.space.deleteSpace *)

(** Delete a space, along with the authority's space repo. Requires auth as the space authority, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.deleteSpace"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      space: string;
    }
  [@@deriving yojson {strict= false}]

  type output = unit
  let output_of_yojson _ = Ok ()

  let call
      ~space
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

