(* generated from com.atproto.space.removeWriter *)

(** Remove an account from a space's writer set, as returned by listWriters. The removal is sent to registered syncers. The account is added back if it makes another authorized write to the space. Does nothing if the account is not in the writer set. Requires auth as the space authority, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.removeWriter"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      space: string;
      repo: string;
    }
  [@@deriving yojson {strict= false}]

  type output = unit
  let output_of_yojson _ = Ok ()

  let call
      ~space
      ~repo
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space; repo} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

