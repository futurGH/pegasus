(* generated from com.atproto.space.clearRecords *)

(** Delete all records in the authenticated account's space repo. In the space authority's repo, records published from the space's configuration (such as its policy) are kept. Requires auth, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.clearRecords"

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
let output_to_yojson () = `Assoc []

  let call
      ~space
      ~repo
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space; repo} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

