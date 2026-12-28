(* generated from com.atproto.space.deleteRecord *)

(** Delete a record from a space repo, or ensure it doesn't exist. Requires auth, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.deleteRecord"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      space: string;
      repo: string;
      collection: string;
      rkey: string;
    }
  [@@deriving yojson {strict= false}]

  type output = unit
let output_of_yojson _ = Ok ()
let output_to_yojson () = `Assoc []

  let call
      ~space
      ~repo
      ~collection
      ~rkey
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space; repo; collection; rkey} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

