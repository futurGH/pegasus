(* generated from com.atproto.space.notifyRepoUpdate *)

(** Notify the space host that a space repo has been updated. Sent by repo hosts, with service auth. *)
module Main = struct
  let nsid = "com.atproto.space.notifyRepoUpdate"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      space: string;
      repo: string;
      repo_rev: string [@key "repoRev"];
      data: Hermes.lex_bytes;
    }
  [@@deriving yojson {strict= false}]

  type output = unit
  let output_of_yojson _ = Ok ()

  let call
      ~space
      ~repo
      ~repo_rev
      ~data
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space; repo; repo_rev; data} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

