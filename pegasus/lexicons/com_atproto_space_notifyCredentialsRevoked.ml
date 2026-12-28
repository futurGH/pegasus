(* generated from com.atproto.space.notifyCredentialsRevoked *)

(** Notify a repo host that space credentials have been revoked. Sent by the space host. Requires service auth, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.notifyCredentialsRevoked"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      space: string;
      credentials: string list;
    }
  [@@deriving yojson {strict= false}]

  type output = unit
  let output_of_yojson _ = Ok ()

  let call
      ~space
      ~credentials
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space; credentials} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

