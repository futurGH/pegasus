(* generated from com.atproto.space.confirmRegistration *)

(** Confirm a new notification registration. Called by the space host on an endpoint passed to authorizeSpaceSync, before registering it. The syncing service checks that it issued the token for the space, and echoes back the challenge. *)
module Main = struct
  let nsid = "com.atproto.space.confirmRegistration"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      space: string;
      token: string;
      challenge: string;
    }
  [@@deriving yojson {strict= false}]

  type output =
  {
    challenge: string;
  }
[@@deriving yojson {strict= false}]

  let call
      ~space
      ~token
      ~challenge
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space; token; challenge} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

