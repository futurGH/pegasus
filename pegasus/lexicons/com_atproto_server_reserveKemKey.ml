(* generated from com.atproto.server.reserveKemKey *)

(** Reserve a KEM key, for use with account creation. Its public key is published as the account's #atproto_kem verification method, which is used to establish shared secrets for spaces. Necessary so that a DID PLC operation can be constructed before the account exists. Counterpart to com.atproto.server.reserveSigningKey. Implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.server.reserveKemKey"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      did: string option [@default None];
    }
  [@@deriving yojson {strict= false}]

  type output =
  {
    kem_key: string [@key "kemKey"];
  }
[@@deriving yojson {strict= false}]

  let call
      ?did
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({did} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

