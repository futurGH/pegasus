(* generated from com.atproto.space.authorizeSpaceSync *)

type notify =
  {
    endpoint: string;
    token: string;
  }
[@@deriving yojson {strict= false}]

(** Authorize syncing a space, returning a new credential for reading data across it and the space's current revision, and optionally registering for notifications of updates to it. Depending on the space's policy, a delegation token and/or client attestation may be required. Implemented by the space host. *)
module Main = struct
  let nsid = "com.atproto.space.authorizeSpaceSync"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      space: string;
      credential_key: string [@key "credentialKey"];
      delegation_token: string option [@key "delegationToken"] [@default None];
      client_attestation: string option [@key "clientAttestation"] [@default None];
      notify: notify option [@default None];
    }
  [@@deriving yojson {strict= false}]

  type output =
  {
    credential: string;
    space_rev: string option [@key "spaceRev"] [@default None];
  }
[@@deriving yojson {strict= false}]

  let call
      ~space
      ~credential_key
      ?delegation_token
      ?client_attestation
      ?notify
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space; credential_key; delegation_token; client_attestation; notify} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

