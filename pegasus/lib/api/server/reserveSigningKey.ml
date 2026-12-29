open Lexicons.Com.Atproto.Server.ReserveSigningKey.Main

(* anyone can reserve keys, and they're kept until they're used *)
let rate_limits =
  [ Xrpc.Route
      { duration_ms= 5 * Util.Time.minute
      ; points= 100
      ; calc_key= None
      ; calc_points= None } ]

(* returns the public key, as a did:key. the did is optional in the lexicon, but
   without one, the account would be created with another key *)
let reserve_key ~purpose ~did db =
  match did with
  | None ->
      Errors.invalid_request "did is required"
  | Some did when not (User_store.is_supported_did did) ->
      Errors.invalid_request "invalid did"
  | Some did -> (
    match%lwt Data_store.reserve_key ~purpose ~did db with
    | Some private_key ->
        Lwt.return (Plc.did_key_of_multikey private_key)
    | None ->
        Errors.invalid_request
          "an account with that did already exists, and has no KEM key" )

let handler =
  Xrpc.handler ~rate_limits (fun {req; db; _} ->
      let%lwt {did} = Xrpc.parse_body req input_of_yojson in
      let%lwt signing_key = reserve_key ~purpose:Signing ~did db in
      output_to_yojson {signing_key} |> Yojson.Safe.to_string |> Dream.json )
