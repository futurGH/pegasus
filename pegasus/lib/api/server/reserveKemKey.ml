open Lexicons.Com.Atproto.Server.ReserveKemKey.Main

let handler =
  Xrpc.handler ~rate_limits:ReserveSigningKey.rate_limits (fun {req; db; _} ->
      let%lwt {did} = Xrpc.parse_body req input_of_yojson in
      let%lwt kem_key = ReserveSigningKey.reserve_key ~purpose:Kem ~did db in
      output_to_yojson {kem_key} |> Yojson.Safe.to_string |> Dream.json )
