open Lexicons.Com.Atproto.Sync.GetRecord.Main

let handler =
  Xrpc.handler (fun ctx ->
      let {did; collection; rkey} = Xrpc.parse_query ctx.req params_of_yojson in
      let%lwt car, close =
        Repository.prove_record did (collection ^ "/" ^ rkey)
      in
      Car_response.respond ~did ~close (fun () -> Lwt.return car) )
