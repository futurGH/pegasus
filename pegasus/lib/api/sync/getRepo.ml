open Lexicons.Com.Atproto.Sync.GetRepo.Main

let handler =
  Xrpc.handler (fun ctx ->
      let {did; _} = Xrpc.parse_query ctx.req params_of_yojson in
      let%lwt repo, close = Repository.open_for_export did in
      Car_response.respond ~did ~close (fun () ->
          Lwt.return (Repository.export repo) ) )
