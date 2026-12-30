open Lexicons.Com.Atproto.Sync.GetRepo.Main

let handler =
  Xrpc.handler (fun ctx ->
      let {did; _} = Xrpc.parse_query ctx.req params_of_yojson in
      let ip = Util.request_ip ctx.req in
      Car_response.respond ~did ~load:Repository.open_for_export (fun repo ->
          Lwt.return (Repository.export repo ~ip) ) )
