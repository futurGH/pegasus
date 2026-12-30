open Lexicons.Com.Atproto.Sync.GetRecord.Main

let handler =
  Xrpc.handler (fun ctx ->
      let {did; collection; rkey} = Xrpc.parse_query ctx.req params_of_yojson in
      let ip = Util.request_ip ctx.req in
      Car_response.respond ~did ~load:Repository.load_for_reading (fun repo ->
          Repository.prove_record repo ~ip (collection ^ "/" ^ rkey) ) )
