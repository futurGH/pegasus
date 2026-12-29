open Lexicons.Com.Atproto.Space.GetLatestCommit.Main

let handler =
  Common.read_handler (fun ctx ->
      let {space; repo} : params = Xrpc.parse_query ctx.req params_of_yojson in
      let space = Common.parse_space space in
      let mac = Macs.parse_request ctx Commit in
      Common.with_repo ctx space ~repo (fun store ->
          match%lwt
            Space.Store.read store (fun conn -> Space.Store.get_repo conn space)
          with
          | Some state ->
              let%lwt mac = Macs.prepare ctx mac ~repo in
              let commit = Macs.commit_of_repo space ~repo state in
              Common.respond
                ~headers:(Macs.commit_headers mac commit)
                (output_to_yojson {commit= Macs.view_commit commit})
          | None ->
              Common.repo_not_found repo ) )
