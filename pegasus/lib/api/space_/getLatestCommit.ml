open Lexicons.Com.Atproto.Space.GetLatestCommit.Main

let handler =
  Common.handler ~auth:SpaceRead (fun ctx ->
      let {space; repo} : params = Xrpc.parse_query ctx.req params_of_yojson in
      let space = Common.parse_space space in
      let%lwt store = Common.open_repo ctx space ~repo in
      let%lwt mac = Macs.prepare ctx Commit ~repo in
      match%lwt
        Space.Store.read store (fun conn -> Space.Store.get_repo conn space)
      with
      | Some state ->
          let commit = Macs.commit_of_repo space ~repo state in
          Common.respond
            ~headers:(Macs.commit_headers mac commit)
            (output_to_yojson {commit= Macs.view_commit commit})
      | None ->
          Common.repo_not_found repo )
