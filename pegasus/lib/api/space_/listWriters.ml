open Lexicons.Com.Atproto.Space.ListWriters.Main
module Store = Space.Store

let writer_to_item ({did= repo; state; space_rev} : Store.writer) : repos_item =
  match state with
  | Written {rev= repo_rev; data} ->
      RepoWrite {repo; repo_rev; data; space_rev; prev_space_rev= None}
  | Removed ->
      RepoRemoved {repo; space_rev; prev_space_rev= None}

(* only for apps that got a credential from the space's authority, which is on this
   server. the cursor is a rev of the space, and what comes after it has changed since. an
   app can keep it for the next time, so unlike elsewhere the last page has one too *)
let handler =
  Common.handler ~auth:SpaceCredential (fun ctx ->
      let {space; limit; cursor} : params =
        Xrpc.parse_query ctx.req params_of_yojson
      in
      let space = Common.parse_space space in
      let limit = Common.parse_limit limit ~default:100 ~max:1000 in
      let cursor =
        Common.parse_cursor
          (fun rev -> if Mist.Tid.is_valid rev then Some rev else None)
          cursor
      in
      let%lwt writers =
        Common.with_repo ctx space ~repo:space.authority
          ~not_found:(fun _ -> Store.space_not_found ())
          (fun store ->
            Store.read store (fun conn ->
                match%lwt Store.get_space conn space with
                | Some (Active _) ->
                    Store.list_writers ?cursor conn space ~limit
                | Some (Deleted _) | None ->
                    Store.space_not_found () ) )
      in
      let cursor =
        Option.map
          (fun ({space_rev; _} : Store.writer) -> space_rev)
          (Mist.Util.last writers)
      in
      Common.respond
        (output_to_yojson {repos= List.map writer_to_item writers; cursor}) )
