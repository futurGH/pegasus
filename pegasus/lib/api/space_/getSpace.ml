open Lexicons.Com.Atproto.Space.GetSpace.Main

let handler =
  Common.handler ~allow_deactivated:true (fun ctx ->
      let {space= uri} : params = Xrpc.parse_query ctx.req params_of_yojson in
      let space = Common.parse_space uri in
      let did = Common.assert_authority ctx space ReadOwnRepo in
      let%lwt store = User_store.connect did in
      match%lwt
        Space.Store.read store (fun conn -> Space.Store.get_space conn space)
      with
      | Some (Active {policy; _}) ->
          Common.respond (`Assoc [("space", `String uri); ("policy", policy)])
      | Some (Deleted _) | None ->
          Space.Store.space_not_found () )
