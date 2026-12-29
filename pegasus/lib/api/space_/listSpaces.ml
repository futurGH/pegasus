open Lexicons.Com.Atproto.Space.ListSpaces
open Main

let handler =
  Common.handler ~allow_deactivated:true (fun ctx ->
      let {space_did; space_type; limit; cursor} =
        Xrpc.parse_query ctx.req params_of_yojson
      in
      let did = Auth.get_authed_did_exn ctx.auth in
      let limit = Common.parse_limit limit ~default:50 ~max:100 in
      let check is_valid name =
        Option.iter (fun value ->
            if not (is_valid value) then
              Errors.invalid_request ("invalid " ^ name) )
      in
      check Util.Syntax.is_did "spaceDid" space_did ;
      check Util.Syntax.is_nsid "spaceType" space_type ;
      (* an app needs access to everything that it asks for *)
      Auth.assert_space_scope ctx.auth
        { space_type= Option.value space_type ~default:"*"
        ; authority= Option.value space_did ~default:"*"
        ; skey= "*"
        ; op= ReadOwnRepo } ;
      let cursor =
        Common.parse_cursor
          (fun uri ->
            Option.map (Fun.const uri) (Util.Space_uri.parse_space uri) )
          cursor
      in
      let%lwt store = User_store.connect did in
      let%lwt spaces =
        Space.Store.read store (fun conn ->
            Space.Store.list_spaces ?authority:space_did ?space_type ?cursor
              conn ~limit )
      in
      let cursor =
        if List.length spaces < limit then None
        else
          Option.map
            (fun ({uri; _} : Space.Store.listed_space) -> uri)
            (Mist.Util.last spaces)
      in
      let view ({uri; repo; space_rev} : Space.Store.listed_space) : space_view
          =
        { space= uri
        ; repo_rev= Option.map (fun ({rev; _} : Space.Store.repo) -> rev) repo
        ; data=
            Option.map
              (fun ({hash; _} : Space.Store.repo) -> Lthash.digest hash)
              repo
        ; space_rev }
      in
      Common.respond (output_to_yojson {cursor; spaces= List.map view spaces}) )
