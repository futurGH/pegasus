open Lexicons.Com.Atproto.Space.NotifyRepoUpdate.Main

(* everyone can have as many accounts as they want. for each network and space *)
let limit_new_writers (ctx : Xrpc.context) ~space () =
  Xrpc.consume_route_rate_limit ~name:(nsid ^ "-writers")
    ~duration_ms:Util.Time.day
    ~key:(Util.request_network ctx.req ^ " " ^ space)
    ~max_points:10_000 ~consume_points:1
  |> ignore

(* the server that [repo] is on says that something was written to it. it tries again
   later unless the answer says that there's no point in that *)
let handler =
  Common.handler ~auth:Unauthenticated ~cache_control:"no-store"
    ~rate_limits:[Common.rate_limit_by_address] (fun ctx ->
      let%lwt {space= uri; repo; repo_rev= rev; data} =
        Xrpc.parse_body ctx.req input_of_yojson
      in
      let space = Common.parse_space uri in
      let {authority; _} : Util.Space_uri.space = space in
      Common.check_did repo ;
      if not (Mist.Tid.is_valid rev) then
        Errors.invalid_request "repoRev has to be a tid" ;
      if Bytes.length data <> Lthash.digest_length then
        Errors.invalid_request
          (Printf.sprintf "data has to have %d bytes" Lthash.digest_length) ;
      (* what the space's own server writes to it doesn't come from somewhere else *)
      if repo = authority then
        Errors.invalid_request "the repo is on the same server as the space" ;
      let%lwt () =
        match%lwt Data_store.get_actor_by_identifier authority ctx.db with
        | Some _ ->
            Lwt.return_unit
        | None ->
            Space.Store.space_not_found ()
      in
      let%lwt () =
        Common.assert_sent_by ctx ~nsid ~did:repo
          ~audiences:(Common.audiences_of_authority authority)
      in
      let%lwt () =
        Space.Changes.receive space ~repo ~rev ~data ctx.db
          ~limit_new_writers:(limit_new_writers ctx ~space:uri)
      in
      Dream.empty `OK )
