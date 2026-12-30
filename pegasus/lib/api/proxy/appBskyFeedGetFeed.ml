open Lexicons.App.Bsky.Feed.GetFeed.Main

(* for feed generators, which only have a short text and an avatar. in bytes *)
let max_record_size = 128 * 1024

let handler =
  Xrpc.handler ~auth:Authorization (fun ctx ->
      let input = Xrpc.parse_query ctx.req params_of_yojson in
      match Util.Syntax.parse_at_uri input.feed with
      | None ->
          Errors.invalid_request ("invalid feed URI " ^ input.feed)
      | Some {repo; collection; rkey; _} -> (
        match%lwt Id_resolver.Did.resolve repo with
        | Error e ->
            Errors.internal_error
              ~msg:("failed to resolve feed publisher " ^ repo ^ ": " ^ e)
              ()
        | Ok did_doc -> (
            let pds_host =
              match
                Id_resolver.Did.Document.get_service did_doc "#atproto_pds"
              with
              | Some endpoint ->
                  endpoint
              | None ->
                  Errors.invalid_request "feed publisher has no PDS endpoint"
            in
            let%lwt record =
              try%lwt
                Remote_record.fetch_up_to ~max_size:max_record_size
                  ~pds:pds_host ~did:repo ~collection ~rkey
              with e ->
                Log.err (fun log ->
                    log "failed to fetch feed generator record: %s"
                      (Printexc.to_string e) ) ;
                Errors.internal_error
                  ~msg:"failed to fetch feed generator record" ()
            in
            let feed_generator_did =
              Yojson.Safe.Util.(record |> member "did" |> to_string_option)
            in
            match feed_generator_did with
            | None ->
                Errors.invalid_request
                  "feed generator record missing 'did' field"
            | Some fg_did -> (
              match Dream.header ctx.req "atproto-proxy" with
              | Some _ ->
                  Xrpc.service_proxy ctx ~aud:fg_did
                    ~lxm:"app.bsky.feed.getFeedSkeleton"
              | None ->
                  Errors.invalid_request "missing proxy header" ) ) ) )
