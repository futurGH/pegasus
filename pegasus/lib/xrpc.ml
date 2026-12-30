open Cohttp_lwt

type init = Auth.Verifiers.ctx

type context = {req: Dream.request; db: Data_store.t; auth: Auth.credentials}

type handler = context -> Dream.response Lwt.t

type rate_limit_rule =
  | Shared of
      { name: string
      ; calc_key: (context -> string option) option
      ; calc_points: (context -> int) option }
  | Route of
      { duration_ms: int
      ; points: int
      ; calc_key: (context -> string option) option
      ; calc_points: (context -> int) option }

let default_calc_key (ctx : context) = Some (Util.request_network ctx.req)

let default_calc_points (_ctx : context) = 1

let consume_shared_rate_limit ~name ~key ~points =
  match Rate_limiter.Shared.get name with
  | Some limiter -> (
    match Rate_limiter.consume limiter ~key ~points with
    | Rate_limiter.Exceeded status ->
        raise (Rate_limiter.Rate_limit_exceeded status)
    | result ->
        result )
  | None ->
      failwith (Printf.sprintf "shared rate limiter %s not found" name)

let consume_route_rate_limit ~name ~duration_ms ~key ~max_points ~consume_points
    =
  let limiter =
    Rate_limiter.Route.get_or_create ~name ~duration_ms ~points:max_points
  in
  match Rate_limiter.consume limiter ~key ~points:consume_points with
  | Rate_limiter.Exceeded status ->
      raise (Rate_limiter.Rate_limit_exceeded status)
  | result ->
      result

let apply_rate_limits ~nsid (rules : rate_limit_rule list) (ctx : context) =
  let results =
    List.mapi
      (fun i rule ->
        match rule with
        | Shared {name; calc_key; calc_points} -> (
            let calc_key = Option.value calc_key ~default:default_calc_key in
            let calc_points =
              Option.value calc_points ~default:default_calc_points
            in
            match calc_key ctx with
            | None ->
                Rate_limiter.Skipped
            | Some key ->
                let points = calc_points ctx in
                consume_shared_rate_limit ~name ~key ~points )
        | Route {duration_ms; points= max_points; calc_key; calc_points} -> (
            let calc_key = Option.value calc_key ~default:default_calc_key in
            let calc_points =
              Option.value calc_points ~default:default_calc_points
            in
            let name = Printf.sprintf "%s-%d" nsid i in
            match calc_key ctx with
            | None ->
                Rate_limiter.Skipped
            | Some key ->
                let consume_points = calc_points ctx in
                consume_route_rate_limit ~name ~duration_ms ~key ~max_points
                  ~consume_points ) )
      rules
  in
  match Rate_limiter.get_tightest_limit results with
  | Some (Rate_limiter.Exceeded status) ->
      raise (Rate_limiter.Rate_limit_exceeded status)
  | _ ->
      ()

let rate_limit_response (status : Rate_limiter.status) =
  let reset_at =
    ((Unix.gettimeofday () *. 1000.0) +. Float.of_int status.ms_before_next)
    /. 1000.0
  in
  let retry_after = Int.max 1 ((status.ms_before_next + 999) / 1000) in
  let headers =
    [ ("RateLimit-Limit", Int.to_string status.limit)
    ; ("RateLimit-Reset", Int.to_string (Float.to_int reset_at))
    ; ("RateLimit-Remaining", Int.to_string status.remaining_points)
    ; ( "RateLimit-Policy"
      , Printf.sprintf "%d;w=%d" status.limit (status.duration_ms / 1000) )
    ; ("Retry-After", Int.to_string retry_after) ]
  in
  Dream.json ~status:`Too_Many_Requests ~headers
    {|{"error":"RateLimitExceeded","message":"Rate limit exceeded"}|}

let extract_nsid req = (Dream.path [@warning "-3"]) req |> List.rev |> List.hd

let add_dpop_nonce_if_needed res =
  let () =
    match Dream.header res "DPoP-Nonce" with
    | Some _ ->
        ()
    | None ->
        Dream.set_header res "DPoP-Nonce" (Oauth.Dpop.next_nonce ())
  in
  let () =
    let to_expose =
      (* see comments on Dpop____Error in errors.ml *)
      if Dream.status res = `Unauthorized then "DPoP-Nonce, WWW-Authenticate"
      else if Dream.status res = `Bad_Request then "DPoP-Nonce"
      else ""
    in
    match Dream.header res "Access-Control-Expose-Headers" with
    | Some header
      when to_expose = "" || Util.str_contains ~affix:"DPoP-Nonce" header ->
        ()
    | Some header ->
        Dream.set_header res "Access-Control-Expose-Headers"
          (header ^ ", " ^ to_expose)
    | _ ->
        Dream.set_header res "Access-Control-Expose-Headers" to_expose
  in
  res

(* [allow_deactivated] is for what an account needs to be moved, see Auth. [is_passed_on]
   is for methods that are passed on to another appview if the request says so. what's
   there has nothing to do with moving *)
let handler ?(auth : Auth.Verifiers.t = Any) ?(allow_deactivated = false)
    ?(is_passed_on = false) ?(rate_limits : rate_limit_rule list = [])
    (hdlr : handler) (init : init) =
  let open Errors in
  try
    let auth =
      Auth.Verifiers.of_t auth
        ~allow_deactivated:
          ( allow_deactivated
          && not (is_passed_on && Auth.is_for_other_appview init.req) )
    in
    try%lwt
      match%lwt auth init with
      | Ok creds -> (
          let ctx = {req= init.req; db= init.db; auth= creds} in
          try
            let nsid = extract_nsid init.req in
            apply_rate_limits ~nsid rate_limits ctx ;
            try%lwt hdlr ctx with
            | Rate_limiter.Rate_limit_exceeded status ->
                (* from a limit that depends on what's in the request *)
                rate_limit_response status
            | e ->
                if not (is_xrpc_error e) then log_exn e ;
                exn_to_response e
          with Rate_limiter.Rate_limit_exceeded status ->
            rate_limit_response status )
      | Error e ->
          let%lwt res = exn_to_response e in
          Lwt.return
            ( match e with
            | DpopAuthError _ | DpopResourceError _ ->
                add_dpop_nonce_if_needed res
            | _ ->
                res )
    with
    | Redirect r ->
        Dream.redirect init.req r
    | Rate_limiter.Rate_limit_exceeded status ->
        rate_limit_response status
    | (DpopAuthError _ | DpopResourceError _) as e ->
        let%lwt res = exn_to_response e in
        Lwt.return (add_dpop_nonce_if_needed res)
    | e ->
        if not (is_xrpc_error e) then log_exn e ;
        exn_to_response e
  with Redirect r -> Dream.redirect init.req r

let parse_query (req : Dream.request)
    (of_yojson : Yojson.Safe.t -> ('a, string) result) : 'a =
  try
    let queries = Dream.all_queries req in
    (* group repeated keys into JSON arrays, single keys stay as strings *)
    let tbl = Hashtbl.create 16 in
    let order = ref [] in
    List.iter
      (fun (k, v) ->
        if not (Hashtbl.mem tbl k) then order := k :: !order ;
        let prev = try Hashtbl.find tbl k with Not_found -> [] in
        Hashtbl.replace tbl k (prev @ [v]) )
      queries ;
    let query_json =
      `Assoc
        (List.rev_map
           (fun k ->
             let vs = Hashtbl.find tbl k in
             let v =
               match vs with
               | [v] ->
                   `String v
               | vs ->
                   `List (List.map (fun v -> `String v) vs)
             in
             (k, v) )
           !order )
    in
    match query_json |> of_yojson with
    | Error e ->
        Log.debug (fun log -> log "error parsing query: %s" e) ;
        Errors.internal_error ()
    | Ok query ->
        query
  with _ -> Errors.invalid_request "invalid query string"

(* for requests with records or preferences. records can be up to 1 MB, and take up
   more space as json *)
let max_json_size = 5 * 1024 * 1024

let allow_large_json req = Util.Http.allow_body req ~max_size:max_json_size

let read_body (req : Dream.request)
    (of_yojson : Yojson.Safe.t -> ('a, string) result) : 'a Lwt.t =
  try%lwt
    let%lwt body_assoc =
      match Dream.header req "content-type" with
      | None ->
          Lwt.return (`Assoc [])
      | Some content_type -> (
        match String.split_on_char ';' content_type with
        | "application/x-www-form-urlencoded" :: _ -> (
          match%lwt Dream.form ~csrf:false req with
          | `Ok form ->
              Lwt.return
                (`Assoc
                   (List.map
                      (fun (k, v) ->
                        (k, try Json_input.of_string v with _ -> `String v) )
                      form ) )
          | _ ->
              Errors.internal_error () )
        | "application/json" :: _ ->
            let%lwt body = Dream.body req in
            Lwt.return @@ Json_input.of_string body
        | _ ->
            Lwt.return (`Assoc []) )
    in
    (* what's in a space, and who can read it, is only for those who can *)
    let is_about_space =
      List.exists
        (fun prefix -> String.starts_with ~prefix (extract_nsid req))
        ["com.atproto.space."; "com.atproto.memberspace."]
    in
    if not is_about_space then
      Log.debug (fun l -> l "body: %s" (Yojson.Safe.to_string body_assoc)) ;
    match of_yojson body_assoc with
    | Error e ->
        Log.debug (fun log -> log "error parsing body: %s" e) ;
        Errors.internal_error ()
    | Ok body ->
        Lwt.return body
  with
  | Errors.PayloadTooLargeError as e ->
      Lwt.reraise e
  | Json_input.Too_deep _ ->
      Errors.invalid_request "request body is nested too deeply"
  | _ ->
      Errors.invalid_request "invalid request body"

let parse_body req of_yojson =
  let%lwt body = read_body req of_yojson in
  let%lwt () = Auth.assert_sender_unchanged req in
  Lwt.return body

let parse_proxy_header req =
  match Dream.header req "atproto-proxy" with
  | Some header -> (
    match String.split_on_char '#' header with
    | [did; typ] ->
        Some (did, typ)
    | _ ->
        None )
  | None ->
      None

type service_proxy_target =
  { did: string
  ; service_did: string
  ; fragment: string
  ; token_aud: string
  ; token_lxm: string }

let prepare_service_proxy ?lxm ?aud (ctx : context) =
  let did = Auth.get_authed_did_exn ctx.auth in
  let nsid = (Dream.path [@warning "-3"]) ctx.req |> List.rev |> List.hd in
  if not (Util.Syntax.is_nsid nsid) then
    Errors.invalid_request ("invalid nsid " ^ nsid) ;
  if Auth.is_protected_method nsid then
    Errors.invalid_request ("cannot proxy protected method " ^ nsid) ;
  let service_did, service_type =
    match parse_proxy_header ctx.req with
    | Some (did, typ) ->
        (did, typ)
    | None ->
        Errors.invalid_request "invalid proxy header"
  in
  let fragment = "#" ^ service_type in
  let token_lxm = Option.value lxm ~default:nsid in
  (* Both RPC permissions belong to the proxy destination. The delegated
     credential may have a different audience, as with custom feeds. *)
  let rpc_aud = service_did ^ fragment in
  Auth.assert_rpc_scope ctx.auth ~aud:rpc_aud ~lxm:nsid ;
  if token_lxm <> nsid then
    Auth.assert_rpc_scope ctx.auth ~aud:rpc_aud ~lxm:token_lxm ;
  { did
  ; service_did
  ; fragment
  ; token_aud= Option.value aud ~default:service_did
  ; token_lxm }

(* where to send a proxied request, given the service's endpoint *)
let service_proxy_uri ~endpoint ~path ~query =
  let uri = Uri.of_string endpoint in
  match (Uri.scheme uri, Uri.host uri) with
  | Some (("http" | "https") as scheme), Some host ->
      Uri.make ~scheme ~host ?port:(Uri.port uri) ~path ~query ()
  | _ ->
      Errors.invalid_request ("failed to parse service URL " ^ endpoint)

(* the headers of a service's response that are for the client. others are about
   the connection to the service, or would apply to this server *)
let forwarded_headers response =
  let content_length =
    match Cohttp.Response.encoding response with
    | Fixed length when Int64.compare length 0L >= 0 ->
        [("content-length", Int64.to_string length)]
    | _ ->
        []
  in
  content_length
  @ List.filter_map
      (fun name ->
        Cohttp.Header.get_multi_concat (Cohttp.Response.headers response) name
        |> Option.map (fun value -> (name, value)) )
      [ "content-type"
      ; "content-encoding"
      ; "content-language"
      ; "atproto-repo-rev"
      ; "atproto-content-labelers"
      ; "retry-after" ]

(* in seconds, for receiving a request's body, and then for getting a response *)
let proxy_timeout = ref 30.0

(* a time limit doesn't stop [Dream.body], which can still return after it has
   passed. if the client has left by then, what it returns is incomplete, so
   nothing that uses the body can be under the same limit *)
let proxied_body req =
  (* these can also be files, for services that take uploads *)
  Util.Http.allow_body req ~max_size:(max Env.blob_upload_limit max_json_size) ;
  let%lwt body =
    try%lwt
      Lwt_unix.with_timeout !proxy_timeout (fun () ->
          Lwt.map Bytes.unsafe_to_string (Util.Http.large_body req) )
    with Lwt_unix.Timeout ->
      Errors.internal_error ~msg:"timed out waiting for the request body" ()
  in
  let%lwt () = Auth.assert_sender_unchanged req in
  Lwt.return body

let service_proxy ?lxm ?aud (ctx : context) =
  let {did; service_did; fragment; token_aud; token_lxm} =
    prepare_service_proxy ?lxm ?aud ctx
  in
  match%lwt Id_resolver.Did.resolve service_did with
  | Ok did_doc ->
      let uri =
        match Id_resolver.Did.Document.get_service did_doc fragment with
        | Some endpoint ->
            let path, _ = Dream.split_target (Dream.target ctx.req) in
            let query = Util.Http.copy_query ctx.req in
            service_proxy_uri ~endpoint ~path ~query
        | None ->
            Errors.invalid_request
              ("failed to resolve destination service for " ^ fragment)
      in
      let%lwt signing_multikey =
        match%lwt Data_store.get_actor_by_identifier did ctx.db with
        | Some {signing_key; _} ->
            Lwt.return signing_key
        | None ->
            Errors.internal_error ~msg:"user not found" ()
      in
      let signing_key = Kleidos.parse_multikey_str signing_multikey in
      let jwt =
        Jwt.generate_service_jwt ~did ~aud:token_aud ~lxm:token_lxm ~signing_key
      in
      let headers =
        Util.Http.make_headers
          [ ("accept-language", Dream.header ctx.req "accept-language")
          ; ("content-type", Dream.header ctx.req "content-type")
          ; ( "atproto-accept-labelers"
            , Dream.header ctx.req "atproto-accept-labelers" )
          ; ("authorization", Some ("Bearer " ^ jwt)) ]
      in
      let%lwt {response= res; body; close} =
        try%lwt
          let%lwt send =
            match Dream.method_ ctx.req with
            | `GET ->
                Lwt.return (fun () ->
                    Util.Http.get uri ~headers ~public_only:true
                      ~idle_timeout:30 )
            | `POST ->
                let%lwt req_body = proxied_body ctx.req in
                Lwt.return (fun () ->
                    Util.Http.post uri ~headers ~public_only:true
                      ~idle_timeout:30 ~body:(Body.of_string req_body) )
            | _ ->
                Errors.invalid_request "unsupported method"
          in
          Lwt_unix.with_timeout !proxy_timeout send
        with
        | Lwt_unix.Timeout ->
            Errors.internal_error ~msg:"proxy request timed out" ()
        | Util.Http.Forbidden_destination msg ->
            Errors.invalid_request ("cannot proxy to service: " ^ msg)
      in
      if res.status <> `OK then
        Log.err (fun log ->
            log "error when proxying to %s: %s" (Uri.to_string uri)
              (Http.Status.to_string res.status) ) ;
      Util.Http.stream
        ~status:(Dream.int_to_status (Http.Status.to_int res.status))
        ~headers:(forwarded_headers res)
        (fun stream ->
          let chunks = Body.to_stream body in
          (* how long the client may take to make room for the next chunk *)
          let write_timeout = 120. in
          let rec forward () =
            match%lwt Lwt_stream.get chunks with
            | None ->
                Lwt.return_unit
            | Some chunk ->
                let%lwt () =
                  Lwt_unix.with_timeout write_timeout (fun () ->
                      let%lwt () = Dream.write stream chunk in
                      Dream.flush stream )
                in
                (* lets everyone else have a turn when chunks keep arriving *)
                let%lwt () = Lwt.pause () in
                forward ()
          in
          Lwt.finalize forward close )
  | Error e ->
      Log.err (fun log -> log "error when resolving destination service: %s" e) ;
      Errors.internal_error ~msg:"failed to resolve destination service" ()

let service_proxy_handler db req =
  match Dream.header req "atproto-proxy" with
  | Some _ ->
      handler ~auth:Authorization service_proxy {req; db}
  | None ->
      Dream.empty `Not_Found

let dpop_middleware inner_handler req =
  let%lwt res = inner_handler req in
  let dpop, www_auth =
    (Dream.header req "DPoP", Dream.header res "WWW-Authenticate")
  in
  if
    Option.is_some dpop
    || Option.is_some www_auth
       && Option.get www_auth |> Util.str_contains ~affix:"DPoP"
  then Lwt.return @@ add_dpop_nonce_if_needed res
  else Lwt.return res

let cors_middleware inner_handler req =
  let%lwt res = inner_handler req in
  let origin = Dream.header req "Origin" in
  Dream.set_header res "Access-Control-Allow-Origin"
    (Option.value origin ~default:"*") ;
  Dream.set_header res "Access-Control-Allow-Methods"
    "GET, POST, PUT, DELETE, OPTIONS" ;
  Dream.set_header res "Access-Control-Allow-Headers" "*" ;
  Dream.set_header res "Access-Control-Max-Age" "86400" ;
  Lwt.return res

let is_under_xrpc path = String.starts_with ~prefix:"/xrpc/" path

(* the pages of this server are only shown in a window of their own, like the ones of
   the reference implementation. added to what a page has set itself, not instead *)
let page_headers_middleware inner_handler req =
  let%lwt res = inner_handler req in
  let path, _ = Dream.split_target (Dream.target req) in
  if not (is_under_xrpc path) then (
    Dream.set_header res "X-Frame-Options" "DENY" ;
    Dream.add_header res "Content-Security-Policy" "frame-ancestors 'none'" ) ;
  Lwt.return res

(* apps send what they want to do to /xrpc, with a token. everything else belongs to
   the pages of this server, and only works from there *)
let own_pages_middleware inner_handler req =
  let path, _ = Dream.split_target (Dream.target req) in
  let is_for_apps =
    is_under_xrpc path || path = "/oauth/par" || path = "/oauth/token"
  in
  match Dream.method_ req with
  | `GET | `HEAD | `OPTIONS ->
      inner_handler req
  | _ when is_for_apps || not (Util.Http.is_from_another_site req) ->
      inner_handler req
  | _ ->
      Dream.json ~status:`Forbidden
      @@ Yojson.Safe.to_string
      @@ `Assoc
           [ ("error", `String "Forbidden")
           ; ( "message"
             , `String
                 (Printf.sprintf "this can only be done on %s" Env.host_endpoint)
             ) ]

let resolve_repo_did ctx repo =
  match%lwt Data_store.get_actor_by_identifier repo ctx.db with
  | Some {did; _} ->
      Lwt.return did
  | None ->
      Errors.invalid_request "target repository not found"

let resolve_repo_did_authed ctx repo =
  let%lwt input_did = resolve_repo_did ctx repo in
  let did =
    match ctx.auth with
    | (Access {did} | OAuth {did; _}) when did = input_did ->
        did
    | Admin ->
        input_did
    | _ ->
        Errors.auth_required "authentication does not match target repository"
  in
  Lwt.return did
