exception Forbidden_destination of string

exception Response_too_large = Hermes.Http_backend.Response_too_large

let () =
  Printexc.register_printer (function
    | Forbidden_destination reason ->
        Some ("request refused: " ^ reason)
    | _ ->
        None )

let non_public_v4 =
  List.map Ipaddr.V4.Prefix.of_string_exn
    [ "0.0.0.0/8"
    ; "10.0.0.0/8"
    ; "100.64.0.0/10"
    ; "127.0.0.0/8"
    ; "169.254.0.0/16"
    ; "172.16.0.0/12"
    ; "192.0.0.0/24"
    ; "192.0.2.0/24"
    ; "192.88.99.0/24"
    ; "192.168.0.0/16"
    ; "198.18.0.0/15"
    ; "198.51.100.0/24"
    ; "203.0.113.0/24"
    ; "224.0.0.0/3" ]

let global_unicast_v6 = Ipaddr.V6.Prefix.of_string_exn "2000::/3"

(* protocol assignments (incl. teredo), documentation, 6to4 *)
let non_public_v6 =
  List.map Ipaddr.V6.Prefix.of_string_exn
    ["2001::/23"; "2001:db8::/32"; "2002::/16"; "3fff::/20"]

(* how ipv6-only networks reach ipv4 hosts; ends with the ipv4 address *)
let nat64 = Ipaddr.V6.Prefix.of_string_exn "64:ff9b::/96"

let is_public_v4 addr =
  not (List.exists (fun p -> Ipaddr.V4.Prefix.mem addr p) non_public_v4)

let is_public_address = function
  | Ipaddr.V4 addr ->
      is_public_v4 addr
  | Ipaddr.V6 addr -> (
    match Ipaddr.v4_of_v6 addr with
    | Some v4 ->
        is_public_v4 v4
    | None when Ipaddr.V6.Prefix.mem addr nat64 ->
        let octets = Ipaddr.V6.to_octets addr in
        is_public_v4 (Ipaddr.V4.of_octets_exn (String.sub octets 12 4))
    | None ->
        Ipaddr.V6.Prefix.mem addr global_unicast_v6
        && not
             (List.exists (fun p -> Ipaddr.V6.Prefix.mem addr p) non_public_v6)
    )

(* the address checked here is the one connected to, so a hostname can't pass
   the check and then resolve to something else *)
let public_resolver (service : Resolver_lwt.svc) uri =
  let origin = Uri.to_string (Uri.with_uri ~path:None ~query:None uri) in
  let forbid reason =
    let reason = origin ^ " " ^ reason in
    let%lwt () =
      Logs_lwt.warn (fun m ->
          m
            "refused a request because %s. to allow http and private addresses \
             during local development, set PDS_DISABLE_SSRF_PROTECTION=true"
            reason )
    in
    Lwt.fail (Forbidden_destination reason)
  in
  if not service.tls then forbid "does not use https"
  else
    match%lwt Resolver_lwt_unix.system_resolver service uri with
    | `TCP (addr, _) as endp ->
        if is_public_address addr then Lwt.return endp
        else forbid "is not at a public address"
    | _ ->
        Lwt.fail (Forbidden_destination (origin ^ " could not be resolved"))

let public_ctx =
  lazy
    (Cohttp_lwt_unix.Net.init
       ~resolver:
         (Resolver_lwt.init ~service:Resolver_lwt_unix.static_service
            ~rewrites:[("", public_resolver)]
            () )
       () )

(* for requests to hosts chosen by users: requires https and a public address,
   including for any redirects *)
let ctx_for ~public_only =
  if public_only && not Env.disable_ssrf_protection then
    Some (Lazy.force public_ctx)
  else None

let user_agent = "pegasus (" ^ Env.host_endpoint ^ ")"

let is_redirect response =
  match Http.Response.status response with
  | `Moved_permanently | `Permanent_redirect | `Found | `Temporary_redirect ->
      true
  | _ ->
      false

(* [send] makes a request to a uri, and returns its response along with anything
   else to be returned for the last one *)
let rec follow_redirects ?(max_redirects = 5) send uri =
  let%lwt response, result = send uri in
  if not (is_redirect response) then Lwt.return result
  else if max_redirects <= 0 then failwith "too many redirects"
  else
    match Http.Header.get (Http.Response.headers response) "location" with
    | None ->
        failwith "redirection without Location header"
    | Some location ->
        let%lwt () =
          match Http.Response.status response with
          | `Moved_permanently | `Permanent_redirect ->
              Logs_lwt.warn (fun m ->
                  m "Permanent redirection from %s to %s" (Uri.to_string uri)
                    location )
          | _ ->
              Lwt.return_unit
        in
        Uri.resolve "https" uri (Uri.of_string location)
        |> follow_redirects ~max_redirects:(max_redirects - 1) send

type exchange = Hermes.Http_backend.exchange =
  {response: Http.Response.t; body: Cohttp_lwt.Body.t; close: unit -> unit Lwt.t}

(* the response's body is read as it arrives, without a limit on its size; see
   [Hermes.Http_backend.start] *)
let start ?(public_only = false) ?idle_timeout ?max_size ?body ~headers meth uri
    =
  let headers = Http.Header.add_unless_exists headers "User-Agent" user_agent in
  Hermes.Http_backend.start ?ctx:(ctx_for ~public_only) ?idle_timeout ?max_size
    ?body ~headers meth uri

let get ?public_only ?idle_timeout ?(headers = Http.Header.init ()) uri =
  let send uri =
    let%lwt exchange = start ?public_only ?idle_timeout ~headers `GET uri in
    let%lwt () =
      if is_redirect exchange.response then exchange.close ()
      else Lwt.return_unit
    in
    Lwt.return (exchange.response, exchange)
  in
  follow_redirects send uri

let post ?public_only ?idle_timeout ~headers ~body uri =
  start ?public_only ?idle_timeout ~body ~headers `POST uri

(* the whole response, which can be up to [max_size] bytes including its headers *)
let request_whole ~public_only ~max_size ?body ~headers meth uri =
  let%lwt {response; body; close} =
    start ~public_only ~max_size ?body ~headers meth uri
  in
  Lwt.finalize
    (fun () ->
      let%lwt body = Cohttp_lwt.Body.to_string body in
      Lwt.return (response, body) )
    close

(* for small documents from hosts we don't control; [timeout] covers everything
   from connecting to reading the end of the response, including redirects.
   posts [body] if there is one, which isn't redirected *)
let fetch_response ?(timeout = 10.0) ?(max_size = 512 * 1024)
    ?(public_only = false) ?(headers = Http.Header.init ()) ?body uri =
  let send uri =
    let meth = if body = None then `GET else `POST in
    let%lwt response, body =
      request_whole ~public_only ~max_size ?body ~headers meth uri
    in
    Lwt.return (response, (response, body))
  in
  Lwt_unix.with_timeout timeout (fun () ->
      if body = None then follow_redirects send uri else Lwt.map snd (send uri) )

let fetch ?timeout ?max_size ?public_only ?headers ?body uri =
  let%lwt response, body =
    fetch_response ?timeout ?max_size ?public_only ?headers ?body uri
  in
  Lwt.return (Http.Response.status response, body)

(* xrpc client for services chosen by users; records can be up to 1 MB, and take
   up more space as json *)
module Public_xrpc = Hermes.Client.Make (struct
  let request ?body ~headers meth uri =
    let%lwt response, body =
      request_whole ~public_only:true
        ~max_size:(5 * 1024 * 1024)
        ?body ~headers meth uri
    in
    Lwt.return (response, Cohttp_lwt.Body.of_string body)

  let get ~headers uri = request ~headers `GET uri

  let post ~headers ~body uri = request ~body ~headers `POST uri
end)

let copy_query req = Dream.all_queries req |> List.map (fun (k, v) -> (k, [v]))

let make_headers headers =
  List.fold_left
    (fun headers (k, v) ->
      match v with
      | Some value ->
          Http.Header.add headers k value
      | None ->
          headers )
    (Http.Header.init ()) headers

exception Client_gone

(* like [Dream.stream], for responses that can take a while to send. dream
   doesn't tell the handler when the client disconnects, it would wait for its
   next write forever and never clean up. here that write fails instead *)
let stream ?status ?headers handler =
  let open Dream_pure in
  let%lwt res =
    Dream.stream ?status ?headers (fun stream ->
        try%lwt handler stream with Client_gone -> Lwt.return_unit )
  in
  let body = Message.client_stream res in
  let read ~data ~flush ~ping ~pong ~close ~exn =
    Stream.read body ~flush ~ping ~pong ~close ~exn
      ~data:(fun buffer offset length binary fin ->
        (* raises if the connection has been closed *)
        try data buffer offset length binary fin
        with _ -> Stream.abort body Client_gone )
  in
  Message.set_client_stream res
    (Stream.stream
       (Stream.reader ~read ~close:(Stream.close body)
          ~abort:(Stream.abort body) )
       Stream.no_writer ) ;
  Lwt.return res

(* what [Dream.serve] does with a connection, for http without tls *)
let handle_connection handler =
  let error_handler = Dream__http.Error_handler.default in
  let handle =
    Dream__http.Http.(
      no_tls.create_handler ~certificate_file:"" ~key_file:"" ~error_handler
        ~handler:(built_in_middleware error_handler handler) )
  in
  fun client socket ->
    let%lwt () =
      try%lwt
        (* some systems refuse this if the client has already gone *)
        ( try Lwt_unix.setsockopt socket TCP_NODELAY true
          with Unix.Unix_error _ -> () ) ;
        handle client socket
      with exn ->
        Dream__http.Error_handler.tls error_handler client exn ;
        Lwt.return_unit
    in
    if Lwt_unix.state socket = Closed then Lwt.return_unit
    else
      try%lwt Lwt_unix.close socket with Unix.Unix_error _ -> Lwt.return_unit

(* like [Dream.serve], which never accepts another connection once that has
   failed, for example because too many files are open. this tries again *)
let serve ~interface ~port handler =
  (* or a client that leaves could end the process *)
  (if Sys.unix then Sys.(set_signal sigpipe Signal_ignore)) ;
  let handle_connection = handle_connection handler in
  let%lwt address =
    match%lwt Lwt_unix.getaddrinfo interface (string_of_int port) [] with
    | {ai_addr; _} :: _ ->
        Lwt.return ai_addr
    | [] ->
        failwith ("no interface with address " ^ interface)
  in
  let listener =
    Lwt_unix.socket ~cloexec:true
      (Unix.domain_of_sockaddr address)
      SOCK_STREAM 0
  in
  Lwt_unix.setsockopt listener SO_REUSEADDR true ;
  let%lwt () = Lwt_unix.bind listener address in
  Lwt_unix.listen listener 4096 ;
  (* [failed] is when a connection last couldn't be accepted. with every file in
     use that can happen many times each second, so it's logged once, until
     nothing has failed for a while *)
  let lately = function
    | Some time ->
        Unix.gettimeofday () -. time < 10.
    | None ->
        false
  in
  let rec accept ~left failed =
    (* so that many new connections can't keep others waiting *)
    let%lwt () = if left = 0 then Lwt.pause () else Lwt.return_unit in
    let left = if left = 0 then 64 else left - 1 in
    match%lwt Lwt_unix.accept ~cloexec:true listener with
    | socket, client ->
        let recovered = failed <> None && not (lately failed) in
        if recovered then
          Log.warn (fun log -> log "accepting connections again") ;
        Lwt.async (fun () -> handle_connection client socket) ;
        accept ~left (if recovered then None else failed)
    | exception Unix.Unix_error (ECONNABORTED, _, _) ->
        accept ~left failed
    | exception exn ->
        if not (lately failed) then
          Log.err (fun log ->
              log "can't accept connections: %s" (Printexc.to_string exn) ) ;
        let%lwt () = Lwt_unix.sleep 0.1 in
        accept ~left (Some (Unix.gettimeofday ()))
  in
  accept ~left:64 None
