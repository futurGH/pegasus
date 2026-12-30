exception Forbidden_destination of string

exception Response_too_large = Hermes.Http_backend.Response_too_large

exception Response_cut_off = Hermes.Http_backend.Response_cut_off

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
  | `Moved_permanently
  | `Permanent_redirect
  | `Found
  | `See_other
  | `Temporary_redirect ->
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
let fetch_response ?(timeout = 10.0) ?(max_size = 512 * 1024) ?max_redirects
    ?(public_only = false) ?(headers = Http.Header.init ()) ?body uri =
  let send uri =
    let meth = if body = None then `GET else `POST in
    let%lwt response, body =
      request_whole ~public_only ~max_size ?body ~headers meth uri
    in
    Lwt.return (response, (response, body))
  in
  Lwt_unix.with_timeout timeout (fun () ->
      if body = None then follow_redirects ?max_redirects send uri
      else Lwt.map snd (send uri) )

let fetch ?timeout ?max_size ?max_redirects ?public_only ?headers ?body uri =
  let%lwt response, body =
    fetch_response ?timeout ?max_size ?max_redirects ?public_only ?headers ?body
      uri
  in
  Lwt.return (Http.Response.status response, body)

let is_json response =
  match Http.Header.get (Http.Response.headers response) "content-type" with
  | Some content_type ->
      String.split_on_char ';' content_type
      |> List.hd |> String.trim |> String.lowercase_ascii
      |> String.equal "application/json"
  | None ->
      false

(* xrpc client for services chosen by users, whose responses can be up to
   [max_size] bytes *)
module Make_public_xrpc (Limit : sig
  val max_size : int
end) =
Hermes.Client.Make (struct
  let request ?body ~headers meth uri =
    let%lwt response, body =
      request_whole ~public_only:true ~max_size:Limit.max_size ?body ~headers
        meth uri
    in
    Lwt.return
      { response
      ; body= Cohttp_lwt.Body.of_string body
      ; close= (fun () -> Lwt.return_unit) }

  let get ~headers uri = request ~headers `GET uri

  let post ~headers ~body uri = request ~body ~headers `POST uri
end)

(* records can be up to 1 MB, and take up more space as json *)
let max_record_size = 5 * 1024 * 1024

(* whether a page of another website sent this request. browsers say so, others don't
   need to *)
let is_from_another_site req =
  match (Dream.header req "Sec-Fetch-Site", Dream.header req "Origin") with
  | Some site, _ ->
      site <> "same-origin" && site <> "none"
  | None, Some origin ->
      (* a proxy can have changed one, or not know about the other *)
      let own_origins =
        match Dream.header req "Host" with
        | Some host ->
            [Env.host_endpoint; "https://" ^ host; "http://" ^ host]
        | None ->
            [Env.host_endpoint]
      in
      let origin = String.lowercase_ascii origin in
      not
        (List.exists
           (fun own -> String.lowercase_ascii own = origin)
           own_origins )
  | None, None ->
      false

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

(* for handlers that can't finish their response, and have already logged why *)
exception Incomplete_response

(* when a response can't be finished *)
let response_failed : unit Lwt.t Dream.field = Dream.new_field ()

(* like [Dream.stream], for responses that can take a while to send. dream
   doesn't tell the handler when the client disconnects, it would wait for its
   next write forever and never clean up. here that write fails instead.

   if the handler fails, the connection is closed in the middle of the response, so
   that the client can tell. dream would end the response as if it were complete *)
let stream ?status ?headers handler =
  let open Dream_pure in
  let failed, fail = Lwt.wait () in
  let%lwt res =
    Dream.stream ?status ?headers (fun stream ->
        try%lwt handler stream with
        | Client_gone ->
            Lwt.return_unit
        | exn -> (
            (* closes the connection before dream can do anything else *)
            Lwt.wakeup fail () ;
            match exn with
            | Incomplete_response ->
                Lwt.return_unit
            | _ ->
                Lwt.reraise exn ) )
  in
  Dream.set_field res response_failed failed ;
  let body = Message.client_stream res in
  let is_open = ref false in
  let read ~data ~flush ~ping ~pong ~close ~exn =
    (* raises if the connection has been closed *)
    let data buffer offset length binary fin =
      try data buffer offset length binary fin
      with _ -> Stream.abort body Client_gone
    in
    if !is_open then (
      is_open := false ;
      Stream.read body ~data ~flush ~ping ~pong ~close ~exn )
    else (
      (* it's also asked for more when the connection is closed before everything was
         sent. sending nothing first keeps the handler from having to get more ready
         just to find that out. if it's open, this gets called again right away *)
      is_open := true ;
      data Bigstringaf.empty 0 0 true true )
  in
  Message.set_client_stream res
    (Stream.stream
       (Stream.reader ~read ~close:(Stream.close body)
          ~abort:(Stream.abort body) )
       Stream.no_writer ) ;
  Lwt.return res

(* in seconds, how long a client may take to make room for the next part of a file. a
   video can be paused before all of it has arrived, for example. a slow client can also
   seem to do nothing for a long time, because linux only says that there's room again once
   it's 1 MB or more *)
let max_unread = ref 3600.

(* a response with something that can be too large for the memory. closes it at the end.
   [what] it is goes into the log *)
let send_contents ~what ~headers (contents : Contents.t) =
  let headers = ("Content-Length", string_of_int contents.size) :: headers in
  stream ~headers (fun stream ->
      let send f =
        try%lwt Lwt_unix.with_timeout !max_unread f
        with Lwt_unix.Timeout -> Lwt.fail Incomplete_response
      in
      let send_part part = send (fun () -> Dream.write stream part) in
      try%lwt
        let%lwt () =
          Lwt.finalize
            (fun () -> Contents.iter send_part contents)
            contents.close
        in
        (* a flush only waits for what was sent before the last one *)
        let%lwt () = send (fun () -> Dream.flush stream) in
        let%lwt () = send (fun () -> Dream.flush stream) in
        Dream.close stream
      with
      | (Client_gone | Incomplete_response) as exn ->
          Lwt.reraise exn
      | exn ->
          Logs.err (fun log ->
              log "failed to send all of %s: %s" what (Printexc.to_string exn) ) ;
          Lwt.fail Incomplete_response )

(* sends a response from another service as it arrives. raises an exception if it isn't
   complete, or the client doesn't keep up *)
let pass_on ?status ?headers ({body; close; _} : exchange) =
  stream ?status ?headers (fun stream ->
      let chunks = Cohttp_lwt.Body.to_stream body in
      let write chunk =
        (* how long the client may take to make room for the next chunk *)
        Lwt_unix.with_timeout 120. (fun () ->
            let%lwt () = Dream.write stream chunk in
            Dream.flush stream )
      in
      let rec forward () =
        match%lwt Lwt_stream.get chunks with
        | None ->
            Lwt.return_unit
        | Some chunk ->
            let%lwt () = write chunk in
            (* lets everyone else have a turn when chunks keep arriving *)
            let%lwt () = Lwt.pause () in
            forward ()
      in
      Lwt.finalize forward close )

let max_body_size : int Dream.field = Dream.new_field ()

(* most requests are small. handlers that can get larger ones have to call this
   before they read the body, and only once it's clear who sent it *)
let allow_body req ~max_size = Dream.set_field req max_body_size max_size

(* limits how much of a request's body is read, whatever the handler reads it
   with. what it hasn't read when it's done isn't kept *)
let limit_body handler req =
  let open Dream_pure in
  let body = Message.server_stream req in
  let length =
    Option.bind (Dream.header req "content-length") int_of_string_opt
    |> Option.value ~default:0
  in
  let received = ref 0 in
  let is_reading = ref false and is_done = ref false in
  let read ~data ~close ~exn =
    is_reading := true ;
    Stream.read body ~flush:ignore
      ~ping:(fun _ _ _ -> ())
      ~pong:(fun _ _ _ -> ())
      ~exn ~close
      ~data:(fun buffer offset length binary fin ->
        is_reading := false ;
        received := !received + length ;
        data buffer offset length binary fin )
  in
  let rec skip_rest () =
    if not !is_reading then
      read ~close:ignore ~exn:ignore ~data:(fun _ _ _ _ _ -> skip_rest ())
  in
  let read ~data ~flush:_ ~ping:_ ~pong:_ ~close ~exn =
    let max_size =
      Dream.field req max_body_size |> Option.value ~default:(150 * 1024)
    in
    let refuse () =
      skip_rest () ;
      exn Errors.PayloadTooLargeError
    in
    if max length !received > max_size then refuse ()
    else
      read ~close ~exn ~data:(fun buffer offset length binary fin ->
          if !is_done then skip_rest ()
          else if !received > max_size then refuse ()
          else data buffer offset length binary fin )
  in
  Message.set_server_stream req
    (Stream.stream
       (Stream.reader ~read ~close:(Stream.close body)
          ~abort:(Stream.abort body) )
       Stream.no_writer ) ;
  Lwt.finalize
    (fun () -> handler req)
    (fun () ->
      is_done := true ;
      skip_rest () ;
      Lwt.return_unit )

(* like [Dream.body], which needs several times the body's size in memory *)
let large_body req : bytes Lwt.t =
  let stream = Dream.body_stream req in
  let rec read chunks size =
    match%lwt Dream.read stream with
    | Some chunk ->
        read (chunk :: chunks) (size + String.length chunk)
    | None ->
        let body = Bytes.create size in
        let _ =
          List.fold_left
            (fun stop chunk ->
              let start = stop - String.length chunk in
              Bytes.blit_string chunk 0 body start (String.length chunk) ;
              start )
            size chunks
        in
        Lwt.return body
  in
  read [] 0

let connection_closed : unit Lwt.t Dream.field = Dream.new_field ()

(* reads the next chunk of a request's body each time it's called. raises [Client_gone]
   if the client leaves before the end, which [Dream.read] never says *)
let body_reader req : unit -> string option Lwt.t =
  let body = Dream.body_stream req in
  match Dream.field req connection_closed with
  | None ->
      fun () -> Dream.read body
  | Some closed ->
      let client_gone = Lwt.bind closed (fun () -> Lwt.fail Client_gone) in
      fun () ->
        let chunk = Dream.read body in
        if Lwt.is_sleeping chunk then Lwt.choose [chunk; client_gone] else chunk

(* a request's body as it arrives, for ones that are too large for the memory. whoever
   sends it can take up to [max_duration] seconds, but has to go on sending: [max_stall]
   is for each chunk. [what] it is goes into the errors *)
let body_chunks ~what ~max_stall ~max_duration req : bytes Lwt_seq.t =
  let read = body_reader req in
  let started_at = Unix.gettimeofday () in
  let too_slow () =
    Errors.invalid_request ("it took too long to get the " ^ what)
  in
  let rec next () =
    if Unix.gettimeofday () -. started_at > max_duration then too_slow () ;
    match%lwt Lwt_unix.with_timeout max_stall read with
    | None ->
        Lwt.return Lwt_seq.Nil
    | Some chunk ->
        Lwt.return (Lwt_seq.Cons (Bytes.unsafe_of_string chunk, next))
    | exception Lwt_unix.Timeout ->
        too_slow ()
    | exception Client_gone ->
        Errors.invalid_request
          (Printf.sprintf "the end of the %s is missing" what)
  in
  next

(* like [Dream.websocket], for handlers that only send. [closed] is when the client
   closes it or leaves, which makes [send] fail. what it sends before that isn't
   kept, and its pings are answered *)
let websocket req
    (handler : closed:unit Lwt.t -> send:(bytes -> unit Lwt.t) -> unit Lwt.t) =
  let open Dream_pure in
  let closed, close = Lwt.wait () in
  let is_closed _ = if Lwt.is_sleeping closed then Lwt.wakeup_later close () in
  (* also if that's in the middle of a message *)
  Option.iter
    (fun closed -> Lwt.on_success closed is_closed)
    (Dream.field req connection_closed) ;
  let client_gone = Lwt.bind closed (fun () -> Lwt.fail Client_gone) in
  (* only one message can wait to be sent in dream *)
  let sending = Lwt_mutex.create () in
  let send ws message =
    Lwt.choose
      [ client_gone
      ; Lwt_mutex.with_lock sending (fun () ->
            Dream.send ~text_or_binary:`Binary ws
              (Bytes.unsafe_to_string message) ) ]
  in
  let send_pong ws payload =
    Lwt_mutex.with_lock sending (fun () ->
        let sent, resolver = Lwt.wait () in
        let fail _ = Lwt.wakeup_later_exn resolver End_of_file in
        Stream.pong ws payload 0 (Bigarray.Array1.dim payload)
          ~close:fail ~exn:fail (fun () ->
            Stream.flush ws ~close:fail ~exn:fail (Lwt.wakeup_later resolver) ) ;
        sent )
  in
  (* only the last ping has to be answered, so while an answer is being sent, that's
     the one that's kept *)
  let unanswered = ref None and answering = ref Lwt.return_unit in
  let rec answer_ping ws =
    match !unanswered with
    | Some payload ->
        unanswered := None ;
        let%lwt () = send_pong ws payload in
        answer_ping ws
    | None ->
        Lwt.return_unit
  in
  let rec read ws =
    let continue () = read ws in
    Stream.read ws ~flush:continue ~close:is_closed ~exn:is_closed
      ~data:(fun _ _ _ _ _ -> continue ())
      ~pong:(fun _ _ _ -> continue ())
      ~ping:(fun buffer offset length ->
        (* the longest that's valid *)
        if length > 125 then is_closed ()
        else
          (* the buffer is used again once this returns *)
          let payload = Bigarray.(Array1.create char c_layout length) in
          Bigarray.Array1.(blit (sub buffer offset length) payload) ;
          unanswered := Some payload ;
          if not (Lwt.is_sleeping !answering) then
            answering :=
              Lwt.catch
                (fun () -> answer_ping ws)
                (fun _ -> Lwt.return (is_closed ())) ;
          continue () )
  in
  let close ?code ws =
    (* which fails if the connection is closed already *)
    try%lwt Dream.close_websocket ?code ws with Failure _ -> Lwt.return_unit
  in
  let%lwt res =
    Dream.websocket ~close:false (fun ws ->
        match%lwt handler ~closed ~send:(send ws) with
        | () ->
            close ws
        | exception Client_gone ->
            close ws
        | exception exn ->
            let%lwt () = close ws ~code:1005 in
            raise exn )
  in
  Option.iter (fun (_, ws) -> read ws) (Message.get_websocket res) ;
  Lwt.return res

(* http/1.0 has no chunks. a response whose length isn't known ends with the connection
   there, but then nobody can tell if the end is missing. that doesn't matter for json, and
   for anything else it's better to send chunks anyway, as dream does: proxies that use
   http/1.0 can read them. this does what dream does otherwise *)
let send_without_chunks reqd res =
  let open Dream_pure in
  Message.drop_content_length_headers res ;
  Dream.set_header res "Connection" "close" ;
  let status = Httpun.Status.of_code (Dream.status_to_int (Dream.status res)) in
  Httpun.Response.create status
    ~headers:(Httpun.Headers.of_list (Dream.all_headers res))
  |> Httpun.Reqd.respond_with_streaming reqd
  |> Dream__http.Adapt.forward_body res

let can_be_without_chunks res =
  Dream.header res "Content-Type" = Some Dream.application_json
  &&
  ( (* decides if there will be chunks *)
    Dream_pure.Message.set_content_length_headers res ;
    Dream.header res "Transfer-Encoding" = Some "chunked" )

(* what [Dream.serve] does with a connection, for http without tls *)
let handle_connection handler =
  let open Dream__http in
  let error_handler = Error_handler.default in
  let handler = Http.built_in_middleware error_handler handler in
  fun client socket ->
    let closed, close = Lwt.wait () in
    let handler reqd req =
      Dream.set_field req connection_closed closed ;
      let%lwt res = handler req in
      Option.iter
        (fun failed ->
          Lwt.on_success failed (fun () -> Connection.shut_down socket) )
        (Dream.field res response_failed) ;
      let {Httpun.Request.version; _} = Httpun.Reqd.request reqd in
      if version.major = 1 && version.minor = 0 && can_be_without_chunks res
      then (
        send_without_chunks reqd res ;
        (* there's nothing left for dream to do *)
        fst (Lwt.wait ()) )
      else Lwt.return res
    in
    let request_handler client ({Gluten.Reqd.reqd; _} as upgradable) =
      Http.wrap_handler false error_handler (handler reqd) socket client
        upgradable
    in
    let%lwt () =
      try%lwt
        (* some systems refuse this if the client has already gone *)
        ( try Lwt_unix.setsockopt socket TCP_NODELAY true
          with Unix.Unix_error _ -> () ) ;
        Connection.handle ~request_handler
          ~error_handler:(Error_handler.httpaf error_handler)
          client socket
      with exn ->
        Error_handler.tls error_handler client exn ;
        Lwt.return_unit
    in
    Lwt.wakeup_later close () ;
    if Lwt_unix.state socket = Closed then Lwt.return_unit
    else
      try%lwt Lwt_unix.close socket with Unix.Unix_error _ -> Lwt.return_unit

(* like [Dream.serve], which never accepts another connection once that has
   failed, for example because too many files are open. this tries again *)
let serve ~interface ~port handler =
  (* or a client that leaves could end the process *)
  (if Sys.unix then Sys.(set_signal sigpipe Signal_ignore)) ;
  let handle_connection = handle_connection (limit_body handler) in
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
