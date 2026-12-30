(* abstract http backend for dependency injection *)

type exchange =
  { response: Cohttp.Response.t
  ; body: Cohttp_lwt.Body.t
  ; close: unit -> unit Lwt.t
        (** for when the rest of the body isn't needed. at its end, this happens
            by itself *)
  }

module type S = sig
  val get : headers:Cohttp.Header.t -> Uri.t -> exchange Lwt.t

  val post :
    headers:Cohttp.Header.t -> body:Cohttp_lwt.Body.t -> Uri.t -> exchange Lwt.t
end

exception Response_too_large of string

exception Response_cut_off of string

let () =
  Printexc.register_printer (function
    | Response_too_large url ->
        Some ("response from " ^ url ^ " is too large")
    | Response_cut_off url ->
        Some ("response from " ^ url ^ " was cut off")
    | _ ->
        None )

(* reads the next part of a response's body each time it's called. cohttp's own reader
   takes it for the end of the body if the connection ends earlier, or if there's
   something other than a chunk where one should start. this one fails with [error] then.
   [is_at_eof] is set once there's nothing more to read *)
let make_body_reader response ic ~is_at_eof ~error :
    unit -> Cohttp.Transfer.chunk Lwt.t =
  let module Input_channel = Cohttp_lwt_unix.Private.Input_channel in
  let cut_off () = Lwt.fail error in
  let remaining = ref 0L in
  let read_remaining () =
    match%lwt Input_channel.read ic (Int64.to_int (min !remaining 0x8000L)) with
    | "" ->
        cut_off ()
    | data ->
        (remaining := Int64.(sub !remaining (of_int (String.length data)))) ;
        Lwt.return data
  in
  (* [read_line_opt] also returns nothing for an empty line whose two bytes didn't
     arrive together *)
  let read_line () =
    match%lwt Input_channel.read_line_opt ic with
    | Some line ->
        Lwt.return line
    | None when !is_at_eof ->
        cut_off ()
    | None ->
        Lwt.return ""
  in
  let rec skip_trailers () =
    match%lwt read_line () with
    | "" ->
        Lwt.return Cohttp.Transfer.Done
    | _ ->
        skip_trailers ()
  in
  match Cohttp.Response.encoding response with
  | Unknown -> (
      fun () ->
        match%lwt Input_channel.read ic 0x8000 with
        | "" ->
            Lwt.return Cohttp.Transfer.Done
        | data ->
            Lwt.return (Cohttp.Transfer.Chunk data) )
  | Fixed length ->
      remaining := length ;
      fun () ->
        if !remaining <= 0L then Lwt.return Cohttp.Transfer.Done
        else
          let%lwt data = read_remaining () in
          Lwt.return
            ( if !remaining = 0L then Cohttp.Transfer.Final_chunk data
              else Chunk data )
  | Chunked ->
      let read_length () =
        match%lwt read_line () with
        | "" ->
            cut_off ()
        | line -> (
          (* the parser also accepts a line without a number *)
          match
            (line.[0], Http.Private.Parser.parse_chunk_length (line ^ "\r\n"))
          with
          | ('0' .. '9' | 'a' .. 'f' | 'A' .. 'F'), Ok (length, _) ->
              Lwt.return length
          | _ ->
              cut_off () )
      in
      fun () ->
        let%lwt () =
          if !remaining > 0L then Lwt.return_unit
          else
            let%lwt length = read_length () in
            remaining := length ;
            Lwt.return_unit
        in
        if !remaining = 0L then skip_trailers ()
        else
          let%lwt data = read_remaining () in
          let%lwt line =
            if !remaining = 0L then read_line () else Lwt.return ""
          in
          if line = "" then Lwt.return (Cohttp.Transfer.Chunk data)
          else cut_off ()

(* sends a request over its own connection, which is closed at the end of the
   response, or when no more of it arrives for [idle_timeout] seconds, or when
   nobody asks for more of it for [unread_timeout] seconds. reading the body fails
   with [Response_cut_off] if the server doesn't send all of it.

   a [body] that's a stream needs its [body_size], or all of it is read first *)
let start ?ctx ?(idle_timeout = 60) ?(unread_timeout = 600)
    ?(max_header_size = 64 * 1024) ?max_size ?(body = Cohttp_lwt.Body.empty)
    ?body_size ~headers meth uri =
  let module Net = Cohttp_lwt_unix.Net in
  let module Request = Cohttp_lwt_unix.Request in
  let module Response = Cohttp_lwt_unix.Response in
  let module Input_channel = Cohttp_lwt_unix.Private.Input_channel in
  let ctx =
    match ctx with Some ctx -> ctx | None -> Lazy.force Net.default_ctx
  in
  (* lets the caller give up while the name is being looked up *)
  let%lwt endpoint = Lwt.wrap_in_cancelable (Net.resolve ~ctx uri) in
  let tls_host, endpoint =
    match endpoint with
    | `TLS (host, (`TCP _ as endpoint)) ->
        (Some host, endpoint)
    | endpoint ->
        (None, endpoint)
  in
  let%lwt flow, ic, _ = Net.connect_endp ~ctx endpoint in
  let%lwt fd =
    match flow with
    | Conduit_lwt_unix.TCP {fd; _} | Conduit_lwt_unix.Domain_socket {fd; _} ->
        Lwt.return fd
    | Tunnel _ | Vchan _ ->
        Lwt.fail_with ("can't connect to " ^ Uri.to_string uri)
  in
  let closed = ref false in
  let close ?(reason = Lwt.Canceled) () =
    if !closed then Lwt.return_unit
    else (
      closed := true ;
      (* also ends a read that is still waiting *)
      Lwt_unix.abort fd reason ;
      try%lwt Lwt_unix.close fd with Unix.Unix_error _ -> Lwt.return_unit )
  in
  let timer =
    Lwt_timeout.create idle_timeout (fun () ->
        Lwt.async (close ~reason:Lwt_unix.Timeout) )
  in
  let restart_timer seconds =
    if not !closed then (
      Lwt_timeout.change timer seconds ;
      Lwt_timeout.start timer )
  in
  let close () = Lwt_timeout.stop timer ; close () in
  let closing_on_error ?(close = close) f =
    try%lwt f ()
    with exn ->
      let%lwt () = close () in
      Lwt.reraise exn
  in
  (* the system would still send what it already has of the request, after the caller was
     told that it failed *)
  let give_up () =
    ( try Lwt_unix.setsockopt_optint fd SO_LINGER (Some 0)
      with Unix.Unix_error _ -> () ) ;
    close ()
  in
  (* a server can answer and hang up before it has read the whole request. the
     answer can still be read then, unless tls is told that a write failed *)
  let hung_up = ref false in
  let oc =
    Lwt_io.make ~mode:Lwt_io.output (fun buffer pos len ->
        if !hung_up then Lwt.return len
        else
          try%lwt Lwt_bytes.write fd buffer pos len
          with Unix.Unix_error _ ->
            hung_up := true ;
            Lwt.return len )
  in
  let%lwt ic, oc =
    match tls_host with
    | None ->
        Lwt.return (ic, oc)
    | Some host ->
        closing_on_error (fun () ->
            let%lwt _, ic, oc =
              Net.connect_client ~ctx (Net.tunnel host (ic, oc))
            in
            Lwt.return (ic, oc) )
  in
  let max_size = Option.value max_size ~default:max_int in
  let received = ref 0 and is_at_eof = ref false in
  let limit = ref (min max_size max_header_size) in
  let limited_ic =
    Lwt_io.make ~mode:Lwt_io.input (fun buffer pos len ->
        let%lwt read =
          Lwt_io.read_into_bigstring ic.Input_channel.chan buffer pos len
        in
        if read = 0 then is_at_eof := true ;
        received := !received + read ;
        if !received > !limit then
          Lwt.fail (Response_too_large (Uri.to_string uri))
        else Lwt.return read )
    |> Input_channel.create
  in
  let write_request () =
    let%lwt body_length, body =
      match body_size with
      | Some size ->
          let parts = Cohttp_lwt.Body.to_stream body in
          (* there's no use for the rest if nobody gets it *)
          let next () =
            if !hung_up then Lwt.return_none else Lwt_stream.get parts
          in
          Lwt.return
            (Int64.of_int size, Cohttp_lwt.Body.of_stream (Lwt_stream.from next))
      | None ->
          Cohttp_lwt.Body.length body
    in
    let headers = Cohttp.Header.replace headers "Connection" "close" in
    let request =
      Request.make_for_client ~headers ~chunked:false ~body_length meth uri
    in
    Request.write ~flush:true
      (fun writer -> Cohttp_lwt.Body.write_body (Request.write_body writer) body)
      request oc
  in
  let rec read_response () =
    match%lwt Response.read limited_ic with
    | `Ok response
      when Response.status response |> Cohttp.Code.code_of_status
           |> Cohttp.Code.is_informational ->
        (* the real one comes after it *)
        read_response ()
    | `Ok response ->
        Lwt.return response
    | `Eof ->
        Lwt.fail_with ("no response from " ^ Uri.to_string uri)
    | `Invalid reason ->
        Lwt.fail_with
          ("invalid response from " ^ Uri.to_string uri ^ ": " ^ reason)
  in
  let%lwt response =
    closing_on_error ~close:give_up (fun () ->
        let reading = read_response () in
        (* the answer can come before all of the body is sent. the rest is still
           sent while the answer is read, until the connection is closed *)
        Lwt.choose [reading; Lwt.bind (write_request ()) (fun () -> reading)] )
  in
  limit := max_size ;
  if meth = `HEAD || Response.has_body response = `No then
    let%lwt () = close () in
    Lwt.return {response; body= Cohttp_lwt.Body.empty; close}
  else
    let read_body_chunk =
      make_body_reader response limited_ic ~is_at_eof
        ~error:(Response_cut_off (Uri.to_string uri))
    in
    let finished = ref false in
    let next () =
      if !finished then Lwt.return_none
      else (
        restart_timer idle_timeout ;
        closing_on_error (fun () ->
            match%lwt read_body_chunk () with
            | Chunk chunk ->
                restart_timer unread_timeout ;
                Lwt.return_some chunk
            | Final_chunk chunk ->
                finished := true ;
                let%lwt () = close () in
                Lwt.return_some chunk
            | Done ->
                finished := true ;
                let%lwt () = close () in
                Lwt.return_none ) )
    in
    restart_timer unread_timeout ;
    Lwt.return
      {response; body= Cohttp_lwt.Body.of_stream (Lwt_stream.from next); close}

(* default implementation using cohttp-lwt-unix *)
module Default : S = struct
  let get ~headers uri = start ~headers `GET uri

  let post ~headers ~body uri = start ~body ~headers `POST uri
end
