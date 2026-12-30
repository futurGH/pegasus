(* aws-s3, with a way to give up on a request. by itself, the request would carry on
   without anyone waiting for it, and keep its connection open *)

type request = {mutable is_abandoned: bool; mutable abort: unit -> unit}

module Io = struct
  include Aws_s3_lwt.Io

  let current : request Lwt.key = Lwt.new_key ()

  let open_connection ~inet ~host ~port ~scheme =
    let family : Unix.socket_domain =
      match inet with `V4 -> PF_INET | `V6 -> PF_INET6
    in
    let%lwt ip =
      match%lwt
        Lwt_unix.getaddrinfo host "" [AI_FAMILY family; AI_SOCKTYPE SOCK_STREAM]
      with
      | {ai_addr= ADDR_INET (ip, _); _} :: _ ->
          Lwt.return (Ipaddr_unix.of_inet_addr ip)
      | _ ->
          Lwt.fail_with ("couldn't find the address of " ^ host)
    in
    let server =
      match scheme with
      | `Http ->
          `TCP (`IP ip, `Port port)
      | `Https ->
          `TLS (`Hostname host, `IP ip, `Port port)
    in
    match%lwt
      Conduit_lwt_unix.(connect ~ctx:(Lazy.force default_ctx) server)
    with
    | TCP {fd; _}, input, output ->
        Lwt.return (fd, input, output)
    | _ ->
        Lwt.fail_with "unexpected kind of connection"

  module Net = struct
    (* the one in aws-s3-lwt only closes a connection once everything has been sent,
       even if nobody wants that anymore, or the server has stopped reading *)
    let connect ?connect_timeout_ms ~inet ~host ~port ~scheme () =
      let request = Lwt.get current in
      let connect () = open_connection ~inet ~host ~port ~scheme in
      match%lwt
        match connect_timeout_ms with
        | Some ms ->
            Lwt_unix.with_timeout (float_of_int ms /. 1000.) connect
        | None ->
            connect ()
      with
      | exception exn ->
          Lwt.return_error exn
      | fd, input, output -> (
          let reader, received = Pipe.create () in
          let to_send, writer = Pipe.create () in
          let rec receive () =
            match%lwt Lwt_io.read ~count:(Lwt_io.buffer_size input) input with
            | "" ->
                Lwt.return_unit
            | _ when Pipe.is_closed received ->
                Lwt.return_unit
            | data ->
                let%lwt () = Pipe.write received data in
                receive ()
          in
          let rec send () =
            match%lwt Pipe.read to_send with
            | Some data ->
                let%lwt () = Lwt_io.write output data in
                send ()
            | None ->
                Lwt.return_unit
          in
          let run f =
            Lwt.async (fun () -> try%lwt f () with _ -> Lwt.return_unit)
          in
          run (fun () ->
              let%lwt () = Pipe.closed reader in
              Lwt_unix.close fd ) ;
          run (fun () ->
              Lwt.finalize receive (fun () ->
                  Pipe.close received ; Lwt.return_unit ) ) ;
          (* the server could have answered already, so an error doesn't matter yet *)
          run send ;
          let abort () =
            (* the system would still send what it has *)
            ( try Lwt_unix.setsockopt_optint fd SO_LINGER (Some 0)
              with Unix.Unix_error _ -> () ) ;
            Pipe.close writer ; Pipe.close_reader reader
          in
          match request with
          | Some {is_abandoned= true; _} ->
              abort () ;
              Lwt.return_error Lwt_unix.Timeout
          | Some request ->
              request.abort <- abort ;
              Lwt.return_ok (reader, writer)
          | None ->
              Lwt.return_ok (reader, writer) )
  end
end

include Aws_s3.S3.Make (Io)

(* aws-s3 only uses this itself, so it has no better name *)
module Aws = Aws_s3__Aws.Make (Io)

let with_timeout seconds (f : unit -> ('a, error) Lwt_result.t) :
    ('a, error) Lwt_result.t =
  let request = {is_abandoned= false; abort= ignore} in
  try%lwt
    Lwt_unix.with_timeout seconds (fun () ->
        Lwt.with_value Io.current (Some request) f )
  with exn ->
    request.is_abandoned <- true ;
    request.abort () ;
    Lwt.return_error (Failed exn)

(* whether s3 has answered that it won't do it. after any other error, it could have
   done it anyway, or still be about to *)
let is_refusal : error -> bool = function
  | Redirect _ | Throttled | Forbidden | Not_found ->
      true
  | Unknown (status, _) ->
      300 <= status && status < 500
  | Failed _ ->
      false

let error_to_string : error -> string = function
  | Redirect endpoint ->
      "redirect to " ^ endpoint.host
  | Throttled ->
      "throttled"
  | Unknown (code, msg) ->
      Printf.sprintf "unknown error %d: %s" code msg
  | Failed Lwt_unix.Timeout ->
      "timed out"
  | Failed exn ->
      Printf.sprintf "failed: %s" (Printexc.to_string exn)
  | Forbidden ->
      "forbidden"
  | Not_found ->
      "not found"

(* in seconds, for the start of an answer *)
let answer_timeout = ref 60.

let error_code =
  Re.(
    compile (seq [str "<Code>"; group (rep1 (compl [char '<'])); str "</Code>"]) )

(* s3 says what's wrong at the start of its answer. aws-s3's errors don't have a place for it
   if it's a common one, so it also goes into the log *)
let explain_refusal ~meth ~path
    ({response; body; _} : Hermes.Http_backend.exchange) : error Lwt.t =
  let status = Cohttp.(Response.status response |> Code.code_of_status) in
  let%lwt start =
    if meth = `HEAD || status < 300 then Lwt.return_none
    else
      try%lwt
        Lwt_unix.with_timeout 10. (fun () ->
            Lwt_stream.get (Cohttp_lwt.Body.to_stream body) )
      with _ -> Lwt.return_none
  in
  let code =
    match Option.bind start (Re.exec_opt error_code) with
    | Some found ->
        Re.Group.get found 1
    | None ->
        Cohttp.Code.reason_phrase_of_code status
  in
  let logged error =
    Logs.warn (fun m ->
        m "S3 answered %d to a %s of %s: %s" status
          (Cohttp.Code.string_of_method meth)
          path code ) ;
    error
  in
  Lwt.return
    ( match status with
    | 403 ->
        logged Forbidden
    | 404 when code <> "NoSuchBucket" ->
        Not_found
    | 500 | 503 ->
        logged Throttled
    | _ ->
        Unknown (status, code) )

(* aws-s3 only sends or returns a file if all of it is in memory. so this sends the request
   by itself, and only lets aws-s3 sign it. [first] is where in the file to start, and
   [body] has the hash of its contents *)
let start ~credentials ~(endpoint : Aws_s3.Region.endpoint) ~bucket ~key
    ?(first = 0) ?(timeout = !answer_timeout) ?body meth :
    (Hermes.Http_backend.exchange, error) Lwt_result.t =
  let open Aws_s3.Authorization in
  let module Headers = Aws_s3__Headers in
  let date, time = Aws_s3__Time.iso8601_of_time (Unix.gettimeofday ()) in
  let path = Printf.sprintf "/%s/%s" bucket key in
  let payload_sha =
    match body with
    | Some (sha256, _) ->
        to_hex (Digestif.SHA256.of_raw_string sha256)
    | None ->
        to_hex (hash_sha256 "")
  in
  let scheme, default_port =
    match endpoint.scheme with `Http -> ("http", 80) | `Https -> ("https", 443)
  in
  let port =
    if endpoint.port = default_port then None else Some endpoint.port
  in
  let uri = Uri.make ~scheme ~host:endpoint.host ?port ~path () in
  let headers =
    [ ( "Host"
      , Some
          (Option.fold port ~none:endpoint.host
             ~some:(Printf.sprintf "%s:%d" endpoint.host) ) )
    ; ("x-amz-content-sha256", Some payload_sha)
    ; ("x-amz-date", Some (Printf.sprintf "%sT%sZ" date time))
    ; ("x-amz-security-token", credentials.Aws_s3.Credentials.token)
    ; ( "Range"
      , if first = 0 then None else Some (Printf.sprintf "bytes=%d-" first) ) ]
    |> List.fold_left
         (fun headers (key, value) -> Headers.add_opt ~key ~value headers)
         Headers.empty
  in
  let region = Aws_s3.Region.to_string endpoint.region in
  let scope = make_scope ~date ~region ~service:"s3" in
  let signature, signed_headers =
    make_signature ~date ~time
      ~verb:(Cohttp.Code.string_of_method meth)
      ~path ~headers ~query:[] ~scope ~payload_sha
      ~signing_key:
        (make_signing_key ~date ~region ~credentials ~service:"s3" ())
  in
  let headers =
    ( "Authorization"
    , make_auth_header ~credentials ~scope ~signed_headers ~signature )
    :: Headers.bindings headers
    |> Cohttp.Header.of_list
  in
  match%lwt
    Lwt_unix.with_timeout timeout (fun () ->
        let start =
          Hermes.Http_backend.start ~unread_timeout:!Contents.unread_timeout
        in
        match body with
        | Some (_, contents) ->
            start ~headers meth uri
              ~body:(Cohttp_lwt.Body.of_stream (Contents.to_stream contents))
              ~body_size:contents.size
        | None ->
            start ~headers meth uri )
  with
  | exception exn ->
      Lwt.return_error (Failed exn)
  | {response; close; _} as exchange -> (
      let starts_at_first () =
        Cohttp.Header.get (Cohttp.Response.headers response) "Content-Range"
        |> Option.map String.lowercase_ascii
        |> Option.fold ~none:false
             ~some:
               (String.starts_with ~prefix:(Printf.sprintf "bytes %d-" first))
      in
      match Cohttp.Response.status response with
      | `OK when first = 0 ->
          Lwt.return_ok exchange
      | #Cohttp.Code.success_status when meth = `PUT ->
          Lwt.return_ok exchange
      | `Partial_content when first > 0 && starts_at_first () ->
          Lwt.return_ok exchange
      | _ ->
          let%lwt error = explain_refusal ~meth ~path exchange in
          let%lwt () = close () in
          Lwt.return_error error )

let content_length {Hermes.Http_backend.response; _} :
    (int, error) Stdlib.result =
  match
    Option.bind
      (Cohttp.Header.get (Cohttp.Response.headers response) "Content-Length")
      int_of_string_opt
  with
  | Some length when length >= 0 ->
      Ok length
  | _ ->
      Error (Failed (Failure "didn't say how large the file is"))

let get_size ~credentials ~endpoint ~bucket ~key () : (int, error) Lwt_result.t
    =
  start ~credentials ~endpoint ~bucket ~key `HEAD
  |> Lwt.map (fun answer -> Result.bind answer content_length)

(* everything that's in a response's body. it's written to [temp_dir] if it's large *)
let receive_all ~timeout ~max_size ~temp_dir
    ({body; close; _} : Hermes.Http_backend.exchange) : Contents.t Lwt.t =
  let file = Temp_file.create ~prefix:"s3-" temp_dir in
  let write part =
    if file.size + String.length part > max_size then
      Lwt.fail_with "the file is too large"
    else Temp_file.write file (Bytes.unsafe_of_string part)
  in
  let receive () =
    Lwt_unix.with_timeout timeout (fun () ->
        Lwt_stream.iter_s write (Cohttp_lwt.Body.to_stream body) )
  in
  match%lwt Lwt.finalize receive close with
  | () ->
      Lwt.return
        {(Temp_file.contents file) with close= (fun () -> Temp_file.close file)}
  | exception exn ->
      let%lwt () = Temp_file.close file in
      Lwt.reraise exn

let etag_syntax = Re.(compile (alt [seq [bos; str "W/"]; char '"']))

(* whether two responses are about the same file. [size] is what the first one said *)
let is_same_file ~size (first : Hermes.Http_backend.exchange)
    (next : Hermes.Http_backend.exchange) =
  let header name (exchange : Hermes.Http_backend.exchange) =
    Cohttp.Header.get (Cohttp.Response.headers exchange.response) name
  in
  let has_same_size =
    match
      Option.map (String.split_on_char '/') (header "Content-Range" next)
    with
    | Some [_; total] ->
        total = "*" || int_of_string_opt total = Some size
    | _ ->
        false
  in
  has_same_size
  &&
  match (header "ETag" first, header "ETag" next) with
  | Some first, Some next ->
      (* a proxy can have changed how it's written *)
      let hash_of etag = Re.replace_string etag_syntax ~by:"" etag in
      hash_of first = hash_of next
  | _ ->
      (* s3 always sends it, but others may only do that for whole files *)
      true

(* if s3 can't be reached this often in a row, or ends the connection early without sending
   at least a part of the file, it's not worth it to go on *)
let max_interruptions = 5

(* in seconds. it's twice as long each time after the first one *)
let first_pause = ref 0.2

(* whether it could work a moment later *)
let can_try_again = function
  | Failed (Lwt_unix.Timeout | Lwt.Canceled) ->
      (* that was long enough, or for whoever waits for it *)
      false
  | Throttled | Failed _ ->
      true
  | Unknown (status, _) ->
      status >= 500 || status = 408 || status = 429
  | Redirect _ | Forbidden | Not_found ->
      false

(* all of a file whose size isn't known is received first. it can take [timeout] seconds,
   and have [max_size] bytes *)
let get_contents ~credentials ~endpoint ~bucket ~key ~timeout ~max_size
    ~temp_dir () : (Contents.t, error) Lwt_result.t =
  let get first = start ~credentials ~endpoint ~bucket ~key ~first `GET in
  let fail reason = Lwt.fail_with ("S3: " ^ reason) in
  match%lwt get 0 with
  | Error e ->
      Lwt.return_error e
  | Ok ({response; _} as exchange)
    when Cohttp.Response.encoding response = Chunked -> (
    match%lwt receive_all ~timeout ~max_size ~temp_dir exchange with
    | contents ->
        Lwt.return_ok contents
    | exception exn ->
        Lwt.return_error (Failed exn) )
  | Ok exchange -> (
    match content_length exchange with
    | Error e ->
        let%lwt () = exchange.close () in
        Lwt.return_error e
    | Ok size ->
        let current = ref exchange and is_closed = ref false in
        (* how much of it has arrived, now and when the last request was sent *)
        let received = ref 0 and started_at = ref 0 in
        let interruptions = ref 0 in
        let close () =
          is_closed := true ;
          !current.close ()
        in
        (* the connection doesn't stay open if whoever reads this takes a break, and can
           also end at any other time *)
        let rec go_on () =
          let%lwt () = !current.close () in
          let%lwt () =
            if !received - !started_at >= Contents.chunk_size then (
              interruptions := 0 ;
              Lwt.return_unit )
            else (
              incr interruptions ;
              Lwt_unix.sleep
                (!first_pause *. (2. ** float_of_int (!interruptions - 1))) )
          in
          let fail_closed () = fail "nobody needs the file anymore" in
          started_at := !received ;
          if !is_closed then fail_closed ()
          else
            match%lwt get !received with
            | Error e when can_try_again e && !interruptions < max_interruptions
              ->
                go_on ()
            | Error e ->
                fail (error_to_string e)
            | Ok next ->
                current := next ;
                if !is_closed then
                  let%lwt () = close () in
                  fail_closed ()
                else if is_same_file ~size exchange next then Lwt.return_unit
                else fail "the file isn't the same anymore"
        in
        let rec fill buffer =
          if !received = size || Buffer.length buffer >= Contents.chunk_size
          then Lwt.return_unit
          else
            let%lwt part =
              Lwt_result.catch (fun () ->
                  Lwt_stream.get (Cohttp_lwt.Body.to_stream !current.body) )
            in
            let ended_early exn =
              let is_worth_it =
                can_try_again (Failed exn)
                || (!received > !started_at && exn <> Lwt.Canceled)
              in
              if
                !received > 0 && is_worth_it
                && !interruptions < max_interruptions
              then
                let%lwt () = go_on () in
                fill buffer
              else Lwt.reraise exn
            in
            match part with
            | Ok (Some part) ->
                Buffer.add_string buffer part ;
                received := !received + String.length part ;
                fill buffer
            | Ok None ->
                ended_early Contents.Wrong_size
            | Error exn ->
                ended_early exn
        in
        let read () =
          let buffer = Buffer.create (min Contents.chunk_size size) in
          let%lwt () = fill buffer in
          if Buffer.length buffer = 0 then Lwt.return_none
          else Lwt.return_some (Buffer.contents buffer)
        in
        Lwt.return_ok Contents.{size; read; close} )

(* [sha256] is the hash of the contents, which s3 checks. closes them *)
let put_contents ~credentials ~endpoint ~bucket ~key ~timeout ~sha256
    (contents : Contents.t) : (unit, error) Lwt_result.t =
  let put () =
    start ~credentials ~endpoint ~bucket ~key ~timeout ~body:(sha256, contents)
      `PUT
  in
  match%lwt Lwt.finalize put contents.close with
  | Ok {response; close; _} ->
      let%lwt () = close () in
      if Cohttp.(Header.mem (Response.headers response) "ETag") then
        Lwt.return_ok ()
      else Lwt.return_error (Failed (Failure "didn't say that it has the file"))
  | Error e ->
      Lwt.return_error e

let key_element =
  Re.(compile (seq [str "<Key>"; group (rep1 (compl [char '<'])); str "</Key>"]))

(* the names of at most 1000 files. [ls] can't read any of them if one has a storage
   class that it doesn't know, like INTELLIGENT_TIERING *)
let list_keys ~credentials ~endpoint ~bucket ~prefix () :
    (string list, error) Lwt_result.t =
  let received, sink = Io.Pipe.create () in
  let rec read buffer =
    match%lwt Io.Pipe.read received with
    | Some data ->
        Buffer.add_string buffer data ;
        read buffer
    | None ->
        Lwt.return (Buffer.contents buffer)
  in
  let body = read (Buffer.create 4096) in
  match%lwt
    Aws.make_request ~credentials ~endpoint ~sink ~headers:[] ~meth:`GET
      ~path:("/" ^ bucket)
      ~query:[("list-type", "2"); ("prefix", prefix)]
      ()
  with
  | Error exn ->
      Lwt.return_error (Failed exn)
  | Ok (200, _, _, _) ->
      let%lwt body = body in
      if Re.execp (Re.compile (Re.str "</ListBucketResult>")) body then
        Re.all key_element body
        |> List.map (fun found -> Re.Group.get found 1)
        |> Lwt.return_ok
      else Lwt.return_error (Failed (Failure "not a complete list of files"))
  | Ok (403, _, _, _) ->
      Lwt.return_error Forbidden
  | Ok (404, _, _, _) ->
      Lwt.return_error Not_found
  | Ok ((500 | 503), _, _, _) ->
      Lwt.return_error Throttled
  | Ok (status, message, _, _) ->
      Lwt.return_error (Unknown (status, message))
