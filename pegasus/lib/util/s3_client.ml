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
      400 <= status && status < 500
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
