(* aws-s3, with a way to give up on a request. by itself, the request would carry on
   without anyone waiting for it, and keep its connection open *)

type request = {mutable is_abandoned: bool; mutable close: unit -> unit}

module Io = struct
  include Aws_s3_lwt.Io

  let current : request Lwt.key = Lwt.new_key ()

  module Net = struct
    let connect ?connect_timeout_ms ~inet ~host ~port ~scheme () =
      let request = Lwt.get current in
      let%lwt connection =
        Aws_s3_lwt.Io.Net.connect ?connect_timeout_ms ~inet ~host ~port ~scheme
          ()
      in
      match (connection, request) with
      | Ok (reader, writer), Some request ->
          let close () = Pipe.close writer ; Pipe.close_reader reader in
          if request.is_abandoned then (
            close () ;
            Lwt.return_error Lwt_unix.Timeout )
          else (
            request.close <- close ;
            Lwt.return connection )
      | _ ->
          Lwt.return connection
  end
end

include Aws_s3.S3.Make (Io)

let with_timeout seconds (f : unit -> ('a, error) Lwt_result.t) :
    ('a, error) Lwt_result.t =
  let request = {is_abandoned= false; close= ignore} in
  try%lwt
    Lwt_unix.with_timeout seconds (fun () ->
        Lwt.with_value Io.current (Some request) f )
  with Lwt_unix.Timeout ->
    request.is_abandoned <- true ;
    request.close () ;
    Lwt.return_error (Failed Lwt_unix.Timeout)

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
