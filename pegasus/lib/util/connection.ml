(* does what [Httpun_lwt_unix.Server] does with a connection, and also:
   - takes turns with other connections while a client is sending
   - limits the size of a request's headers
   - goes through all messages of a websocket that have arrived. httpun-ws goes on
     to the next one when it's asked if there should be another read
   - if a connection is closed after a response, but the client is still sending
     the request's body, lets it finish that first. some clients and proxies only
     look at the response then, and report an error otherwise *)
open Gluten

let max_headers_size = 64 * 1024

let reads_per_turn = 4

(* in seconds *)
let max_time_to_finish = 30.

type t =
  { connection: Server.t
  ; socket: Lwt_unix.file_descr
  ; request: Httpun.Reqd.t option ref  (** the latest one *)
  ; mutable in_body: bool  (** whether the rest of its body is still to come *)
  ; mutable is_cut: bool  (** whether httpun stopped reading it before that *)
  ; mutable headers_size: int  (** of the next one, so far *)
  ; mutable messages: int  (** how many can be in the queue *)
  ; mutable reads_left: int  (** in this turn *)
  ; mutable is_sent: bool  (** when there won't be another response *)
  ; mutable finishing: unit Lwt.t option  (** only waits for the client *) }

let is_websocket t =
  match Option.bind !(t.request) Httpun.Reqd.response with
  | Some {status= `Switching_protocols; _} ->
      true
  | _ ->
      false

let has_open_body t =
  match !(t.request) with
  | Some request ->
      not Httpun.(Body.Reader.is_closed (Reqd.request_body request))
  | None ->
      false

(* ends what's sent and received, but the socket still has to be closed. does one after
   the other, because macos refuses SHUTDOWN_ALL if one of them was ended before, and
   leaves the other as it is *)
let shut_down socket =
  let shut_down side =
    if Lwt_unix.state socket = Opened then
      try Lwt_unix.shutdown socket side with Unix.Unix_error _ -> ()
  in
  shut_down SHUTDOWN_SEND ; shut_down SHUTDOWN_RECEIVE

let finish t =
  let limit =
    let%lwt () = Lwt_unix.sleep max_time_to_finish in
    shut_down t.socket ; Lwt.return_unit
  in
  t.finishing <- Some limit

let rec next_read_operation t =
  if t.reads_left = 0 then `Yield
  else if Option.is_some t.finishing then `Read
  else
    match Server.next_read_operation t.connection with
    | `Read when t.messages > 0 ->
        t.messages <- t.messages - 1 ;
        next_read_operation t
    | `Close when t.in_body ->
        finish t ; `Read
    | operation ->
        operation

let yield_reader t continue =
  if t.reads_left > 0 then Server.yield_reader t.connection continue
  else
    Lwt.async (fun () ->
        let%lwt () = Lwt.pause () in
        t.reads_left <- reads_per_turn ;
        continue () ;
        Lwt.return_unit )

let read t buffer ~off ~len =
  t.reads_left <- t.reads_left - 1 ;
  if Option.is_some t.finishing then len
  else
    let previous = !(t.request) in
    let size = Server.read t.connection buffer ~off ~len in
    t.in_body <- t.is_cut || has_open_body t ;
    if is_websocket t then
      (* a message has at least two bytes *)
      t.messages <- t.messages + (size / 2)
    else if !(t.request) != previous || t.in_body then t.headers_size <- 0
    else (
      t.headers_size <- t.headers_size + size ;
      if t.headers_size > max_headers_size then Server.shutdown t.connection ) ;
    size

let read_eof t buffer ~off ~len =
  if is_websocket t then (
    (* without the rest of its frame, what's left has no use *)
    ignore (Server.read_eof t.connection buffer ~off ~len:0) ;
    len )
  else Server.read_eof t.connection buffer ~off ~len

let next_write_operation t =
  let is_open = has_open_body t and reads_left = t.reads_left in
  let operation = Server.next_write_operation t.connection in
  (* httpun also closes the body when the connection should be closed after the
     response. that's before it's sent, and could be during a read *)
  if is_open && (not (has_open_body t)) && t.reads_left = reads_left then (
    t.is_cut <- true ;
    t.in_body <- true ) ;
  match operation with
  | `Close _ ->
      t.is_sent <- true ;
      if Option.is_none t.finishing then
        if is_websocket t then (
          finish t ;
          (* messages after this one don't matter anymore *)
          Server.shutdown t.connection )
        else if t.in_body then finish t ;
      operation
  | _ ->
      operation

let report_write_result t = Server.report_write_result t.connection

let yield_writer t = Server.yield_writer t.connection

let report_exn t = Server.report_exn t.connection

(* gluten asks this after the last response, to know if it can tell the client *)
let is_closed t = t.is_sent || Server.is_closed t.connection

let shutdown t = Server.shutdown t.connection

let handle ~request_handler ~error_handler address socket =
  let request = ref None in
  let connection =
    Server.create_upgradable
      ~protocol:(module Httpun.Server_connection)
      ~create:
        (Httpun.Server_connection.create ~error_handler:(error_handler address))
      (fun ({reqd; _} as upgradable) ->
        request := Some reqd ;
        request_handler address upgradable )
  in
  let t =
    { connection
    ; socket
    ; request
    ; in_body= false
    ; is_cut= false
    ; headers_size= 0
    ; messages= 0
    ; reads_left= reads_per_turn
    ; is_sent= false
    ; finishing= None }
  in
  Lwt.finalize
    (fun () ->
      Gluten_lwt_unix.Server.create_connection_handler
        ~read_buffer_size:Httpun.Config.default.read_buffer_size
        ~protocol:
          ( module struct
            type nonrec t = t

            let next_read_operation = next_read_operation

            let read = read

            let read_eof = read_eof

            let yield_reader = yield_reader

            let next_write_operation = next_write_operation

            let report_write_result = report_write_result

            let yield_writer = yield_writer

            let report_exn = report_exn

            let is_closed = is_closed

            let shutdown = shutdown
          end )
        t address socket )
    (fun () ->
      Option.iter Lwt.cancel t.finishing ;
      Lwt.return_unit )
