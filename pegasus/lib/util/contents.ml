(* what's in a file, a bit at a time, because it can be too large for the memory. whoever
   gets one has to close it in the end *)
type t =
  { size: int
  ; read: unit -> string option Lwt.t  (** the next part, none at the end *)
  ; close: unit -> unit Lwt.t  (** can be called again *) }

exception Wrong_size

let () =
  Printexc.register_printer (function
    | Wrong_size ->
        Some "a file isn't as large as expected"
    | _ ->
        None )

let chunk_size = 64 * 1024

(* larger parts than the ones that arrive over a connection, for example. it isn't worth it to
   write each of those to a file *)
let gather (parts : bytes Lwt_seq.t) : bytes Lwt_seq.t =
  let buffer = Buffer.create 4096 in
  let rec next parts () =
    match%lwt parts () with
    | Lwt_seq.Cons (part, rest) ->
        Buffer.add_bytes buffer part ;
        if Buffer.length buffer < chunk_size then next rest () else take rest
    | Nil when Buffer.length buffer = 0 ->
        Lwt.return Lwt_seq.Nil
    | Nil ->
        take Lwt_seq.empty
  and take rest =
    let part = Buffer.to_bytes buffer in
    (* it could've grown a lot *)
    Buffer.reset buffer ;
    Lwt.return (Lwt_seq.Cons (part, next rest))
  in
  next parts

(* an open file. what was started is finished before the file is closed, even if nobody
   waits for it anymore. otherwise it could happen to another file, which the system gives
   the same number *)
module Open_file = struct
  type t = {fd: Lwt_unix.file_descr; lock: Lwt_mutex.t}

  let of_fd fd = {fd; lock= Lwt_mutex.create ()}

  let use {fd; lock} (f : Lwt_unix.file_descr -> 'a Lwt.t) : 'a Lwt.t =
    Lwt_mutex.with_lock lock (fun () -> Lwt.no_cancel (f fd))

  let close file : unit Lwt.t =
    use file (fun fd ->
        if Lwt_unix.state fd = Closed then Lwt.return_unit
        else Lwt_unix.close fd )
end

(* in seconds. nothing stays open for longer than this for someone who doesn't go on
   reading. it's opened again once they do *)
let unread_timeout = ref 30

(* raises Unix_error if it can't be opened. if the file is replaced or deleted before all of
   it was read, reading the rest can fail *)
let of_path path : t Lwt.t =
  let open_file () =
    let%lwt fd = Lwt_unix.openfile path [O_RDONLY; O_CLOEXEC] 0 in
    let file = Open_file.of_fd fd in
    match%lwt Open_file.use file Lwt_unix.fstat with
    | {st_size; st_mtime; _} ->
        Lwt.return (file, (st_size, st_mtime))
    | exception exn ->
        let%lwt () = Open_file.close file in
        Lwt.reraise exn
  in
  let%lwt file, ((size, _) as version) = open_file () in
  let current = ref (Some file) and is_closed = ref false in
  let pause () =
    match !current with
    | Some file ->
        current := None ;
        Open_file.close file
    | None ->
        Lwt.return_unit
  in
  let timer = Lwt_timeout.create !unread_timeout (fun () -> Lwt.async pause) in
  Lwt_timeout.start timer ;
  let close () =
    is_closed := true ;
    Lwt_timeout.stop timer ;
    pause ()
  in
  let go_on () =
    let%lwt file, now = open_file () in
    if now = version && not !is_closed then (
      current := Some file ;
      Lwt.return file )
    else
      let%lwt () = Open_file.close file in
      Lwt.fail_with "the file was closed, or isn't the same anymore"
  in
  let offset = ref 0 in
  let read () =
    if !offset = size then Lwt.return_none
    else (
      Lwt_timeout.stop timer ;
      let%lwt file =
        match !current with Some file -> Lwt.return file | None -> go_on ()
      in
      let buffer = Bytes.create (min chunk_size (size - !offset)) in
      match%lwt
        Open_file.use file (fun fd ->
            Lwt_unix.pread fd buffer ~file_offset:!offset 0
              (Bytes.length buffer) )
      with
      | 0 ->
          Lwt.return_none
      | length ->
          offset := !offset + length ;
          (* whoever gets it can take a while with the last part *)
          let%lwt () =
            if !offset = size then close ()
            else (
              if not !is_closed then Lwt_timeout.start timer ;
              Lwt.return_unit )
          in
          Lwt.return_some (Bytes.sub_string buffer 0 length) )
  in
  Lwt.return {size; read; close}

(* reads the first part already. if that fails, they're closed, and it's still possible to
   do something else *)
let start_reading {size; read; close} : t Lwt.t =
  let first () =
    match%lwt read () with
    | None when size > 0 ->
        Lwt.fail Wrong_size
    | part ->
        Lwt.return part
  in
  match%lwt first () with
  | part ->
      let first = ref part in
      let read () =
        match !first with
        | Some part ->
            first := None ;
            Lwt.return_some part
        | None ->
            read ()
      in
      Lwt.return {size; read; close}
  | exception exn ->
      let%lwt () = close () in
      Lwt.reraise exn

(* raises Wrong_size if it doesn't have [size] bytes. a large file doesn't hold up everything
   else, even if nothing has to be waited for *)
let iter (f : string -> unit Lwt.t) {size; read; _} : unit Lwt.t =
  let rec from offset =
    match%lwt read () with
    | Some part when offset + String.length part <= size ->
        let%lwt () = f part in
        let%lwt () = Lwt.pause () in
        from (offset + String.length part)
    | None when offset = size ->
        Lwt.return_unit
    | _ ->
        Lwt.fail Wrong_size
  in
  from 0

(* for sending it somewhere else. like [iter], but closes it at the end *)
let to_stream {size; read; close} : string Lwt_stream.t =
  let left = ref size in
  Lwt_stream.from (fun () ->
      match%lwt read () with
      | Some part when String.length part <= !left ->
          left := !left - String.length part ;
          Lwt.return_some part
      | None when !left = 0 ->
          let%lwt () = close () in
          Lwt.return_none
      | _ ->
          Lwt.fail Wrong_size )

(* for ones that aren't too large *)
let to_bytes contents : bytes Lwt.t =
  let bytes = Bytes.create contents.size in
  let offset = ref 0 in
  let%lwt () =
    iter
      (fun part ->
        let length = String.length part in
        Bytes.blit_string part 0 bytes !offset length ;
        offset := !offset + length ;
        Lwt.return_unit )
      contents
  in
  Lwt.return bytes
