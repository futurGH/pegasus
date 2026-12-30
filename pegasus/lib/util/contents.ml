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

(* raises Unix_error if it can't be opened *)
let of_path path : t Lwt.t =
  let%lwt fd = Lwt_unix.openfile path [O_RDONLY; O_CLOEXEC] 0 in
  let file = Open_file.of_fd fd in
  let close () = Open_file.close file in
  match%lwt Open_file.use file Lwt_unix.fstat with
  | exception exn ->
      let%lwt () = close () in
      Lwt.reraise exn
  | {st_size= size; _} ->
      let left = ref size in
      let read () =
        if !left = 0 then Lwt.return_none
        else
          let buffer = Bytes.create (min chunk_size !left) in
          match%lwt
            Open_file.use file (fun fd ->
                Lwt_unix.read fd buffer 0 (Bytes.length buffer) )
          with
          | 0 ->
              Lwt.return_none
          | length ->
              left := !left - length ;
              (* whoever gets it can take a while with the last part *)
              let%lwt () = if !left = 0 then close () else Lwt.return_unit in
              Lwt.return_some (Bytes.sub_string buffer 0 length)
      in
      Lwt.return {size; read; close}

let of_string data : t =
  let offset = ref 0 in
  let read () =
    let length = min chunk_size (String.length data - !offset) in
    if length = 0 then Lwt.return_none
    else
      let part = String.sub data !offset length in
      offset := !offset + length ;
      Lwt.return_some part
  in
  {size= String.length data; read; close= (fun () -> Lwt.return_unit)}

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
