(* what's on its way from one place to another. whoever sends or gets it can be slow, and it
   can be too large for the memory, so nothing else should have to wait for it or keep all
   of it. most are small, and stay in memory. larger ones go into a temporary file.

   nobody else can open such a file, and it's gone once it's closed, also if the server
   stops. it only has a name if it's supposed to become a regular file, and can be left
   over then *)

type file = {open_file: Contents.Open_file.t; mutable name: string option}

type place = Memory of Buffer.t | Disk of file

type t =
  { dir: string
  ; prefix: string
  ; has_name: bool
  ; mutable place: place
  ; mutable size: int
  ; mutable checked_size: int
        (** there was enough space on the disk for this much of it *)
  ; mutable hash: Digestif.SHA256.ctx option
  ; mutable is_closed: bool
  ; mutable on_close: (unit -> unit) list }

exception No_space

let () =
  Printexc.register_printer (function
    | No_space ->
        Some "there isn't enough disk space"
    | _ ->
        None )

let explain_full_disk f =
  try%lwt f () with Unix.Unix_error (ENOSPC, _, _) -> Lwt.fail No_space

let mb = 1024 * 1024

(* the same as for most requests *)
let max_in_memory = ref (150 * 1024)

(* what has to stay free for everything else *)
let spare_space = ref (100 * mb)

(* how many bytes can still be written to the disk that a path is on, or max_int if it
   doesn't say *)
external free_space : string -> int = "pegasus_free_space"

(* for a folder that might not have been made yet *)
let rec free_space_for dir =
  try free_space dir
  with Unix.Unix_error (ENOENT, _, _) when Filename.dirname dir <> dir ->
    free_space_for (Filename.dirname dir)

(* raises No_space if there isn't enough for [size] more bytes *)
let check_space {dir; _} size : unit Lwt.t =
  let%lwt free = Lwt_preemptive.detach free_space_for dir in
  if free >= size + !spare_space then Lwt.return_unit
  else (
    Logs.err (fun m ->
        m
          "there isn't enough disk space for a file: %d MB are free, and %d MB \
           have to stay free"
          (free / mb) (!spare_space / mb) ) ;
    Lwt.fail No_space )

(* ones that stay in memory don't need any, unless they'll be saved here *)
let needs_space {has_name; _} size = has_name || size > !max_in_memory

(* raises No_space if there isn't enough for a file that will have [size] bytes. nothing was
   written to it yet *)
let expect t size : unit Lwt.t =
  if needs_space t size then (
    let%lwt () = check_space t size in
    t.checked_size <- min size mb ;
    Lwt.return_unit )
  else Lwt.return_unit

(* [dir] is made once it's needed *)
let create ?(has_name = false) ?(is_hashed = false) ~prefix dir : t =
  { dir
  ; prefix
  ; has_name
  ; place= Memory (Buffer.create 0)
  ; size= 0
  ; checked_size= 0
  ; hash= (if is_hashed then Some Digestif.SHA256.empty else None)
  ; is_closed= false
  ; on_close= [] }

(* the sha-256 of what was written so far, if it was created for that *)
let sha256 t : string = Digestif.SHA256.(to_raw_string (get (Option.get t.hash)))

let on_close t f = t.on_close <- f :: t.on_close

let check_open t = if t.is_closed then failwith "a temporary file is closed"

(* the files with a name that this process is using, from before they're made until they're
   gone. for other processes, they're locked *)
let names : (string, unit) Hashtbl.t = Hashtbl.create 16

(* only for the table, since everyone would have to wait while a slow disk does something *)
let names_lock = Mutex.create ()

let random = lazy (Random.State.make_self_init ())

let new_name ~dir ~prefix =
  let rec find () =
    let bits () = Random.State.bits (Lazy.force random) in
    let name =
      Filename.concat dir
        (Printf.sprintf "%s%08x%08x.tmp" prefix (bits ()) (bits ()))
    in
    if Hashtbl.mem names name then find ()
    else (
      Hashtbl.replace names name () ;
      name )
  in
  Mutex.protect names_lock find

let is_known name = Mutex.protect names_lock (fun () -> Hashtbl.mem names name)

let forget_name name =
  Mutex.protect names_lock (fun () -> Hashtbl.remove names name)

(* some file systems don't have locks. ocaml's F_TLOCK would keep everyone waiting while a slow
   disk does this *)
let rec lock fd =
  try Unix.lockf fd F_LOCK 0 with
  | Unix.Unix_error (EINTR, _, _) ->
      lock fd
  | Unix.Unix_error (EDEADLK, _, _) ->
      (* locks belong to processes, not threads. so if two processes each wait for a file that
         the other one is looking at, it seems like that would never end *)
      Unix.sleepf 0.001 ; lock fd
  | Unix.Unix_error _ ->
      ()

let rec new_file ~dir ~prefix ~has_name =
  let name = new_name ~dir ~prefix in
  let try_another () =
    forget_name name ;
    new_file ~dir ~prefix ~has_name
  in
  match Unix.openfile name [O_RDWR; O_CREAT; O_EXCL; O_CLOEXEC] 0o600 with
  | fd when has_name ->
      lock fd ;
      if Sys.file_exists name then (fd, Some name)
      else (
        (* another process took it for one that was left over *)
        Unix.close fd ;
        try_another () )
  | fd ->
      Fun.protect
        ~finally:(fun () -> forget_name name)
        (fun () -> try Unix.unlink name with exn -> Unix.close fd ; raise exn) ;
      (fd, None)
  | exception Unix.Unix_error (EEXIST, _, _) ->
      try_another ()
  | exception exn ->
      forget_name name ; raise exn

let open_file ~dir ~prefix ~has_name : file Lwt.t =
  let open_file () =
    Core_unix.mkdir_p dir ~perm:0o755 ;
    new_file ~dir ~prefix ~has_name
  in
  let%lwt fd, name = explain_full_disk (Lwt_preemptive.detach open_file) in
  let fd = Lwt_unix.of_unix_file_descr ~blocking:true ~set_flags:false fd in
  Lwt.return {open_file= Contents.Open_file.of_fd fd; name}

(* deletes the ones in a folder that were left over when a server stopped *)
let delete_old_ones ~prefix dir : unit Lwt.t =
  let is_old fd =
    match Unix.lockf fd F_TLOCK 0 with
    | () ->
        true
    | exception Unix.Unix_error ((EAGAIN | EACCES), _, _) ->
        false
    | exception Unix.Unix_error _ ->
        (Unix.fstat fd).st_mtime < Unix.gettimeofday () -. 3600.
  in
  let delete name =
    let name = Filename.concat dir name in
    if not (is_known name) then
      let fd = Unix.openfile name [O_RDWR; O_CLOEXEC] 0 in
      Fun.protect
        ~finally:(fun () -> Unix.close fd)
        (fun () -> if is_old fd then Unix.unlink name)
  in
  Lwt_preemptive.detach
    (fun () ->
      if Sys.file_exists dir then
        Sys.readdir dir
        |> Array.iter (fun name ->
            if String.starts_with ~prefix name then
              try delete name with Unix.Unix_error _ -> () ) )
    ()

let close_file file : unit Lwt.t =
  let%lwt () = Contents.Open_file.close file.open_file in
  match file.name with
  | Some name ->
      file.name <- None ;
      let%lwt () =
        Lwt.catch
          (fun () -> Lwt_unix.unlink name)
          (function
            | Unix.Unix_error _ -> Lwt.return_unit | exn -> Lwt.reraise exn )
      in
      forget_name name ; Lwt.return_unit
  | None ->
      Lwt.return_unit

let close t : unit Lwt.t =
  let on_close = t.on_close in
  t.is_closed <- true ;
  t.on_close <- [] ;
  List.iter (fun f -> f ()) on_close ;
  match t.place with
  | Memory _ ->
      Lwt.return_unit
  | Disk file ->
      close_file file

let write_at {open_file; _} ~offset bytes : unit Lwt.t =
  let length = Bytes.length bytes in
  let rec from start =
    if start = length then Lwt.return_unit
    else
      let%lwt written =
        Contents.Open_file.use open_file (fun fd ->
            Lwt_unix.pwrite fd bytes ~file_offset:(offset + start) start
              (length - start) )
      in
      from (start + written)
  in
  explain_full_disk (fun () -> from 0)

let write t bytes : unit Lwt.t =
  check_open t ;
  let size = t.size + Bytes.length bytes in
  (* others need space too, so it can change, but it isn't worth it to look for every part *)
  let%lwt () =
    if size > t.checked_size && needs_space t size then (
      let%lwt () = check_space t (size - t.size + mb) in
      t.checked_size <- size + mb ;
      Lwt.return_unit )
    else Lwt.return_unit
  in
  let%lwt () =
    match t.place with
    | Memory buffer when size <= !max_in_memory ->
        Buffer.add_bytes buffer bytes ;
        Lwt.return_unit
    | Memory buffer ->
        let%lwt file =
          open_file ~dir:t.dir ~prefix:t.prefix ~has_name:t.has_name
        in
        t.place <- Disk file ;
        (* after a time limit, for example *)
        let%lwt () = if t.is_closed then close_file file else Lwt.return_unit in
        check_open t ;
        let%lwt () = write_at file ~offset:0 (Buffer.to_bytes buffer) in
        write_at file ~offset:t.size bytes
    | Disk file ->
        write_at file ~offset:t.size bytes
  in
  t.size <- size ;
  t.hash <-
    Option.map (fun hash -> Digestif.SHA256.feed_bytes hash bytes) t.hash ;
  Lwt.return_unit

(* a part of it that starts at [offset], which is only empty at the end *)
let read_at t offset : bytes Lwt.t =
  let length = min Contents.chunk_size (t.size - offset) in
  match t.place with
  | _ when length = 0 ->
      Lwt.return Bytes.empty
  | Memory buffer ->
      Lwt.return (Bytes.of_string (Buffer.sub buffer offset length))
  | Disk {open_file; _} -> (
      let bytes = Bytes.create length in
      match%lwt
        Contents.Open_file.use open_file (fun fd ->
            Lwt_unix.pread fd bytes ~file_offset:offset 0 length )
      with
      | 0 ->
          Lwt.fail Contents.Wrong_size
      | length ->
          Lwt.return (Bytes.sub bytes 0 length) )

(* everything that was written to it, as often as it's needed *)
let read t : bytes Lwt_seq.t =
  let rec from offset () =
    let%lwt part = read_at t offset in
    if Bytes.length part = 0 then Lwt.return Lwt_seq.Nil
    else Lwt.return (Lwt_seq.Cons (part, from (offset + Bytes.length part)))
  in
  from 0

(* the same, once. closing it doesn't close [t] *)
let contents t : Contents.t =
  let offset = ref 0 in
  let read () =
    let%lwt part = read_at t !offset in
    offset := !offset + Bytes.length part ;
    if Bytes.length part = 0 then Lwt.return_none
    else Lwt.return_some (Bytes.unsafe_to_string part)
  in
  {size= t.size; read; close= (fun () -> Lwt.return_unit)}

(* makes sure that what was written to a file survives a power cut, except on macos, where
   the disk can still have it in its cache. for a folder, that's the names of the files in
   it *)
let sync path : unit Lwt.t =
  let sync () =
    let fd = Unix.openfile path [O_RDONLY; O_CLOEXEC] 0 in
    Fun.protect
      ~finally:(fun () -> Unix.close fd)
      (fun () ->
        (* some file systems don't have this for folders *)
        try Unix.fsync fd with Unix.Unix_error (EINVAL, _, _) -> () )
  in
  Lwt_preemptive.detach sync ()

(* writes it to a regular file. that's either complete afterwards, even if the power is cut,
   or as it was before *)
let save t path : unit Lwt.t =
  let dir = Filename.dirname path in
  let move file name =
    let%lwt () =
      explain_full_disk (fun () ->
          let%lwt () = Contents.Open_file.use file.open_file Lwt_unix.fsync in
          Lwt_unix.rename name path )
    in
    file.name <- None ;
    forget_name name ;
    sync dir
  in
  match t.place with
  | Disk ({name= Some name; _} as file) when dir = t.dir ->
      move file name
  | _ ->
      let%lwt copy = open_file ~dir ~prefix:t.prefix ~has_name:true in
      Lwt.finalize
        (fun () ->
          let rec write_from offset =
            let%lwt part = read_at t offset in
            if Bytes.length part = 0 then Lwt.return_unit
            else
              let%lwt () = write_at copy ~offset part in
              write_from (offset + Bytes.length part)
          in
          let%lwt () = write_from 0 in
          move copy (Option.get copy.name) )
        (fun () -> close_file copy)
