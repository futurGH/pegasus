(* files for archives on their way from one server to another. whoever sends or gets one
   can be slow, and it can be too large for the memory, so nothing else should have to
   wait for them or keep all of it.

   nobody else can open such a file, and it's gone once it's closed, also if the server
   stops *)

type t = {owner: string; fd: Lwt_unix.file_descr; mutable size: int}

let chunk_size = 64 * 1024

(* at once, for each account *)
let max_files = ref 10

(* the ones that apps can't take, so that they can't get in their owner's way *)
let kept_from_apps = ref 4

let counts : (string, int) Hashtbl.t = Hashtbl.create 16

let count owner = Option.value (Hashtbl.find_opt counts owner) ~default:0

let set_count owner = function
  | 0 ->
      Hashtbl.remove counts owner
  | count ->
      Hashtbl.replace counts owner count

let open_file () : Unix.file_descr =
  let name =
    Filename.temp_file ~temp_dir:Util.Constants.data_dir ".archive-" ".tmp"
  in
  Fun.protect
    ~finally:(fun () -> Unix.unlink name)
    (fun () -> Unix.openfile name [O_RDWR; O_CLOEXEC] 0)

(* raises Rate_limit_exceeded if the account has too many *)
let take_place ~for_app owner =
  let used = count owner in
  let limit = if for_app then !max_files - !kept_from_apps else !max_files in
  if used >= limit then
    raise
      (Rate_limiter.Rate_limit_exceeded
         { limit
         ; duration_ms= Util.Time.minute
         ; remaining_points= 0
         ; ms_before_next= 10_000
         ; consumed_points= used } ) ;
  set_count owner (used + 1)

let leave_place owner = set_count owner (count owner - 1)

(* for anything else that keeps what an account sends in a file *)
let with_place ?(for_app = false) owner (f : unit -> 'a Lwt.t) : 'a Lwt.t =
  take_place ~for_app owner ;
  Lwt.finalize f (fun () -> leave_place owner ; Lwt.return_unit)

let create ?(for_app = false) owner : t Lwt.t =
  take_place ~for_app owner ;
  match%lwt Lwt_preemptive.detach open_file () with
  | fd ->
      Lwt.return
        { owner
        ; fd= Lwt_unix.of_unix_file_descr ~blocking:true ~set_flags:false fd
        ; size= 0 }
  | exception exn ->
      leave_place owner ; Lwt.reraise exn

let close {owner; fd; _} : unit Lwt.t = leave_place owner ; Lwt_unix.close fd

let with_file ?for_app owner (f : t -> 'a Lwt.t) : 'a Lwt.t =
  let%lwt file = create ?for_app owner in
  Lwt.finalize (fun () -> f file) (fun () -> close file)

let write file bytes : unit Lwt.t =
  let length = Bytes.length bytes in
  let rec from start =
    if start = length then Lwt.return_unit
    else
      let%lwt written =
        Lwt_unix.pwrite file.fd bytes ~file_offset:file.size start
          (length - start)
      in
      file.size <- file.size + written ;
      from (start + written)
  in
  from 0

(* everything that was written to it *)
let read file : bytes Lwt_seq.t =
  let rec from offset () =
    if offset >= file.size then Lwt.return Lwt_seq.Nil
    else
      let buffer = Bytes.create (Int.min chunk_size (file.size - offset)) in
      match%lwt
        Lwt_unix.pread file.fd buffer ~file_offset:offset 0
          (Bytes.length buffer)
      with
      | 0 ->
          failwith "a temporary file is shorter than it was"
      | length ->
          Lwt.return
            (Lwt_seq.Cons (Bytes.sub buffer 0 length, from (offset + length)))
  in
  from 0

(* [stream], which is written to the file as it's read *)
let save file (stream : bytes Lwt_seq.t) : bytes Lwt_seq.t =
  Lwt_seq.map_s
    (fun chunk ->
      let%lwt () = write file chunk in
      Lwt.return chunk )
    stream
