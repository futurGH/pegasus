(* files for archives on their way from one server to another. whoever sends or gets one
   can be slow, so each account can only have a few *)

module File = Util.Temp_file

type t = {owner: string; file: File.t}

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

let create ?(for_app = false) owner : t =
  take_place ~for_app owner ;
  {owner; file= File.create ~prefix:".archive-" Util.Constants.data_dir}

let close {owner; file} : unit Lwt.t = leave_place owner ; File.close file

let with_file ?for_app owner (f : File.t -> 'a Lwt.t) : 'a Lwt.t =
  let spool = create ?for_app owner in
  Lwt.finalize (fun () -> f spool.file) (fun () -> close spool)

(* [stream], which is written to the file as it's read *)
let save file (stream : bytes Lwt_seq.t) : bytes Lwt_seq.t =
  Lwt_seq.map_s
    (fun chunk ->
      let%lwt () = File.write file chunk in
      Lwt.return chunk )
    stream
