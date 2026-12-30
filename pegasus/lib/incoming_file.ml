(* files that clients send in a request, for this server or for another one *)

module Turns = Util.Turns
module File = Util.Temp_file

(* while a large file is on its way, it takes up space on the disk. so there can't be many
   for the same account, and others have to wait *)
let turns =
  Turns.create_with_limits ~max:max_int ~max_of_owner:10 ~max_of_group:max_int

(* what apps send needs a turn of both kinds, so that they can't get in their owner's way.
   each of an account's apps can only have half of them, so that they can't get in each
   other's way either *)
let app_turns =
  Turns.create_with_limits ~max:max_int ~max_of_owner:3 ~max_of_group:6

(* most files are smaller than this, and never have to wait *)
let max_small_size = ref (4 * 1024 * 1024)

(* this server doesn't notice when a client leaves while it waits. so only some can wait for
   each account, half of them from the same app, and not for long. it's in seconds, and
   proxies often give up after a minute *)
let max_waiting = ref 20

let max_wait = ref 30.

let max_stall = Space.Archive.max_stall

let max_duration = Space.Archive.max_duration

let too_many () =
  Errors.too_many_requests ~retry_after:30
    "too many large files are being sent for this account at the same time. \
     try again once some of them are done"

(* waits until another large file can be received, and keeps the turn until [file] is closed *)
let take_turns ~owner ~app file : unit Lwt.t =
  let waits_until = Unix.gettimeofday () +. !max_wait in
  let take turn =
    File.on_close file (fun () -> Turns.stop turn) ;
    try%lwt Turns.start turn ~max_wait:(waits_until -. Unix.gettimeofday ())
    with Turns.Waited_too_long -> too_many ()
  in
  let%lwt () =
    match app with
    | None ->
        Lwt.return_unit
    | Some app ->
        let app = owner ^ " " ^ app in
        if
          Turns.count_waiting app_turns ~owner:app >= !max_waiting / 2
          || Turns.count_waiting_in_group app_turns ~group:owner >= !max_waiting
        then too_many () ;
        take (Turns.create_turn app_turns ~owner:app ~group:owner)
  in
  if Turns.count_waiting turns ~owner >= !max_waiting then too_many () ;
  take (Turns.create_turn turns ~owner)

(* writes a request's body to [file]. [what] it is goes into the errors, and whoever sends
   it can take up to [max_duration] seconds. [app] is the one that sends it, or none if
   it's the account's owner *)
let receive ~owner ~app ~what ~max_size ?(max_duration = !max_duration) req
    (file : File.t) : unit Lwt.t =
  Util.Http.allow_body req ~max_size ;
  let rec save ~has_turn parts =
    if (not has_turn) && file.size > !max_small_size then
      let%lwt () = take_turns ~owner ~app file in
      save ~has_turn:true parts
    else
      match%lwt parts () with
      | Lwt_seq.Nil ->
          Lwt.return_unit
      | Cons (part, rest) ->
          let%lwt () = File.write file part in
          save ~has_turn rest
  in
  try%lwt
    let%lwt () =
      match Util.Http.content_length req with
      | Some size when size <= max_size ->
          File.expect file size
      | _ ->
          Lwt.return_unit
    in
    Util.Http.body_chunks req ~what ~max_stall:!max_stall ~max_duration
    |> Util.Contents.gather |> save ~has_turn:false
  with File.No_space ->
    Errors.internal_error
      ~msg:
        (Printf.sprintf
           "this server doesn't have enough disk space for the %s right now"
           what )
      ()
