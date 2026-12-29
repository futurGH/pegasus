(* what others publish, like their keys, looked up for requests that anyone can send in
   large numbers. each is only looked up once at a time. if that failed, or if a newer one
   than what's known was asked for, that isn't done again right away *)

type 'a t =
  { cache: 'a Ttl_cache.String_cache.t
  ; settled: string option Ttl_cache.String_cache.t
        (** what isn't looked up again yet, with the error if it couldn't be *)
  ; running: (string, ('a, string) result Lwt.t) Hashtbl.t
  ; mutable changes: int  (** how often something was forgotten *) }

(* for how long something isn't looked up again if that was done on request *)
let time_after_request = 30 * 1000

(* or because it wasn't known yet. whoever asks for a newer one now mostly is the one
   that this was for *)
let time_after_first = 1000

let time_after_failure = 5 * 1000

let create cache =
  { cache
  ; settled=
      Ttl_cache.String_cache.create
        ~max_size:(8 * 1024 * 1024)
        time_after_request ()
  ; running= Hashtbl.create 16
  ; changes= 0 }

(* for when something has just changed. those who are waiting for it still get what's
   found, but nobody after them *)
let forget t key =
  Ttl_cache.String_cache.remove t.cache key ;
  Ttl_cache.String_cache.remove t.settled key ;
  Hashtbl.remove t.running key ;
  t.changes <- t.changes + 1

(* looks something up, whatever is known. [settle] is only called if it's still true *)
let look_up t ?(settle = ignore) ~look_up key : ('a, string) result Lwt.t =
  let changes = t.changes in
  let%lwt result = look_up key in
  if t.changes = changes then (
    Result.iter (Ttl_cache.String_cache.set t.cache key) result ;
    settle result ) ;
  Lwt.return result

let find t ?(skip_cache = false) ~look_up:look key : ('a, string) result Lwt.t =
  let settle result =
    let error, ttl_ms =
      match result with
      | Error error ->
          (Some error, time_after_failure)
      | Ok _ when skip_cache ->
          (None, time_after_request)
      | Ok _ ->
          (None, time_after_first)
    in
    Ttl_cache.String_cache.set t.settled key error ~ttl_ms
  in
  match
    ( Ttl_cache.String_cache.get t.cache key
    , Ttl_cache.String_cache.get t.settled key )
  with
  | Some found, _ when not skip_cache ->
      Lwt.return_ok found
  | _, Some (Some error) ->
      Lwt.return_error error
  | Some found, Some None ->
      Lwt.return_ok found
  | _ -> (
    match Hashtbl.find_opt t.running key with
    | Some lookup ->
        Lwt.no_cancel lookup
    | None ->
        let started = ref None in
        let stop_waiting () =
          (* there's another one if this was forgotten meanwhile *)
          ( match (Hashtbl.find_opt t.running key, !started) with
          | Some running, Some started when running == started ->
              Hashtbl.remove t.running key
          | _ ->
              () ) ;
          Lwt.return_unit
        in
        let lookup =
          Lwt.finalize
            (fun () -> look_up t ~settle ~look_up:look key)
            stop_waiting
        in
        if Lwt.is_sleeping lookup then (
          started := Some lookup ;
          Hashtbl.replace t.running key lookup ) ;
        Lwt.no_cancel lookup )
