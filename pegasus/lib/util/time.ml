let minute = 60 * 1000

let hour = 60 * minute

let day = 24 * hour

(* unix timestamp *)
let now_ms () : int = int_of_float (Unix.gettimeofday () *. 1000.)

let now_s () = int_of_float (Unix.gettimeofday ())

(* for a loop that starts over after something went wrong. for a second or two after the
   clock was set back, lwt's own timers can all go off at once. that can be what went
   wrong, so at least a part of this doesn't depend on them *)
let wait_to_start_over () =
  let%lwt () = Lwt_preemptive.detach Thread.delay 1. in
  Lwt_unix.sleep 59.

let ms_to_iso8601 ms =
  let s = float_of_int ms /. 1000. in
  Timedesc.(of_timestamp_float_s_exn s |> to_iso8601)
