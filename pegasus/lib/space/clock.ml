(* the time, for what has to happen later. tests replace these *)

(* in milliseconds *)
let now = ref Util.Time.now_ms

(* in seconds *)
let sleep = ref Lwt_unix.sleep

let random = lazy (Random.State.make_self_init ())

(* between half of a delay and all of it, so that whatever failed at the same time isn't
   all repeated at the same time *)
let jitter =
  ref (fun delay ->
      let half = delay / 2 in
      delay - half + Random.State.int (Lazy.force random) (half + 1) )

(* other servers' clocks can be a bit ahead of this one's. a repo can't have a rev that's
   far in the future, or it couldn't change anymore until then *)
let max_skew = 5 * Util.Time.minute

let is_in_future (rev : Mist.Tid.t) =
  Int64.to_int (fst (Mist.Tid.to_timestamp_ms rev)) > !now () + max_skew
