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
