module Tid = Mist.Tid

let test_create () =
  Alcotest.(check string)
    "tid" "3kztsgrxiyxje"
    (Tid.of_timestamp_ms 1723819911723L ~clockid:490)

let test_invalid_create () =
  Alcotest.check_raises "non-negative"
    (Invalid_argument "timestamp must be within range [0, 2^53)") (fun () ->
      ignore (Tid.of_timestamp_us (-1L) ~clockid:490) ) ;
  Alcotest.check_raises "too large"
    (Invalid_argument "timestamp must be within range [0, 2^53)") (fun () ->
      ignore (Tid.of_timestamp_us (Int64.shift_left 1L 53) ~clockid:490) )

let test_clockid () =
  Alcotest.check_raises "clockid too large"
    (Invalid_argument "clockid must be within range [0, 1023]") (fun () ->
      ignore (Tid.of_timestamp_ms 1723819911723L ~clockid:1024) ) ;
  Alcotest.check_raises "clockid too small"
    (Invalid_argument "clockid must be within range [0, 1023]") (fun () ->
      ignore (Tid.of_timestamp_ms 1723819911723L ~clockid:(-1)) ) ;
  (* shouldn't throw *)
  ignore (Tid.of_timestamp_ms 1723819911723L ~clockid:0) ;
  (* shouldn't throw *)
  ignore (Tid.of_timestamp_ms 1723819911723L ~clockid:1023)

let test_parse () =
  let timestamp, clockid = Tid.to_timestamp_ms "3kztrqxakokct" in
  Alcotest.(check int64) "timestamp" timestamp 1723819179066L ;
  Alcotest.(check int) "clockid" clockid 281

let test_validate () =
  let valid_tids = ["3jzfcijpj2z2a"; "7777777777777"; "3zzzzzzzzzzzz"] in
  let invalid_tids =
    [ "3jzfcijpj2z21"
    ; "0000000000000"
    ; "3jzfcijpj2z2aa"
    ; "3jzfcijpj2z2"
    ; "3jzf-cij-pj2z-2a"
    ; "zzzzzzzzzzzzz"
    ; "kjzfcijpj2z2a"
    ; "kjzfcijpj2z2a" ]
  in
  List.iter
    (fun tid -> Alcotest.(check bool) ("valid " ^ tid) true (Tid.is_valid tid))
    valid_tids ;
  List.iter
    (fun tid ->
      Alcotest.(check bool) ("invalid " ^ tid) false (Tid.is_valid tid) )
    invalid_tids

let start = 1_723_819_911_723_456

let microseconds tid = Int64.to_int (fst (Tid.to_timestamp_us tid))

(* runs [f] with a clock that only moves when [f] sets it, in microseconds *)
let with_clock f =
  let time = ref start in
  let clock = !Tid.clock in
  (Tid.clock := fun () -> float !time /. 1_000_000.) ;
  Atomic.set Tid.last_timestamp 0 ;
  Fun.protect ~finally:(fun () -> Tid.clock := clock) (fun () -> f time)

let make n = List.init n (fun _ -> Tid.now ())

let check_increasing tids =
  ignore
    (List.fold_left
       (fun last tid ->
         if not (Tid.is_valid tid) then Alcotest.failf "%s isn't valid" tid ;
         if tid <= last then Alcotest.failf "%s comes after %s" tid last ;
         tid )
       "" tids )

(* a float can't hold every microsecond, so this can be off by one *)
let check_time name expected tid =
  let time = microseconds tid in
  if abs (time - expected) > 1 then
    Alcotest.failf "%s: expected %d, got %d" name expected time

let test_now () =
  let before = Unix.gettimeofday () in
  let tid = Tid.now () in
  let after = Unix.gettimeofday () in
  let time = float (microseconds tid) /. 1_000_000. in
  Alcotest.(check bool) "valid" true (Tid.is_valid tid) ;
  Alcotest.(check bool)
    "is the current time" true
    (time >= before -. 0.00001 && time <= after +. 0.00001) ;
  check_increasing (tid :: make 100_000)

let test_clock_back () =
  with_clock (fun time ->
      let before = make 10 in
      time := !time - 30_000_000 ;
      let during = make 10 in
      check_time "stays ahead" (start + 10) (List.hd during) ;
      time := start + 1_000 ;
      let after = make 10 in
      check_time "follows the clock again" !time (List.hd after) ;
      check_increasing (before @ during @ after) )

let test_clock_far_back () =
  with_clock (fun time ->
      (* the clock was years ahead for a moment. staying there would get every commit
         refused until the next start *)
      time := start + 315_360_000_000_000 ;
      check_increasing (make 10) ;
      time := start ;
      let after = make 10 in
      check_time "follows the clock" start (List.hd after) ;
      check_increasing after ;
      (* at the limit *)
      time := microseconds (Tid.now ()) - Tid.max_ahead + 100 ;
      check_time "stays ahead" (!time + Tid.max_ahead - 99) (Tid.now ()) ;
      time := !time - 200 ;
      check_time "follows the clock again" !time (Tid.now ()) )

(* no clock should ever show these, but it has to work again afterwards *)
let test_clock_out_of_range () =
  with_clock (fun time ->
      List.iter
        (fun wrong ->
          time := wrong ;
          Alcotest.check_raises (string_of_int wrong)
            (Invalid_argument "timestamp must be within range [0, 2^53)")
            (fun () -> ignore (Tid.now ()) ) ;
          time := start ;
          check_time "works again" start (Tid.now ()) )
        [-86_400_000_000; 1 lsl 53; 1 lsl 60] )

let test_in_parallel () =
  let tids =
    List.init 4 (fun _ -> Domain.spawn (fun () -> make 20_000))
    |> List.map Domain.join
  in
  List.iter check_increasing tids ;
  let timestamps =
    List.concat tids |> List.map microseconds |> List.sort_uniq Int.compare
  in
  Alcotest.(check int)
    "all have their own timestamp" 80_000 (List.length timestamps)

let () =
  Alcotest.run "tid"
    [ ( "create"
      , [ ("create", `Quick, test_create)
        ; ("invalid timestamp", `Quick, test_invalid_create)
        ; ("invalid clockid", `Quick, test_clockid) ] )
    ; ("parse", [("parse", `Quick, test_parse)])
    ; ("validate", [("validate", `Quick, test_validate)])
    ; ( "now"
      , [ ("now", `Quick, test_now)
        ; ("clock set back", `Quick, test_clock_back)
        ; ("clock set far back", `Quick, test_clock_far_back)
        ; ("clock out of range", `Quick, test_clock_out_of_range)
        ; ("in parallel", `Quick, test_in_parallel)
        ] ) ]
