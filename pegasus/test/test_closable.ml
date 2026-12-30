(* things that are closed while nobody uses them *)

open Alcotest
open Pegasus
module Closable = Util.Closable

(* closing can't fail, so these are kept until the end *)
let problems = ref []

let run_lwt f () =
  problems := [] ;
  Lwt_main.run (Lwt_unix.with_timeout 30. f) ;
  check (list string) "problems" [] !problems

(* something that knows whether it's open. it can't be opened twice, nor be closed while
   it's being used *)
type thing =
  { closable: Closable.t
  ; mutable is_open: bool
  ; mutable users: int
  ; mutable times_closed: int }

let open_things = ref 0

let most_open = ref 0

let create ?(closing = Lwt.return) group : thing =
  let rec thing =
    lazy
      { closable= Closable.create group ~close
      ; is_open= false
      ; users= 0
      ; times_closed= 0 }
  and close () =
    let thing = Lazy.force thing in
    let check_unused () =
      if thing.users > 0 then problems := "closed while it's used" :: !problems
    in
    check_unused () ;
    let%lwt () = closing () in
    check_unused () ;
    if thing.is_open then decr open_things ;
    thing.is_open <- false ;
    thing.times_closed <- thing.times_closed + 1 ;
    Lwt.return_unit
  in
  Lazy.force thing

let use thing f =
  Closable.use thing.closable (fun () ->
      thing.users <- thing.users + 1 ;
      if not thing.is_open then (
        incr open_things ;
        thing.is_open <- true ;
        most_open := Int.max !most_open !open_things ) ;
      Lwt.finalize f (fun () ->
          check bool "stays open" true thing.is_open ;
          thing.users <- thing.users - 1 ;
          Lwt.return_unit ) )

let use_briefly thing = use thing Lwt.pause

(* uses it until the second one is called *)
let hold thing =
  let released, release = Lwt.wait () in
  let is_open = ref false in
  let used =
    use thing (fun () ->
        is_open := true ;
        released )
  in
  let finish () =
    Lwt.wakeup_later release () ;
    used
  in
  ((fun () -> !is_open), finish)

let create_group ?max_open ?max_idle ?max_wait () =
  open_things := 0 ;
  most_open := 0 ;
  Closable.create_group ?max_open ?max_idle ?max_wait ()

let count_open things = List.length (List.filter (fun t -> t.is_open) things)

let check_at_rest (group : Closable.group) =
  check int "places" 0 (List.length group.places) ;
  check int "waiting" 0 (Queue.length group.waiting) ;
  check bool "no loop for unused ones" false group.is_closing_unused ;
  check bool "no loop for the queue" false group.is_watching_queue

let test_unused () =
  let group = create_group ~max_idle:0.2 () in
  let busy = create group and quiet = create group in
  let%lwt () = use_briefly quiet in
  let until = Unix.gettimeofday () +. 0.6 in
  let rec keep_using () =
    if Unix.gettimeofday () > until then Lwt.return_unit
    else
      let%lwt () = use_briefly busy in
      let%lwt () = Lwt_unix.sleep 0.02 in
      keep_using ()
  in
  let%lwt () = keep_using () in
  check int "one was closed" 1 quiet.times_closed ;
  check int "the other wasn't" 0 busy.times_closed ;
  let%lwt () = use_briefly quiet in
  check bool "it's opened again" true quiet.is_open ;
  (* however long it takes *)
  let _, finish = hold busy in
  let%lwt () = Lwt_unix.sleep 0.6 in
  check int "the unused one was closed again" 2 quiet.times_closed ;
  check bool "the used one is open" true busy.is_open ;
  let%lwt () = finish () in
  let%lwt () = Lwt_unix.sleep 0.6 in
  check int "all are closed" 0 !open_things ;
  check_at_rest group ;
  let%lwt () = use_briefly quiet in
  let%lwt () = Lwt_unix.sleep 0.6 in
  check int "also after a pause" 3 quiet.times_closed ;
  check_at_rest group ;
  Lwt.return_unit

let test_always_open () =
  let group = create_group () in
  let things = List.init 200 (fun _ -> create group) in
  let%lwt () = Lwt_list.iter_p use_briefly things in
  let%lwt () = Lwt_unix.sleep 0.1 in
  check int "all of them" 200 (count_open things) ;
  check bool "no loop" false group.is_closing_unused ;
  let%lwt () = Closable.end_ (List.hd things).closable in
  check int "but one" 199 (count_open things) ;
  Lwt.return_unit

(* the one that nobody has used for the longest time makes room *)
let test_too_many () =
  let group = create_group ~max_open:3 ~max_idle:60. () in
  let things = List.init 5 (fun _ -> create group) in
  let is_open () = List.map (fun thing -> thing.is_open) things in
  let use_nth n =
    let%lwt () = Lwt_unix.sleep 0.002 in
    use_briefly (List.nth things n)
  in
  let%lwt () = Lwt_list.iter_s use_nth [0; 1; 2] in
  check (list bool) "three" [true; true; true; false; false] (is_open ()) ;
  let%lwt () = use_nth 0 in
  let%lwt () = use_nth 3 in
  check (list bool) "instead of the second"
    [true; false; true; true; false]
    (is_open ()) ;
  (* it was used before the others, but it's still being used *)
  let _, finish = hold (List.nth things 2) in
  let%lwt () = Lwt_list.iter_s use_nth [0; 3; 4; 1] in
  check (list bool) "not the one that's used"
    [false; true; true; false; true]
    (is_open ()) ;
  let%lwt () = finish () in
  check int "never more" 3 !most_open ;
  Lwt.return_unit

(* when all of them are used, others wait in the order they came in *)
let test_queue () =
  let group = create_group ~max_open:2 ~max_idle:60. ~max_wait:60. () in
  let first = create group and second = create group in
  let _, finish_first = hold first and _, finish_second = hold second in
  let order = ref [] in
  let waiting =
    List.init 5 (fun i ->
        use (create group) (fun () ->
            order := i :: !order ;
            Lwt.pause () ) )
  in
  let%lwt () = Lwt_unix.sleep 0.05 in
  check (list int) "all wait" [] !order ;
  (* but not for something that's open already *)
  let%lwt () = use_briefly first in
  check (list int) "still" [] !order ;
  let%lwt () = finish_first () in
  let%lwt () = Lwt.join waiting in
  check (list int) "in order" [4; 3; 2; 1; 0] !order ;
  check int "never more" 2 !most_open ;
  finish_second ()

(* if nobody finishes, there have to be more than that, or everybody would wait for
   them *)
let test_stuck () =
  let group = create_group ~max_open:2 ~max_idle:0.2 ~max_wait:0.1 () in
  let held = List.init 2 (fun _ -> hold (create group)) in
  let others = List.init 3 (fun _ -> hold (create group)) in
  let count () =
    List.length (List.filter (fun (is_open, _) -> is_open ()) others)
  in
  check int "none at first" 0 (count ()) ;
  let%lwt () = Lwt_unix.sleep 0.15 in
  check int "then one" 1 (count ()) ;
  let%lwt () = Lwt_unix.sleep 0.1 in
  check int "after the other" 2 (count ()) ;
  let%lwt () = Lwt_unix.sleep 0.1 in
  check int "all" 3 (count ()) ;
  (* someone new has to wait until there are fewer again *)
  let is_open, finish = hold (create group) in
  let%lwt () = Lwt_list.iter_s (fun (_, finish) -> finish ()) others in
  let%lwt () = Lwt_unix.sleep 0.05 in
  check bool "not as long as two are held" false (is_open ()) ;
  let%lwt () = Lwt_list.iter_s (fun (_, finish) -> finish ()) held in
  let%lwt () = finish () in
  let%lwt () = Lwt_unix.sleep 0.5 in
  check int "all are closed" 0 !open_things ;
  check_at_rest group ;
  Lwt.return_unit

(* somebody who has one and needs another *)
let test_nested () =
  let group = create_group ~max_open:2 ~max_idle:60. ~max_wait:0.05 () in
  let things = Array.init 6 (fun _ -> create group) in
  let%lwt () =
    Lwt_list.iter_p
      (fun i ->
        use things.(i) (fun () ->
            let%lwt () = Lwt.pause () in
            let%lwt () = use_briefly things.(i) in
            use_briefly things.((i + 1) mod 6) ) )
      (List.init 6 Fun.id)
  in
  Lwt.return_unit

let test_used_while_closing () =
  let group = create_group ~max_open:1 ~max_idle:60. () in
  let closing, close = Lwt.wait () in
  let thing = create ~closing:(fun () -> closing) group in
  let other = create group in
  let%lwt () = use_briefly thing in
  let other_used = use_briefly other in
  (* it's being closed for the other one, so these wait for both *)
  let again = List.init 3 (fun _ -> use_briefly thing) in
  let%lwt () = Lwt_unix.sleep 0.05 in
  check bool "nobody goes on" true
    (List.for_all Lwt.is_sleeping (other_used :: again)) ;
  Lwt.wakeup_later close () ;
  let%lwt () = Lwt.join (other_used :: again) in
  check int "closed once" 1 thing.times_closed ;
  check int "one at a time" 1 !most_open ;
  Lwt.return_unit

let test_failures () =
  let group = create_group ~max_open:1 ~max_idle:60. () in
  let broken = create ~closing:(fun () -> Lwt.fail Not_found) group in
  let%lwt () = use_briefly broken in
  let%lwt () =
    match%lwt use broken (fun () -> Lwt.fail Exit) with
    | () ->
        fail "should have failed"
    | exception Exit ->
        Lwt.return_unit
  in
  let%lwt () =
    match%lwt use broken (fun () -> raise Exit) with
    | () ->
        fail "should have failed"
    | exception Exit ->
        Lwt.return_unit
  in
  (* its place is free again, although it couldn't be closed *)
  let%lwt () = use_briefly (create group) in
  check int "waiting" 0 (Queue.length group.waiting) ;
  Lwt.return_unit

(* someone who gives up doesn't leave anything behind *)
let test_canceled () =
  let group = create_group ~max_open:1 ~max_idle:0.1 ~max_wait:0.05 () in
  let first = create group and second = create group in
  let _, finish = hold first in
  let waiting = use_briefly second in
  Lwt.cancel waiting ;
  let used = use second (fun () -> Lwt_unix.sleep 60.) in
  let%lwt () = Lwt_unix.sleep 0.1 in
  Lwt.cancel used ;
  let%lwt () =
    match%lwt used with
    | () ->
        fail "should have been canceled"
    | exception Lwt.Canceled ->
        Lwt.return_unit
  in
  let%lwt () = finish () in
  let%lwt () = waiting in
  let%lwt () = Lwt_unix.sleep 0.3 in
  check int "all are closed" 0 !open_things ;
  check_at_rest group ;
  Lwt.return_unit

let is_ended used =
  match%lwt used with
  | () ->
      Lwt.return_false
  | exception Closable.Ended ->
      Lwt.return_true

let test_end () =
  let group = create_group ~max_open:1 ~max_idle:60. ~max_wait:60. () in
  let thing = create group in
  let _, finish = hold thing in
  let ended = Closable.end_ thing.closable in
  let again = Closable.end_ thing.closable in
  let%lwt () = Lwt.pause () in
  check bool "waits for its user" true (thing.is_open && Lwt.is_sleeping ended) ;
  let%lwt refused = is_ended (use_briefly thing) in
  check bool "nobody else can use it" true refused ;
  let%lwt () = finish () in
  let%lwt () = Lwt.join [ended; again] in
  check bool "closed" false thing.is_open ;
  check int "once" 1 thing.times_closed ;
  let%lwt refused = is_ended (use_briefly thing) in
  check bool "for good" true refused ;
  (* one that waits for a place *)
  let other = create group and waiting = create group in
  let _, finish = hold other in
  let used = is_ended (use_briefly waiting) in
  let ended = Closable.end_ waiting.closable in
  let%lwt () = finish () in
  let%lwt refused = used in
  check bool "not opened anymore" true refused ;
  let%lwt () = ended in
  (* one that nobody has used *)
  let%lwt () = Closable.end_ (create group).closable in
  let%lwt () = Closable.end_ other.closable in
  check int "places" 0 (List.length group.places) ;
  Lwt.return_unit

let test_random () =
  let random = Random.State.make [|4|] in
  let group = create_group ~max_open:5 ~max_idle:0.05 ~max_wait:0.5 () in
  let pause () =
    if Random.State.int random 3 = 0 then
      Lwt_unix.sleep (Random.State.float random 0.004)
    else Lwt.pause ()
  in
  let things = Array.init 40 (fun _ -> create ~closing:pause group) in
  let uses = ref 0 in
  let rec go n =
    if n = 0 then Lwt.return_unit
    else
      let thing = things.(Random.State.int random 40) in
      let%lwt () =
        use thing (fun () ->
            incr uses ;
            let%lwt () = pause () in
            if Random.State.bool random then use thing pause
            else Lwt.return_unit )
      in
      let%lwt () =
        if Random.State.int random 20 = 0 then
          Lwt_unix.sleep (Random.State.float random 0.1)
        else Lwt.return_unit
      in
      go (n - 1)
  in
  let%lwt () = Lwt_list.iter_p go (List.init 30 (Fun.const 200)) in
  check int "uses" 6000 !uses ;
  check int "never more" 5 !most_open ;
  let%lwt () = Lwt_unix.sleep 0.7 in
  check int "all are closed" 0 !open_things ;
  check_at_rest group ;
  Lwt.return_unit

let () =
  let test name f = (name, `Quick, run_lwt f) in
  run "closable"
    [ ( "closing"
      , [ test "unused" test_unused
        ; test "always open" test_always_open
        ; test "too many" test_too_many
        ; test "used while closing" test_used_while_closing
        ; test "for good" test_end ] )
    ; ( "waiting"
      , [ test "queue" test_queue
        ; test "stuck" test_stuck
        ; test "nested" test_nested ] )
    ; ( "problems"
      , [ test "failures" test_failures
        ; test "canceled" test_canceled
        ; test "random" test_random ] ) ]
