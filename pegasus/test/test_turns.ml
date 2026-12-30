(* who gets to go on when there's a lot to do *)

open Alcotest
open Pegasus.Util

(* work that's done when the test says so. notes who has started *)
let start_work turns started owner =
  let over, stop = Lwt.wait () in
  let work =
    Turns.with_turn turns ~owner (fun turn ->
        started := owner :: !started ;
        let%lwt () = over in
        Lwt.return turn )
  in
  (work, stop)

(* everything that can go on without waiting for something else does *)
let settle () = Lwt_list.iter_s Lwt.pause (List.init 20 ignore)

let check_started name started expected =
  let%lwt () = settle () in
  check (list string) name expected (List.rev !started) ;
  Lwt.return_unit

let nothing_left (turns : Turns.t) =
  check (list string) "nobody has a turn" [] turns.running ;
  check int "nobody waits" 0 (List.length turns.waiting)

let test_order () =
  let turns = Turns.create ~max:2 in
  let started = ref [] in
  let start = start_work turns started in
  let a, stop_a = start "a" in
  let a2, stop_a2 = start "a" in
  let b, stop_b = start "b" in
  let c, stop_c = start "c" in
  let b2, stop_b2 = start "b" in
  let check_started name = check_started name started in
  let%lwt () = check_started "each owner once, two of them" ["a"; "b"] in
  Lwt.wakeup stop_b () ;
  let%lwt () = check_started "the first one that can" ["a"; "b"; "c"] in
  Lwt.wakeup stop_c () ;
  let%lwt () = check_started "skips a" ["a"; "b"; "c"; "b"] in
  Lwt.wakeup stop_a () ;
  let%lwt () = check_started "then a again" ["a"; "b"; "c"; "b"; "a"] in
  Lwt.wakeup stop_a2 () ;
  Lwt.wakeup stop_b2 () ;
  let%lwt _ = Lwt.all [a; a2; b; b2; c] in
  nothing_left turns ; Lwt.return_unit

(* someone who has a lot to do doesn't keep others waiting for all of it *)
let test_many_from_one () =
  let turns = Turns.create ~max:1 in
  let started = ref [] in
  let start = start_work turns started in
  let greedy = List.init 5 (fun _ -> start "a") in
  let other, stop_other = start "b" in
  let another, stop_another = start "c" in
  List.iter (fun (_, stop) -> Lwt.wakeup stop ()) greedy ;
  Lwt.wakeup stop_other () ;
  Lwt.wakeup stop_another () ;
  let%lwt _ = Lwt.all (other :: another :: List.map fst greedy) in
  let%lwt () =
    check_started "one of them, and then the others" started
      ["a"; "b"; "c"; "a"; "a"; "a"; "a"]
  in
  nothing_left turns ; Lwt.return_unit

let test_errors () =
  let turns = Turns.create ~max:1 in
  let fail_with f =
    match%lwt Turns.with_turn turns ~owner:"a" f with
    | exception Exit ->
        Lwt.return_unit
    | () ->
        fail "expected an error"
  in
  let%lwt () = fail_with (fun _ -> raise Exit) in
  let%lwt () = fail_with (fun _ -> Lwt.fail Exit) in
  let%lwt () =
    fail_with (fun turn -> Turns.while_waiting turn (fun () -> Lwt.fail Exit))
  in
  let%lwt () =
    fail_with (fun turn -> Turns.while_waiting turn (fun () -> raise Exit))
  in
  nothing_left turns ; Lwt.return_unit

(* whoever waits for someone else doesn't keep others from going on *)
let test_waiting () =
  let turns = Turns.create ~max:1 in
  let arrived, arrive = Lwt.wait () in
  let steps = ref [] in
  let step name = steps := name :: !steps in
  let stream : string Lwt_seq.t =
   fun () ->
    Lwt.return
      (Lwt_seq.Cons
         ( "first"
         , fun () ->
             let%lwt () = arrived in
             Lwt.return (Lwt_seq.Cons ("second", Lwt_seq.empty)) ) )
  in
  let reader =
    Turns.with_turn turns ~owner:"a" (fun turn ->
        Turns.while_reading turn stream
        |> Lwt_seq.iter_s (fun item ->
            (* nobody else is doing anything while this is *)
            check (list string) "has its turn" ["a"] turns.running ;
            step item ;
            Lwt.pause () ) )
  in
  let%lwt () = settle () in
  check (list string) "waits for more" ["first"] !steps ;
  check (list string) "without a turn" [] turns.running ;
  let other, stop = start_work turns steps "b" in
  let%lwt () = settle () in
  Lwt.wakeup arrive () ;
  let%lwt () = settle () in
  check (list string) "has to wait for the other one now" ["b"; "first"] !steps ;
  Lwt.wakeup stop () ;
  let%lwt () = reader in
  let%lwt _ = other in
  check (list string) "all of it" ["second"; "b"; "first"] !steps ;
  nothing_left turns ;
  Lwt.return_unit

(* many at once *)
let test_many () =
  let turns = Turns.create ~max:3 in
  let running = Hashtbl.create 3 in
  let work i =
    let owner = string_of_int (i mod 7) in
    Turns.with_turn turns ~owner (fun turn ->
        let step () =
          check bool "only once" false (Hashtbl.mem running owner) ;
          Hashtbl.replace running owner () ;
          check bool "not too many" true (Hashtbl.length running <= 3) ;
          let%lwt () = Lwt_list.iter_s Lwt.pause (List.init (i mod 3) ignore) in
          Hashtbl.remove running owner ;
          Lwt.return_unit
        in
        let%lwt () = step () in
        let%lwt () = Turns.while_waiting turn Lwt.pause in
        step () )
  in
  let%lwt () = Lwt.join (List.init 200 work) in
  nothing_left turns ; Lwt.return_unit

let () =
  let test name f = test_case name `Quick (fun () -> Lwt_main.run (f ())) in
  run "turns"
    [ ( "turns"
      , [ test "order" test_order
        ; test "many from one owner" test_many_from_one
        ; test "errors" test_errors
        ; test "waiting" test_waiting
        ; test "many" test_many ] ) ]
