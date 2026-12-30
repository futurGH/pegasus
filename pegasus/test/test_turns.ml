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
  check int "nobody has a turn" 0 (List.length turns.running) ;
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

(* the owners in a group share its place *)
let test_groups () =
  let turns = Turns.create ~max:2 in
  let started = ref [] in
  (* each has something to do for a while, and then more *)
  let start (owner, group) ~times =
    let turn = Turns.create_turn turns ~owner ~group in
    let rec go i =
      let%lwt () = Turns.start turn in
      started := owner :: !started ;
      let%lwt () = Lwt.pause () in
      Turns.stop turn ;
      if i = times then Lwt.return_unit else go (i + 1)
    in
    go 1
  in
  let many =
    List.init 20 (fun i -> start (Printf.sprintf "a%d" i, "a") ~times:3)
  in
  let single = start ("b", "b") ~times:3 in
  let pair = List.map (fun owner -> start (owner, "c") ~times:2) ["c1"; "c2"] in
  let%lwt () = Lwt.join ((single :: many) @ pair) in
  let started = List.rev !started in
  let places owner =
    List.mapi (fun i other -> (i, other)) started
    |> List.filter (fun (_, other) -> other = owner)
    |> List.map fst
  in
  List.iter
    (fun (owner, last) ->
      let place = Option.get (Mist.Util.last (places owner)) in
      if place > last then
        failf "%s was done after %d others, not %d: %s" owner place last
          (String.concat " " started) )
    [("b", 12); ("c1", 15); ("c2", 15)] ;
  (* the ones in the large group are in turns as well *)
  let first =
    List.filter (String.starts_with ~prefix:"a") started |> List.take 20
  in
  check int "each of them once, and then again" 20
    (List.length (List.sort_uniq compare first)) ;
  nothing_left turns ;
  Lwt.return_unit

(* some turns are always left for others *)
let test_limits () =
  let turns = Turns.create_with_limits ~max:4 ~max_of_owner:2 ~max_of_group:3 in
  let started = ref [] in
  let start (owner, group) =
    let turn = Turns.create_turn turns ~owner ~group in
    Lwt.async (fun () ->
        let%lwt () = Turns.start turn in
        started := owner :: !started ;
        Lwt.return_unit ) ;
    turn
  in
  let check_started = Fun.flip check_started started in
  let first = List.map start [("a1", "a"); ("a1", "a"); ("a1", "a")] in
  let%lwt () = check_started "two of an owner" ["a1"; "a1"] in
  let more = List.map start [("a2", "a"); ("a2", "a"); ("a3", "a")] in
  let%lwt () = check_started "three of a group" ["a1"; "a1"; "a2"] in
  check bool "nobody could start" false (Turns.is_wanted (List.nth more 1)) ;
  check bool "one could" true (Turns.is_wanted (List.hd first)) ;
  let other = start ("b", "b") in
  let%lwt () = check_started "one is left" ["a1"; "a1"; "a2"; "b"] in
  let another = start ("c", "c") in
  started := [] ;
  let%lwt () = check_started "now there's none" [] in
  check bool "wanted by another one" true (Turns.is_wanted other) ;
  Turns.stop (List.hd first) ;
  let%lwt () = check_started "another one" ["c"] in
  Turns.stop other ;
  let%lwt () = check_started "the next one of the group" ["c"; "a2"] in
  Turns.stop (List.hd more) ;
  let%lwt () = check_started "and the last ones" ["c"; "a2"; "a3"] in
  Turns.stop (List.nth first 1) ;
  let%lwt () = check_started "of all" ["c"; "a2"; "a3"; "a1"] in
  List.iter Turns.stop ((another :: first) @ more) ;
  nothing_left turns ;
  Lwt.return_unit

(* whoever keeps a turn without needing it learns that others do *)
let test_wanted () =
  let turns = Turns.create ~max:2 in
  let create owner = Turns.create_turn turns ~owner in
  let a = create "a" and b = create "b" in
  let%lwt () = Turns.start a in
  let wanted = Turns.until_wanted a in
  let%lwt () = Turns.start b in
  let%lwt () = settle () in
  check bool "there's room" true (Lwt.is_sleeping wanted) ;
  (* this one has to wait for b, whatever a does *)
  let b2 = create "b" in
  let waiting = Turns.start b2 in
  let%lwt () = settle () in
  check bool "not by b" true (Lwt.is_sleeping wanted) ;
  check bool "b is, though" true (Turns.is_wanted b) ;
  let c = create "c" in
  let last = Turns.start c in
  let%lwt () = settle () in
  check bool "by c" false (Lwt.is_sleeping wanted) ;
  let%lwt () = wanted in
  Turns.stop a ;
  let%lwt () = last in
  check bool "c isn't" false (Turns.is_wanted c) ;
  Turns.stop b ;
  let%lwt () = waiting in
  check bool "nobody waits now" false (Turns.is_wanted b2) ;
  (* it's fine to stop waiting for that *)
  let waiting = Turns.until_wanted c in
  Lwt.cancel waiting ;
  Turns.stop b2 ;
  Turns.stop c ;
  Turns.stop c ;
  nothing_left turns ;
  Lwt.return_unit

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
            check
              (list (pair string string))
              "has its turn"
              [("a", "a")]
              turns.running ;
            step item ;
            Lwt.pause () ) )
  in
  let%lwt () = settle () in
  check (list string) "waits for more" ["first"] !steps ;
  check int "without a turn" 0 (List.length turns.running) ;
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

(* someone who can't start in time isn't in anyone's way *)
let test_max_wait () =
  let turns = Turns.create_with_limits ~max:2 ~max_of_owner:1 ~max_of_group:2 in
  let turn owner = Turns.create_turn turns ~owner ~group:"g" in
  let start ?max_wait owner =
    let turn = turn owner in
    let%lwt started =
      try%lwt
        let%lwt () = Turns.start ?max_wait turn in
        Lwt.return_true
      with Turns.Waited_too_long -> Lwt.return_false
    in
    Lwt.return (turn, started)
  in
  let%lwt a, started = start "a" ~max_wait:0. in
  check bool "doesn't have to wait" true started ;
  let%lwt b, _ = start "b" in
  let late = start "a" ~max_wait:0.05 in
  let patient = start "c" ~max_wait:10. in
  check int "one of an owner" 1 (Turns.count_waiting turns ~owner:"a") ;
  check int "two of the group" 2 (Turns.count_waiting_in_group turns ~group:"g") ;
  check int "another group" 0 (Turns.count_waiting_in_group turns ~group:"a") ;
  let%lwt late, started = late in
  check bool "too late" false started ;
  check int "not waiting anymore" 0 (Turns.count_waiting turns ~owner:"a") ;
  check int "one is left" 1 (Turns.count_waiting_in_group turns ~group:"g") ;
  (* it has nothing to give back *)
  Turns.stop late ;
  let%lwt () = settle () in
  check bool "still has to wait" true (Lwt.is_sleeping patient) ;
  Turns.stop a ;
  let%lwt c, started = patient in
  check bool "in time" true started ;
  Turns.stop b ;
  Turns.stop c ;
  let%lwt last, started = start "a" ~max_wait:0. in
  check bool "again" true started ;
  (* one that gets its turn at the moment when it gives up either has it or doesn't *)
  let%lwt () =
    Lwt_list.iter_s
      (fun _ ->
        let next = start "a" ~max_wait:0.002 in
        let%lwt () = Lwt_unix.sleep 0.002 in
        Turns.stop last ;
        let%lwt next, started = next in
        check bool "counts" started next.is_running ;
        check int "running"
          (if started then 1 else 0)
          (List.length turns.running) ;
        Turns.stop next ;
        Turns.start last )
      (List.init 50 Fun.id)
  in
  Turns.stop last ; nothing_left turns ; Lwt.return_unit

let () =
  let test name f = test_case name `Quick (fun () -> Lwt_main.run (f ())) in
  run "turns"
    [ ( "turns"
      , [ test "order" test_order
        ; test "many from one owner" test_many_from_one
        ; test "groups" test_groups
        ; test "limits" test_limits
        ; test "wanted" test_wanted
        ; test "waiting too long" test_max_wait
        ; test "errors" test_errors
        ; test "waiting" test_waiting
        ; test "many" test_many ] ) ]
