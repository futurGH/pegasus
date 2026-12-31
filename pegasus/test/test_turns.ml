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

let () =
  let test name f = test_case name `Quick (fun () -> Lwt_main.run (f ())) in
  run "turns"
    [ ( "turns"
      , [ test "order" test_order
        ; test "groups" test_groups
        ; test "limits" test_limits
        ] ) ]
