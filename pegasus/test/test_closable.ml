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

let () =
  let test name f = (name, `Quick, run_lwt f) in
  run "closable"
    [ ( "closing"
      , [ test "unused" test_unused
        ; test "too many" test_too_many
        ; test "used while closing" test_used_while_closing
        ] )
    ]
