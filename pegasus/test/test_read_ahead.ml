(* what's kept for responses has to stay within the limit, and drop what waited longest *)

open Pegasus
open Util

let dropped = ref []

let create name =
  Read_ahead.create ~drop:(fun () -> dropped := name :: !dropped)

let check what ~size names =
  Alcotest.(check (list string)) (what ^ ", dropped") names (List.rev !dropped) ;
  Alcotest.(check int) (what ^ ", size") size !Read_ahead.total_size ;
  dropped := []

let with_limit size f () =
  let default = !Read_ahead.max_total_size in
  Read_ahead.max_total_size := size ;
  dropped := [] ;
  Fun.protect f ~finally:(fun () -> Read_ahead.max_total_size := default) ;
  Alcotest.(check int) "left" 0 (Hashtbl.length Read_ahead.kept)

let test_oldest =
  with_limit 100 (fun () ->
      let a = create "a" and b = create "b" and c = create "c" in
      Read_ahead.keep a 40 ;
      Read_ahead.keep b 40 ;
      check "fits" ~size:80 [] ;
      Read_ahead.keep a 40 ;
      Read_ahead.keep c 40 ;
      check "used again" ~size:80 ["b"] ;
      Read_ahead.keep b 100 ;
      check "several" ~size:100 ["a"; "c"] ;
      Read_ahead.keep b 0 ;
      Read_ahead.keep b 0 ;
      check "nothing left" ~size:0 [] ;
      (* it was dropped *)
      Read_ahead.keep a 0 ;
      check "dropped" ~size:0 [] )

(* or it could never be sent *)
let test_too_large =
  with_limit 100 (fun () ->
      let a = create "a" and b = create "b" in
      Read_ahead.keep a 500 ;
      check "alone" ~size:500 [] ;
      Read_ahead.keep a 500 ;
      check "still there" ~size:500 [] ;
      Read_ahead.keep b 1 ;
      check "makes room" ~size:1 ["a"] ;
      Read_ahead.keep a 500 ;
      check "again" ~size:500 ["b"] ;
      Read_ahead.keep a 0 )

let () =
  let test name f = Alcotest.test_case name `Quick f in
  Alcotest.run "read ahead"
    [ ( "what's dropped"
      , [ test "the oldest" test_oldest
        ; test "more than the limit" test_too_large
        ] ) ]
