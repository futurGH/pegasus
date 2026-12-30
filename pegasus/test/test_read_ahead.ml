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

let test_changes =
  with_limit 100 (fun () ->
      let a = create "a" and b = create "b" in
      Read_ahead.keep a 60 ;
      Read_ahead.keep a 10 ;
      Read_ahead.keep b 90 ;
      check "smaller" ~size:100 [] ;
      Read_ahead.keep b 91 ;
      check "larger" ~size:91 ["a"] ;
      Read_ahead.keep b 0 ;
      check "empty" ~size:0 [] )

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

(* compared with a simple list, the one that was used last first *)
let test_random =
  with_limit 1000 (fun () ->
      let expected = ref [] in
      let total () = List.fold_left (fun sum (_, size) -> sum + size) 0 in
      let entries =
        Array.init 20 (fun i ->
            Read_ahead.create ~drop:(fun () ->
                expected := List.remove_assoc i !expected ;
                dropped := string_of_int i :: !dropped ) )
      in
      for _ = 1 to 20_000 do
        let i = Random.int 20 and size = Random.int 300 in
        let rest = List.remove_assoc i !expected in
        let rest = if size = 0 then rest else (i, size) :: rest in
        let rec limit kept =
          if total () kept <= 1000 || List.length kept < 2 then kept
          else limit (List.take (List.length kept - 1) kept)
        in
        let rest = limit rest in
        Read_ahead.keep entries.(i) size ;
        let sort = List.sort compare in
        let without =
          if size = 0 then List.remove_assoc i !expected else !expected
        in
        expected :=
          if size = 0 then without else (i, size) :: List.remove_assoc i without ;
        Alcotest.(check (list (pair int int)))
          "kept" (sort rest) (sort !expected) ;
        Alcotest.(check int) "size" (total () rest) !Read_ahead.total_size
      done ;
      Array.iter (fun t -> Read_ahead.keep t 0) entries )

let () =
  let test name f = Alcotest.test_case name `Quick f in
  Alcotest.run "read ahead"
    [ ( "what's dropped"
      , [ test "the oldest" test_oldest
        ; test "changes" test_changes
        ; test "more than the limit" test_too_large
        ; test "random" test_random ] ) ]
