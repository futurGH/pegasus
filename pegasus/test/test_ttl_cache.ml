open Alcotest
open Pegasus
module Cache = Ttl_cache.String_cache

let hour = Util.Time.hour

let kb = 1024

let value size = String.make size 'v'

let keys cache = List.map fst (Cache.to_list cache) |> List.sort compare

let test_max_size () =
  let cache = Cache.create ~max_size:(100 * kb) hour () in
  for i = 1 to 1000 do
    Cache.set cache (string_of_int i) (value (10 * kb)) ;
    check bool "within the limit" true (cache.size <= 100 * kb) ;
    check bool "the new one is there" true (Cache.mem cache (string_of_int i))
  done ;
  check bool "as many as fit" true (List.length (keys cache) >= 7) ;
  (* the size has to be right after everything that changes it *)
  let expected () =
    List.fold_left
      (fun size (key, value) -> size + Cache._size_of (key, value))
      0 (Cache.to_list cache)
  in
  check int "after many" (expected ()) cache.size ;
  Cache.set cache "1000" "shorter" ;
  check int "after replacing one" (expected ()) cache.size ;
  Cache.remove cache "999" ;
  Cache.remove cache "missing" ;
  check int "after removing one" (expected ()) cache.size ;
  Cache.set cache "998" ~ttl_ms:0 "never kept" ;
  check bool "expired right away" false (Cache.mem cache "998") ;
  check int "after that" (expected ()) cache.size ;
  Cache.set_capacity cache (Some 2) ;
  check int "at most two" 2 (Cache.length cache) ;
  check int "after limiting how many" (expected ()) cache.size ;
  Cache.clear cache ;
  check int "after removing all" 0 cache.size

let test_unused_first () =
  let cache = Cache.create ~max_size:(100 * kb) hour () in
  List.iter
    (fun (key, ttl_ms) -> Cache.set cache key ~ttl_ms (value (20 * kb)))
    [("b", 2 * hour); ("a", hour); ("d", 4 * hour); ("c", 3 * hour)] ;
  check (list string) "all of them" ["a"; "b"; "c"; "d"] (keys cache) ;
  ignore (Cache.get cache "b") ;
  Cache.set cache "e" ~ttl_ms:(hour / 2) (value (20 * kb)) ;
  check (list string) "without the ones that weren't used" ["b"; "c"; "e"]
    (keys cache) ;
  Cache.set cache "c" (value (20 * kb)) ;
  Cache.set cache "f" (value (20 * kb)) ;
  Cache.set cache "g" ~ttl_ms:1_000 (value (20 * kb)) ;
  check (list string) "a new value counts as a use" ["c"; "f"; "g"] (keys cache)

(* one that's used all the time stays, however many others there are *)
let test_many_others () =
  let cache =
    Cache.create ~max_size:(100 * kb) ~max_entry_size:(5 * kb) hour ()
  in
  Cache.set cache "used" ~ttl_ms:(hour / 2) (value kb) ;
  for i = 1 to 1000 do
    Cache.set cache (string_of_int i) (value (4 * kb)) ;
    check bool "still there" true (Cache.mem cache "used") ;
    (* too large for one entry *)
    Cache.set cache ("large" ^ string_of_int i) (value (6 * kb)) ;
    check bool "not kept" false (Cache.mem cache ("large" ^ string_of_int i)) ;
    check bool "within the limit" true (cache.size <= 100 * kb)
  done ;
  let cache =
    Cache.create ~max_size:(100 * kb) ~max_entry_size:(50 * kb) hour ()
  in
  Cache.set cache "a" (value (30 * kb)) ;
  check bool "never more than a quarter" false (Cache.mem cache "a")

let test_expired_first () =
  let cache = Cache.create ~max_size:(100 * kb) hour () in
  Cache.set cache "short" ~ttl_ms:1 (value (20 * kb)) ;
  List.iter
    (fun key -> Cache.set cache key (value (20 * kb)))
    ["a"; "b"; "c"; "d"] ;
  Unix.sleepf 0.01 ;
  Cache.set cache "e" (value (20 * kb)) ;
  check bool "expired" false (Cache.mem cache "short") ;
  check bool "within the limit" true (cache.size <= 100 * kb)

let test_too_large () =
  let cache = Cache.create ~max_size:(100 * kb) hour () in
  Cache.set cache "a" "one" ;
  Cache.set cache "b" "two" ;
  Cache.set cache "b" (value (30 * kb)) ;
  check (list string) "not kept, and nothing makes room for it" ["a"]
    (keys cache) ;
  Cache.set cache (value (30 * kb)) "long key" ;
  check (list string) "the same for its key" ["a"] (keys cache)

let test_no_max_size () =
  let cache = Cache.create hour () in
  for i = 1 to 100 do
    Cache.set cache (string_of_int i) (value (100 * kb))
  done ;
  check int "all of them" 100 (Cache.length cache)

let () =
  run "ttl cache"
    [ ( "size"
      , [ ("max size", `Quick, test_max_size)
        ; ("unused first", `Quick, test_unused_first)
        ; ("many others", `Quick, test_many_others)
        ; ("expired first", `Quick, test_expired_first)
        ; ("too large", `Quick, test_too_large)
        ; ("no max size", `Quick, test_no_max_size) ] ) ]
