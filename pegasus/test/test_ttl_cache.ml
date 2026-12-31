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

let test_too_large () =
  let cache = Cache.create ~max_size:(100 * kb) hour () in
  Cache.set cache "a" "one" ;
  Cache.set cache "b" "two" ;
  Cache.set cache "b" (value (30 * kb)) ;
  check (list string) "not kept, and nothing makes room for it" ["a"]
    (keys cache) ;
  Cache.set cache (value (30 * kb)) "long key" ;
  check (list string) "the same for its key" ["a"] (keys cache)

let () =
  run "ttl cache"
    [ ( "size"
      , [ ("max size", `Quick, test_max_size)
        ; ("too large", `Quick, test_too_large)
        ] ) ]
