open Alcotest
open Pegasus

(* the server can start while a command like migrate-blobs is running, or the other
   way around *)
let test_simultaneous typ () =
  Lwt_main.run
    (Lwt_list.iter_s
       (fun _ ->
         let path = Filename.temp_file "pegasus-migrations-test" ".db" in
         let connect _ =
           Util.Sqlite.connect ~create:true
             (Uri.of_string ("sqlite3://" ^ path))
         in
         let%lwt pools = Lwt_list.map_s connect (List.init 4 Fun.id) in
         (* sqlite can't wait for its turn to create the file *)
         let%lwt () =
           Util.Sqlite.use_pool (List.hd pools)
             Migrations.Queries.create_migrations_table
         in
         let%lwt () = Lwt_list.iter_p (Migrations.run_migrations typ) pools in
         let%lwt applied =
           Util.Sqlite.use_pool (List.hd pools)
             Migrations.Queries.get_applied_migrations
         in
         check bool "applied" true (List.length applied > 1) ;
         let%lwt () = Lwt_list.iter_s Caqti_lwt_unix.Pool.drain pools in
         List.iter
           (fun suffix ->
             try Sys.remove (path ^ suffix) with Sys_error _ -> () )
           [""; "-wal"; "-shm"] ;
         Lwt.return_unit )
       (List.init 5 Fun.id) )

let () =
  run "migrations"
    [ ( "simultaneous"
      , [ test_case "data store" `Quick (test_simultaneous Data_store)
        ; test_case "user store" `Quick (test_simultaneous User_store) ] ) ]
