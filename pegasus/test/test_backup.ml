open Alcotest
open Pegasus

let test_names () =
  let names = List.init 1000 (fun _ -> S3.Backup.backup_name ()) in
  let format =
    Re.Pcre.regexp
      "^[0-9]{4}-[0-9]{2}-[0-9]{2}_[0-9]{2}-[0-9]{2}-[0-9]{2}-[0-9a-f]{32}$"
  in
  List.iter (fun name -> check bool name true (Re.execp format name)) names ;
  check int "all different" 1000
    (List.length (List.sort_uniq String.compare names))

let () = run "backup" [("names", [test_case "unique" `Quick test_names])]
