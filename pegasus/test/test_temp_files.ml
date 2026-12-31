(* files for what's on its way somewhere else *)

open Alcotest
open Pegasus
module Temp_file = Util.Temp_file

let mb = 1024 * 1024

let dir = Filename.concat Util.Constants.data_dir "temp-files"

let prefix = ".test-"

let content size = Bytes.init size (fun i -> Char.chr (i * i / 7 mod 256))

let files () =
  if Sys.file_exists dir then
    List.sort compare (Array.to_list (Sys.readdir dir))
  else []

let open_files () = Array.length (Sys.readdir "/dev/fd")

(* [f] gets a new folder's path, and has to close everything *)
let test name f =
  test_case name `Quick (fun () ->
      Core_unix.mkdir_p Util.Constants.data_dir ~perm:0o755 ;
      if Sys.file_exists dir then (
        List.iter (fun name -> Sys.remove (Filename.concat dir name)) (files ()) ;
        Sys.rmdir dir ) ;
      (* the first use of lwt opens some *)
      Lwt_main.run (Lwt_unix.sleep 0.001) ;
      let before = open_files () in
      Lwt_main.run (Lwt_unix.with_timeout 20. f) ;
      check int "files left open" before (open_files ()) )

let with_file ?has_name ?(dir = dir) f =
  let file = Temp_file.create ?has_name ~is_hashed:true ~prefix dir in
  Lwt.finalize (fun () -> f file) (fun () -> Temp_file.close file)

let write_in_parts file data =
  let rec go offset =
    let length = min 60_000 (Bytes.length data - offset) in
    if length = 0 then Lwt.return_unit
    else
      let%lwt () = Temp_file.write file (Bytes.sub data offset length) in
      go (offset + length)
  in
  go 0

let read_contents file = Util.Contents.to_bytes (Temp_file.contents file)

let read_path path = In_channel.with_open_bin path In_channel.input_all

let sizes =
  Temp_file.
    [ 0
    ; 1
    ; 65_536
    ; !max_in_memory - 1
    ; !max_in_memory
    ; !max_in_memory + 1
    ; 3 * 65_536
    ; mb
    ; (5 * mb) + 1 ]

let check_bytes name expected actual =
  check bool
    (Printf.sprintf "%s: %d of %d bytes" name (Bytes.length actual)
       (Bytes.length expected) )
    true
    (Bytes.equal expected actual)

let test_save () =
  Core_unix.mkdir_p dir ~perm:0o755 ;
  let path = Filename.concat dir "file" in
  let%lwt () =
    Lwt_list.iter_s
      (fun (size, has_name) ->
        let name = Printf.sprintf "%d, %b" size has_name in
        let data = content size in
        Out_channel.with_open_bin path (fun oc -> output_string oc "before") ;
        let%lwt () =
          with_file ~has_name (fun file ->
              let%lwt () = write_in_parts file data in
              let inode () =
                match file.place with
                | Disk {name= Some name; _} ->
                    Some (Unix.stat name).st_ino
                | _ ->
                    None
              in
              let expected = inode () in
              check bool (name ^ ": has a name")
                (has_name && size > !Temp_file.max_in_memory)
                (Option.is_some expected) ;
              check string (name ^ ": not there yet") "before" (read_path path) ;
              let%lwt () = Temp_file.save file path in
              check (list string) (name ^ ": only the file") ["file"] (files ()) ;
              check_bytes name data (Bytes.of_string (read_path path)) ;
              if expected <> None then
                check bool (name ^ ": not a copy") true
                  (expected = Some (Unix.stat path).st_ino) ;
              (* it can be needed again *)
              Sys.remove path ;
              let%lwt () = Temp_file.save file path in
              check_bytes (name ^ ": again") data
                (Bytes.of_string (read_path path)) ;
              let%lwt read = read_contents file in
              check_bytes (name ^ ": still the same") data read ;
              Lwt.return_unit )
        in
        check (list string) (name ^ ": stays") ["file"] (files ()) ;
        check_bytes name data (Bytes.of_string (read_path path)) ;
        Sys.remove path ;
        Lwt.return_unit )
      (List.concat_map (fun size -> [(size, true); (size, false)]) sizes)
  in
  (* in another folder than the temporary ones, which doesn't exist yet *)
  let other = Filename.concat dir "a/b" in
  let%lwt () =
    with_file ~has_name:true (fun file ->
        let%lwt () = Temp_file.write file (content 200_000) in
        Temp_file.save file (Filename.concat other "file") )
  in
  check (list string) "moved" ["a"] (files ()) ;
  check int "size" 200_000
    (String.length (read_path (Filename.concat other "file"))) ;
  Sys.remove (Filename.concat other "file") ;
  Sys.rmdir other ;
  Sys.rmdir (Filename.dirname other) ;
  Lwt.return_unit

(* a file that can't be saved leaves the one that's there alone *)
let test_failed_save () =
  Core_unix.mkdir_p (Filename.concat dir "folder/full") ~perm:0o755 ;
  let%lwt () =
    Lwt_list.iter_s
      (fun has_name ->
        with_file ~has_name (fun file ->
            let%lwt () = Temp_file.write file (content 200_000) in
            match%lwt Temp_file.save file (Filename.concat dir "folder") with
            | () ->
                fail "saved it"
            | exception Unix.Unix_error _ ->
                Lwt.return_unit ) )
      [true; false]
  in
  check (list string) "nothing left" ["folder"] (files ()) ;
  Sys.rmdir (Filename.concat dir "folder/full") ;
  Sys.rmdir (Filename.concat dir "folder") ;
  Lwt.return_unit

let with_spare_space size f =
  let before = !Temp_file.spare_space in
  Temp_file.spare_space := size ;
  Lwt.finalize f (fun () ->
      Temp_file.spare_space := before ;
      Lwt.return_unit )

let test_full_disk () =
  let writes ?has_name size =
    with_file ?has_name (fun file ->
        try%lwt
          let%lwt () = write_in_parts file (content size) in
          Lwt.return_true
        with Temp_file.No_space ->
          check bool "stopped early" true (file.size < 2 * mb) ;
          Lwt.return_false )
  in
  let expect ?has_name size =
    with_file ?has_name (fun file ->
        try%lwt
          let%lwt () = Temp_file.expect file size in
          Lwt.return_true
        with Temp_file.No_space -> Lwt.return_false )
  in
  (* the folder doesn't exist yet *)
  check bool "no folder" false (Sys.file_exists dir) ;
  let free = Util.free_space Util.Constants.data_dir in
  let%lwt () =
    Lwt_list.iter_s
      (fun (size, expected) ->
        let%lwt actual = expect size in
        check bool (Printf.sprintf "expect %d" size) expected actual ;
        Lwt.return_unit )
      [(0, true); (300 * mb, free > 500 * mb); (free, false); (2 * free, false)]
  in
  (* much more than there is *)
  let%lwt () =
    with_spare_space (1 lsl 60) (fun () ->
        Lwt_list.iter_s
          (fun (size, has_name, expected) ->
            let name = Printf.sprintf "%d, %b" size has_name in
            let%lwt actual = expect ~has_name size in
            check bool (name ^ ": expect") expected actual ;
            let%lwt actual = writes ~has_name size in
            (* it's only known that a file is empty at the end *)
            check bool name (expected || size = 0) actual ;
            check (list string) "nothing left" [] (files ()) ;
            Lwt.return_unit )
          (* the ones with a name end up on the disk even if they're small *)
          [ (0, false, true)
          ; (!Temp_file.max_in_memory, false, true)
          ; (!Temp_file.max_in_memory + 1, false, false)
          ; (10 * mb, false, false)
          ; (0, true, false)
          ; (1, true, false)
          ; (500_000, true, false)
          ; (10 * mb, true, false) ] )
  in
  (* there was enough when it started *)
  let runs_out ~is_expected =
    with_file (fun file ->
        let%lwt () =
          if is_expected then Temp_file.expect file (10 * mb)
          else Lwt.return_unit
        in
        let%lwt () = write_in_parts file (content 500_000) in
        with_spare_space (1 lsl 60) (fun () ->
            match%lwt write_in_parts file (content (3 * mb)) with
            | () ->
                fail "wrote all of it"
            | exception Temp_file.No_space ->
                check bool "looks again after about 1 MB" true
                  (file.size > mb - 60_000 && file.size < mb + 300_000) ;
                Lwt.return_unit ) )
  in
  let%lwt () = runs_out ~is_expected:true in
  let%lwt () = runs_out ~is_expected:false in
  let%lwt actual = writes (3 * mb) in
  check bool "enough space" true actual ;
  Lwt.return_unit

(* another process that has a file open until its input ends *)
let lock_file name =
  let fd = Unix.openfile name [O_RDWR] 0 in
  Unix.lockf fd F_LOCK 0 ;
  print_endline "locked" ;
  ignore (In_channel.input_all stdin)

let () =
  match Sys.argv with
  | [|_; "lock"; name|] ->
      lock_file name
  | _ ->
      run "temporary files"
        [ ( "files"
          , [ test "saved" test_save
            ; test "not saved" test_failed_save
            ; test "full disk" test_full_disk
            ] ) ]
