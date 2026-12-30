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

let read_seq file =
  Temp_file.read file |> Lwt_seq.to_list |> Lwt.map (Bytes.concat Bytes.empty)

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

let test_sizes () =
  Lwt_list.iter_s
    (fun size ->
      let data = content size in
      with_file (fun file ->
          let before = open_files () in
          let%lwt () = write_in_parts file data in
          check int "size" size file.size ;
          check int
            (string_of_int size ^ ": only larger ones are on the disk")
            (if size > !Temp_file.max_in_memory then 1 else 0)
            (open_files () - before) ;
          check (list string) "nobody else sees it" [] (files ()) ;
          check bool "hash" true
            ( Temp_file.sha256 file
            = Digestif.SHA256.(to_raw_string (digest_bytes data)) ) ;
          (* as often as it's needed, also at once *)
          let%lwt read =
            Lwt.all
              [ read_seq file
              ; read_contents file
              ; read_seq file
              ; read_contents file ]
          in
          List.iter (check_bytes "read" data) read ;
          let%lwt start = Temp_file.read_at file 0 in
          check_bytes "start" (Bytes.sub data 0 (min 65_536 size)) start ;
          Lwt.return_unit ) )
    sizes

(* what's written after it was read isn't lost *)
let test_more () =
  with_file (fun file ->
      let data = content 400_000 in
      let%lwt () =
        Lwt_list.iter_s
          (fun i ->
            let%lwt () =
              Temp_file.write file (Bytes.sub data (i * 50_000) 50_000)
            in
            let%lwt read = read_contents file in
            check_bytes "so far" (Bytes.sub data 0 ((i + 1) * 50_000)) read ;
            Lwt.return_unit )
          (List.init 8 Fun.id)
      in
      Lwt.return_unit )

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

(* it can be closed while something is still written to it, after a time limit *)
let test_closed_early () =
  let file = Temp_file.create ~has_name:true ~prefix dir in
  let closed = ref 0 in
  Temp_file.on_close file (fun () -> incr closed) ;
  let writing = Temp_file.write file (content 200_000) in
  check bool "still writing" true (Lwt.is_sleeping writing) ;
  let%lwt () = Temp_file.close file in
  let%lwt result = Lwt_result.catch (fun () -> writing) in
  check bool "fails" true (Result.is_error result) ;
  check (list string) "nothing left" [] (files ()) ;
  let fails name f =
    let%lwt result = Lwt_result.catch f in
    check bool name true (Result.is_error result) ;
    check (list string) (name ^ ": nothing left") [] (files ()) ;
    Lwt.return_unit
  in
  let%lwt () = fails "write" (fun () -> Temp_file.write file (content 1)) in
  let%lwt () = fails "large" (fun () -> Temp_file.write file (content mb)) in
  let%lwt () = Temp_file.close file in
  check int "closed once" 1 !closed ;
  (* and in the middle *)
  let file = Temp_file.create ~has_name:true ~prefix dir in
  let%lwt () = Temp_file.write file (content 200_000) in
  let writing = Temp_file.write file (content (3 * mb)) in
  Lwt.cancel writing ;
  let%lwt () = Temp_file.close file in
  let%lwt _ = Lwt_result.catch (fun () -> writing) in
  check (list string) "nothing left" [] (files ()) ;
  fails "read" (fun () -> read_contents file)

(* another process that has a file open until its input ends *)
let lock_file name =
  let fd = Unix.openfile name [O_RDWR] 0 in
  Unix.lockf fd F_LOCK 0 ;
  print_endline "locked" ;
  ignore (In_channel.input_all stdin)

let with_other_process name f =
  let output, input =
    Unix.open_process_args Sys.executable_name
      [|Sys.executable_name; "lock"; name|]
  in
  check string "started" "locked" (input_line output) ;
  let%lwt () = f () in
  ignore (Unix.close_process (output, input)) ;
  Lwt.return_unit

(* a server that's stopped leaves the files that it was writing *)
let test_left_over () =
  let add name = Out_channel.with_open_bin (Filename.concat dir name) ignore in
  let delete () = Temp_file.delete_old_ones ~prefix dir in
  let%lwt () = Temp_file.delete_old_ones ~prefix (Filename.concat dir "none") in
  let file = Temp_file.create ~has_name:true ~prefix dir in
  let%lwt () = Temp_file.write file (content 200_000) in
  let in_use = files () in
  let left_over = prefix ^ "1.tmp" in
  add left_over ;
  add "other" ;
  let%lwt () =
    with_other_process (Filename.concat dir left_over) (fun () ->
        let%lwt () = delete () in
        check (list string) "all are in use"
          (List.sort compare ("other" :: left_over :: in_use))
          (files ()) ;
        Lwt.return_unit )
  in
  let%lwt () = delete () in
  check (list string) "one is left over"
    (List.sort compare ("other" :: in_use))
    (files ()) ;
  let path = Filename.concat dir "saved" in
  let%lwt () = Temp_file.save file path in
  let%lwt () = Temp_file.close file in
  let%lwt () = delete () in
  check (list string) "saved" ["other"; "saved"] (files ()) ;
  List.iter add in_use ;
  let%lwt () = delete () in
  check (list string) "a name that's free again" ["other"; "saved"] (files ()) ;
  List.iter (fun name -> Unix.unlink (Filename.concat dir name)) (files ()) ;
  Lwt.return_unit

let () =
  match Sys.argv with
  | [|_; "lock"; name|] ->
      lock_file name
  | _ ->
      run "temporary files"
        [ ( "files"
          , [ test "sizes" test_sizes
            ; test "written after reading" test_more
            ; test "saved" test_save
            ; test "not saved" test_failed_save
            ; test "full disk" test_full_disk
            ; test "closed early" test_closed_early
            ; test "left over" test_left_over ] ) ]
