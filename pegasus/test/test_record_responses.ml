(* responses with records, which are sent in pieces if they're large *)

open Alcotest
open Pegasus
module Response = Record_response

let collection = "com.example.thing"

let did = "did:plc:recordresponsestest"

let entry ~key data : Response.entry =
  let json = `Assoc [("key", `String key); ("value", `Null)] in
  match data with
  | None ->
      Response.entry_of_json json
  | Some data ->
      Response.entry_of_json json ~record:{cid= Cid.create Dcbor data; data}

(* what the whole entry is *)
let json_of ~key data =
  Printf.sprintf {|{"key":"%s","value":%s}|} key
    (Option.fold data ~none:"null" ~some:Cbor_json.to_string)

(* many tests use the same large ones *)
let record =
  let made = Hashtbl.create 16 in
  fun size ->
    match Hashtbl.find_opt made size with
    | Some data ->
        data
    | None ->
        let data =
          Dag_cbor.encode (`Array [|`String (String.make size 'x')|])
        in
        if size >= 100_000 then Hashtbl.replace made size data ;
        data

(* many small values, which are much larger as json *)
let numbers count =
  Dag_cbor.encode
    (`Array (Array.init count (fun i -> `Integer (Int64.of_int i))))

let context ?(address = "127.0.0.1") ?closed db : Xrpc.context =
  let req = Dream.request "" in
  Dream.set_client req (address ^ ":1234") ;
  Option.iter (Dream.set_field req Util.Http.connection_closed) closed ;
  {req; db; auth= Auth.Unauthenticated}

(* reads like the database does. [records] can change in between *)
let read_from ?(before = fun () -> Lwt.return_unit) records :
    string Response.read =
 fun ~on_start ~always ~max_size keys ->
  let%lwt () = before () in
  on_start () ;
  let rec read count size = function
    | [] ->
        []
    | key :: rest -> (
      match Hashtbl.find_opt records key with
      | None ->
          None :: read (count + 1) size rest
      | Some data ->
          let size = size + Bytes.length data in
          if count < always || size <= max_size then
            Some (entry ~key (Some data)) :: read (count + 1) size rest
          else [] )
  in
  Lwt.return (read 0 0 keys)

let table records =
  let table = Hashtbl.create 16 in
  List.iter (fun (key, data) -> Hashtbl.replace table key data) records ;
  table

let around = (`Assoc [("cursor", `String "c"); ("records", `List [])], "records")

let whole entries =
  Printf.sprintf {|{"cursor":"c","records":[%s]}|} (String.concat "," entries)

let nothing_left () =
  check int "nobody has a turn" 0 (List.length Response.turns.running) ;
  check int "nobody waits" 0 (List.length Response.turns.waiting)

(* for clients that go on reading next to a test, until it's over or has failed *)
let is_over = ref false

(* a test that fails can leave some that still have or want a turn. the next one shouldn't
   fail because of them *)
let clean_up () =
  is_over := true ;
  let turns = Response.turns in
  let rec wait tries =
    if List.is_empty turns.running && List.is_empty turns.waiting then
      Lwt.return_unit
    else if tries = 0 then (
      turns.running <- [] ;
      turns.waiting <- [] ;
      Lwt.return_unit )
    else
      let%lwt () = Lwt_unix.sleep 0.05 in
      wait (tries - 1)
  in
  let%lwt () = wait 200 in
  is_over := false ;
  Lwt.return_unit

let rec read_all ?(between = fun () -> Lwt.return_unit) ?(max_length = 1000) t =
  let%lwt piece = Response.next t ~max_length in
  if t.is_done then Lwt.return piece
  else (
    if String.length piece < max_length then
      failf "a piece with only %d bytes" (String.length piece) ;
    if String.length piece > max_length + 9000 then
      failf "a piece with %d bytes" (String.length piece) ;
    let%lwt () = between () in
    let%lwt rest = read_all ~between ~max_length t in
    Lwt.return (piece ^ rest) )

(* the same json, whatever the sizes of the pieces and the records are, how much is read
   together, and whether they have to be read again in between *)
let test_pieces db () =
  let random = Random.State.make [|42|] in
  let int = Random.State.int random in
  for%lwt i = 1 to 300 do
    let keys = List.init (int 12) (Printf.sprintf "k%d") in
    let records =
      List.filter_map
        (fun key ->
          match int 8 with
          | 0 ->
              None
          | 1 ->
              Some (key, numbers (int 3000))
          | 2 ->
              Some (key, record (int 100_000))
          | _ ->
              Some (key, record (int 300)) )
        keys
    in
    let table = table records in
    let small = 1 + int 5000 in
    let read ~on_start ~always ~max_size:_ keys =
      read_from table ~on_start ~always ~max_size:small keys
    in
    let%lwt entries =
      read ~on_start:ignore ~always:0 ~max_size:Response.max_small keys
    in
    let t = Response.create (context db) keys ~around ~entries ~read in
    let%lwt json =
      read_all t
        ~max_length:(1 + int 20_000)
        ~between:(fun () ->
          if int 4 = 0 then Response.let_go t ;
          Lwt.return_unit )
    in
    check bool
      (Printf.sprintf "number %d is the same" i)
      true
      ( json
      = whole (List.map (fun (key, data) -> json_of ~key (Some data)) records)
      ) ;
    nothing_left () ;
    Lwt.return_unit
  done

let test_without_records db () =
  let respond ?around keys entries =
    let read ~on_start:_ ~always:_ ~max_size:_ _ = fail "nothing to read" in
    let t = Response.create (context db) keys ?around ~entries ~read in
    let%lwt response =
      Response.respond t ~not_found:(fun () -> Dream.empty `Not_Found)
    in
    let%lwt body = Dream.body response in
    Lwt.return (Dream.status_to_int (Dream.status response), body)
  in
  let check_response name expected response =
    let%lwt response = response in
    check (pair int string) name expected response ;
    Lwt.return_unit
  in
  let%lwt () =
    check_response "an empty page" (200, whole []) (respond ~around [] [])
  in
  let%lwt () =
    check_response "all of them deleted"
      (200, whole [])
      (respond ~around ["a"; "b"] [None; None])
  in
  let%lwt () =
    check_response "only one, without a record"
      (200, whole [json_of ~key:"b" None])
      (respond ~around ["a"; "b"; "c"] [None; Some (entry ~key:"b" None); None])
  in
  let%lwt () = check_response "not found" (404, "") (respond ["a"] [None]) in
  let data = record 10 in
  let%lwt () =
    check_response "a single one"
      (200, json_of ~key:"a" (Some data))
      (respond ["a"] [Some (entry ~key:"a" (Some data))])
  in
  nothing_left () ; Lwt.return_unit

(* starts to read a page that doesn't fit into the memory of a small response *)
let start_large ?address ?closed ?before ?(size = 300_000) ?(count = 3) db =
  let keys = List.init count (Printf.sprintf "k%d") in
  let data = record size in
  let records = table (List.map (fun key -> (key, data)) keys) in
  let t =
    Response.create
      (context ?address ?closed db)
      keys ~around ~entries:[]
      ~read:(read_from ?before records)
  in
  (t, records)

let next t = Response.next t ~max_length:Response.max_piece

(* how long it took *)
let time f =
  let started = Unix.gettimeofday () in
  let%lwt _ = f () in
  Lwt.return (Unix.gettimeofday () -. started)

(* so that a test doesn't depend on how fast the machine is *)
let with_idle ~max ~if_wanted f =
  let max_idle = !Response.max_idle
  and max_idle_if_wanted = !Response.max_idle_if_wanted in
  Response.max_idle := max ;
  Response.max_idle_if_wanted := if_wanted ;
  Lwt.finalize f (fun () ->
      Response.max_idle := max_idle ;
      Response.max_idle_if_wanted := max_idle_if_wanted ;
      Lwt.return_unit )

(* only a few have their records in the memory, and a client that doesn't ask for more
   doesn't keep others waiting *)
let test_turns db () =
  with_idle ~max:1. ~if_wanted:0.01
  @@ fun () ->
  let start i =
    start_large db ~size:100_000 ~address:(Printf.sprintf "10.0.0.%d" i) |> fst
  in
  let first = List.init Response.turns.max start in
  let last = List.map start [100; 101] in
  let clients = first @ last in
  let has_turn (t : string Response.t) = t.turn.is_running in
  let%lwt () = Lwt_unix.sleep 0.001 in
  let%lwt _ = Lwt_list.map_p next first in
  check bool "nobody else needs their turns" true (List.for_all has_turn first) ;
  let%lwt times = Lwt_list.map_p (fun t -> time (fun () -> next t)) last in
  check bool "the last two don't have to wait for long" true
    (List.for_all (fun time -> time < 0.5) times) ;
  check bool "they have a turn" true (List.for_all has_turn last) ;
  check int "but only two others lost theirs" (Response.turns.max - 2)
    (List.length (List.filter has_turn first)) ;
  let%lwt () = Lwt_unix.sleep 1.2 in
  nothing_left () ;
  List.iter
    (fun (t : string Response.t) ->
      check bool "without its records" true (List.is_empty t.entries) )
    clients ;
  (* everyone gets the rest *)
  let%lwt () =
    Lwt_list.iter_p
      (fun t ->
        let%lwt rest = read_all t ~max_length:Response.max_piece in
        check bool "the end" true (String.ends_with ~suffix:{|"]}]}|} rest) ;
        Lwt.return_unit )
      clients
  in
  nothing_left () ;
  (* someone with many requests has one of them at a time *)
  let mine = List.init 5 (fun _ -> start 1) and other = start 2 in
  let waiting = List.map next mine in
  let%lwt _ = next other in
  check int "one of mine" 1
    (List.length (List.filter (fun p -> not (Lwt.is_sleeping p)) waiting)) ;
  check int "one turn each" 2 (List.length Response.turns.running) ;
  let%lwt _ = Lwt.all waiting in
  let%lwt () = Lwt_unix.sleep 1.2 in
  nothing_left () ; Lwt.return_unit

(* addresses in the same /48 take turns as a group *)
let test_many_addresses db () =
  let pieces = ref 0 in
  let slow i =
    let address = Printf.sprintf "2001:db8:1:%x::1" i in
    let t, _ = start_large db ~address ~size:900_000 ~count:20 in
    let rec read () =
      if !is_over then Lwt.return_unit
      else
        let%lwt _ = next t in
        incr pieces ;
        let%lwt () = Lwt_unix.sleep 0.05 in
        read ()
    in
    read ()
  in
  let count = 300 in
  let slow = List.init count slow in
  let%lwt () = Lwt_unix.sleep 0.3 in
  check int "all turns are taken" Response.turns.max
    (List.length Response.turns.running) ;
  check int "they're one group" 1 (List.length Response.turns.waiting) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun address ->
        let t, _ = start_large db ~address in
        let before = !pieces in
        let%lwt _ = read_all t ~max_length:Response.max_piece in
        (* all of them would come first otherwise. how long that takes depends on the
           machine *)
        let others = !pieces - before in
        if others > count / 2 then
          failf "%s had to wait for %d others" address others ;
        Lwt.return_unit )
      ["10.0.0.1"; "2001:db8:2::1"; "10.0.0.1"]
  in
  is_over := true ;
  let%lwt () = Lwt.join slow in
  let%lwt () = Lwt_unix.sleep 0.2 in
  nothing_left () ; Lwt.return_unit

(* a turn ends after a while when others are waiting *)
let test_long_turns db () =
  let quick =
    List.init Response.turns.max (fun i ->
        start_large db ~size:3_000_000 ~count:40
          ~address:(Printf.sprintf "10.0.0.%d" i)
        |> fst )
  in
  let rec read (t : string Response.t) =
    if !is_over || t.is_done then Lwt.return_unit
    else
      let%lwt _ = next t in
      let%lwt () = Lwt_unix.sleep 0.001 in
      read t
  in
  let%lwt () = Lwt_unix.sleep 0.001 in
  let%lwt () =
    with_idle ~max:10. ~if_wanted:10. (fun () ->
        let started = Unix.gettimeofday () in
        let reading = List.map read quick in
        let%lwt () = Lwt_unix.sleep 0.01 in
        check int "all turns are taken" Response.turns.max
          (List.length Response.turns.running) ;
        let other, _ = start_large db in
        let%lwt _ = next other in
        let elapsed = Unix.gettimeofday () -. started in
        if elapsed < 0.9 *. !Response.max_turn || elapsed > 5. then
          failf "a turn ended after %.3f s" elapsed ;
        is_over := true ;
        Response.let_go other ;
        let%lwt () = Lwt.join reading in
        List.iter Response.let_go quick ;
        Lwt.return_unit )
  in
  nothing_left () ;
  (* the more would have to be read again, the longer it can wait *)
  let%lwt () =
    with_idle ~max:10. ~if_wanted:0.1 (fun () ->
        let start size i =
          start_large db ~size ~count:2 ~address:(Printf.sprintf "10.0.0.%d" i)
          |> fst
        in
        let large = start 6_000_000 0 in
        let small =
          List.init (Response.turns.max - 1) (fun i -> start 200_000 (i + 1))
        in
        let idle = large :: small in
        let has_turn (t : string Response.t) = t.turn.is_running in
        let%lwt () = Lwt_unix.sleep 0.001 in
        let%lwt _ = Lwt_list.map_p next idle in
        (* enough that there's always someone who waits *)
        let others = List.init 100 (fun i -> start 200_000 (i + 100)) in
        let waiting = List.map next others in
        let%lwt () = Lwt_unix.sleep 0.3 in
        check bool "small ones don't have a turn" false
          (List.exists has_turn small) ;
        check bool "the large one still has" true (has_turn large) ;
        let%lwt () = Lwt_unix.sleep 0.6 in
        check bool "but not for ever" false (has_turn large) ;
        let%lwt _ = Lwt.all waiting in
        List.iter Response.let_go others ;
        Lwt.return_unit )
  in
  nothing_left () ;
  (* without others, there's no reason to read anything again *)
  let reads = ref 0 in
  let before () = incr reads ; Lwt.return_unit in
  let t, _ = start_large db ~before ~size:3_000_000 ~count:1 in
  let%lwt _ =
    read_all t ~max_length:200_000 ~between:(fun () -> Lwt_unix.sleep 0.03)
  in
  check int "one read" 1 !reads ;
  nothing_left () ;
  Lwt.return_unit

(* everything else goes on while a large record is turned into json *)
let test_pauses db () =
  let data = Dag_cbor.encode (`Array (Array.make 5_000_000 (`Integer 0L))) in
  let t =
    Response.create (context db) ["a"]
      ~entries:[Some (entry ~key:"a" (Some data))]
      ~read:(fun ~on_start:_ -> fail "nothing to read")
  in
  let others = ref 0 and is_over = ref false in
  let rec other () =
    if !is_over then Lwt.return_unit
    else
      let%lwt () = Lwt.pause () in
      incr others ; other ()
  in
  let other = other () in
  let rec read () =
    let%lwt _ = next t in
    if t.is_done then Lwt.return_unit else read ()
  in
  let%lwt elapsed = time read in
  is_over := true ;
  let%lwt () = other in
  let expected = Float.to_int (elapsed /. 0.02) in
  if !others < expected then
    failf "others only went on %d times in %.3f s" !others elapsed ;
  nothing_left () ;
  Lwt.return_unit

(* a database that's in use for longer doesn't take turns away from others *)
let test_busy_database db () =
  let free, set_free = Lwt.wait () in
  let reads = ref 0 in
  let before () = incr reads ; free in
  let stuck =
    List.init Response.turns.max (fun i ->
        next
          (fst
             (start_large db ~before ~address:(Printf.sprintf "10.0.1.%d" i)) ) )
  in
  let%lwt () = Lwt.pause () in
  check int "all turns are taken" Response.turns.max
    (List.length Response.turns.running) ;
  let started = Unix.gettimeofday () in
  let%lwt _ = next (fst (start_large db)) in
  check bool "others can go on" true (Unix.gettimeofday () -. started < 1.5) ;
  check bool "they still wait" true (List.for_all Lwt.is_sleeping stuck) ;
  check int "with one read each" Response.turns.max !reads ;
  Lwt.wakeup set_free () ;
  let%lwt pieces = Lwt.all stuck in
  check bool "and get theirs in the end" true
    (List.for_all
       (fun piece -> String.length piece >= Response.max_piece)
       pieces ) ;
  let%lwt () = Lwt_unix.sleep 0.2 in
  nothing_left () ; Lwt.return_unit

let test_changes db () =
  (* before it's sent, a record can change or be deleted *)
  let t, records = start_large db in
  let%lwt first = next t in
  Response.let_go t ;
  Hashtbl.replace records "k1" (record 5) ;
  Hashtbl.remove records "k2" ;
  let%lwt rest = read_all t in
  check bool "is what's there now" true
    ( first ^ rest
    = whole
        [ json_of ~key:"k0" (Some (record 300_000))
        ; json_of ~key:"k1" (Some (record 5)) ] ) ;
  nothing_left () ;
  (* half of a record can't be followed by half of another one *)
  let%lwt () =
    Lwt_list.iter_s
      (fun change ->
        let t, records = start_large db in
        let%lwt _ = next t in
        Response.let_go t ;
        change records ;
        match%lwt next t with
        | exception Response.Record_replaced ->
            nothing_left () ; Lwt.return_unit
        | _ ->
            fail "it isn't the same record" )
      [ (fun records -> Hashtbl.replace records "k0" (record 300_001))
      ; (fun records -> Hashtbl.remove records "k0") ]
  in
  (* the same one again is fine *)
  let t, records = start_large db in
  let%lwt first = next t in
  Response.let_go t ;
  Hashtbl.replace records "k0" (record 300_000) ;
  let%lwt rest = read_all t in
  check bool "all of it" true
    ( first ^ rest
    = whole
        (List.map
           (fun key -> json_of ~key (Some (record 300_000)))
           ["k0"; "k1"; "k2"] ) ) ;
  Lwt.return_unit

let test_errors db () =
  let respond read =
    Response.create (context db) ["a"; "b"] ~around ~entries:[] ~read
    |> Response.respond
  in
  let%lwt () =
    match%lwt
      respond (fun ~on_start ~always:_ ~max_size:_ _ ->
          on_start () ;
          failwith "the disk is broken" )
    with
    | exception Failure reason ->
        check string "the reason" "the disk is broken" reason ;
        Lwt.return_unit
    | _ ->
        fail "expected an error"
  in
  nothing_left () ;
  let%lwt () =
    match%lwt
      respond (fun ~on_start ~always:_ ~max_size:_ _ ->
          on_start () ; Lwt.return [] )
    with
    | exception Failure _ ->
        Lwt.return_unit
    | _ ->
        fail "it can't go on forever"
  in
  nothing_left () ;
  (* damaged data *)
  let broken = Bytes.sub (record 1000) 0 500 in
  let%lwt () =
    match%lwt respond (read_from (table [("a", record 10); ("b", broken)])) with
    | exception _ ->
        Lwt.return_unit
    | _ ->
        fail "expected an error"
  in
  nothing_left () ; Lwt.return_unit

let test_many_waiting db () =
  let free, set_free = Lwt.wait () in
  let start () =
    let t, _ = start_large db ~before:(fun () -> free) in
    Response.respond t
  in
  let waiting = List.init (Response.max_waiting + 1) (fun _ -> start ()) in
  let%lwt () = Lwt.pause () in
  let%lwt () =
    match%lwt start () with
    | exception Rate_limiter.Rate_limit_exceeded _ ->
        Lwt.return_unit
    | _ ->
        fail "too many are waiting"
  in
  (* small ones don't have to wait *)
  let data = record 10 in
  let%lwt response =
    Response.create (context db) ["a"]
      ~entries:[Some (entry ~key:"a" (Some data))]
      ~read:(read_from (table []))
    |> Response.respond
  in
  check int "a small one" 200 (Dream.status_to_int (Dream.status response)) ;
  Lwt.wakeup set_free () ;
  (* nobody reads these, so each has to let go first *)
  let%lwt responses = Lwt.all waiting in
  List.iter
    (fun response ->
      check int "ok" 200 (Dream.status_to_int (Dream.status response)) )
    responses ;
  let%lwt () = Lwt_unix.sleep 0.3 in
  nothing_left () ; Lwt.return_unit

let test_client_gone db () =
  let closed, close = Lwt.wait () in
  let blocker, _ = start_large db in
  let%lwt _ = next blocker in
  let reads = ref 0 in
  let before () = incr reads ; Lwt.return_unit in
  let t, _ = start_large db ~closed ~before in
  let response = Response.respond t in
  let%lwt () = Lwt.pause () in
  check bool "waits for its turn" true (Lwt.is_sleeping response) ;
  Lwt.wakeup close () ;
  Response.let_go blocker ;
  let%lwt _ = response in
  check int "nothing was read" 0 !reads ;
  nothing_left () ;
  Lwt.return_unit

(* the endpoints *)

let path rkey = collection ^ "/" ^ rkey

let get ?(status = 200) db handler nsid params =
  let target =
    Printf.sprintf "/xrpc/%s?%s" nsid
      (Dream.to_form_urlencoded (("repo", did) :: params))
  in
  let%lwt response =
    handler ({req= Dream.request ~target ""; db} : Xrpc.init)
  in
  let%lwt body = Dream.body response in
  check int (nsid ^ ": status") status
    (Dream.status_to_int (Dream.status response)) ;
  check (option string) (nsid ^ ": type") (Some Dream.application_json)
    (Dream.header response "Content-Type") ;
  Lwt.return (Yojson.Safe.from_string body)

let list_records ?status ?(fields = []) db =
  get ?status db Api.Repo.ListRecords.handler "com.atproto.repo.listRecords"
    (("collection", collection) :: fields)

let get_record ?status ?(fields = []) db rkey =
  get ?status db Api.Repo.GetRecord.handler "com.atproto.repo.getRecord"
    ([("collection", collection); ("rkey", rkey)] @ fields)

(* a record, as it was turned into json before *)
let expected store rkey : Yojson.Safe.t Lwt.t =
  match%lwt User_store.get_record store (path rkey) with
  | None ->
      failf "%s isn't there" rkey
  | Some {cid; value; _} ->
      Lwt.return
        (`Assoc
           [ ("uri", `String (Printf.sprintf "at://%s/%s" did (path rkey)))
           ; ("cid", `String (Cid.to_string cid))
           ; ("value", Mist.Lex.repo_record_to_yojson value) ] )

let same name expected json =
  check bool name true Yojson.Safe.(equal (sort expected) (sort json))

let put store rkey data =
  User_store.put_record_raw store ~path:(path rkey) ~cid:(Cid.create Dcbor data)
    ~data ~since:rkey

let object_with value = Dag_cbor.(encode (`Map (String_map.singleton "a" value)))

let text size = object_with (`String (String.make size 'x'))

let open_repo () =
  let db_path = Filename.temp_file "pegasus-record-responses" ".db" in
  at_exit (fun () ->
      List.iter
        (fun suffix ->
          try Sys.remove (db_path ^ suffix) with Sys_error _ -> () )
        [""; "-wal"; "-shm"] ) ;
  let%lwt db =
    Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ db_path))
  in
  let%lwt () = Migrations.run_migrations Data_store db in
  Data_store.pool := Some db ;
  let signing_key, _ = Kleidos.K256.generate_keypair () in
  let%lwt () =
    Data_store.create_actor db ~did ~handle:"records.invalid"
      ~email:"records@example.invalid" ~password:"test-only"
      ~signing_key:(Kleidos.K256.privkey_to_multikey signing_key)
      ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
  let%lwt store = User_store.connect ~create:true did in
  let%lwt repo = Repository.load did in
  let%lwt _ = Repository.put_initial_commit repo in
  Lwt.return (db, store)

let rkey i = Printf.sprintf "3k%011d" i

let test_list_records db store () =
  (* from a few bytes to more than a batch *)
  let sizes =
    [ 10
    ; 100_000
    ; 40_000
    ; 1
    ; 200_000
    ; 500_000
    ; 500_000
    ; 90_000
    ; 1_100_000
    ; 0
    ; 131_072
    ; 5
    ; 3_000_000
    ; 7 ]
  in
  let count = List.length sizes in
  let%lwt () =
    Lwt_list.iteri_s (fun i n -> put store (rkey i) (text n)) sizes
  in
  let%lwt expected = Lwt_list.map_s (expected store) (List.init count rkey) in
  let check_page name ?cursor page records =
    same name
      (`Assoc
         ( ("records", `List records)
         :: Option.fold cursor ~none:[] ~some:(fun cursor ->
             [("cursor", `String cursor)] ) ) )
      page
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (is_reverse, limit) ->
        let all = if is_reverse then expected else List.rev expected in
        let rkeys =
          let rkeys = List.init count rkey in
          if is_reverse then rkeys else List.rev rkeys
        in
        let rec go ?cursor i =
          let fields =
            [ ("limit", string_of_int limit)
            ; ("reverse", string_of_bool is_reverse) ]
            @ Option.fold cursor ~none:[] ~some:(fun cursor ->
                [("cursor", cursor)] )
          in
          let%lwt page = list_records db ~fields in
          let slice list =
            List.filteri (fun j _ -> j >= i && j < i + limit) list
          in
          let last = List.nth_opt rkeys (i + limit - 1) in
          let cursor = Option.map (fun rkey -> rkey ^ path rkey) last in
          check_page
            (Printf.sprintf "%d from %d, %b" limit i is_reverse)
            ?cursor page (slice all) ;
          if cursor = None then Lwt.return_unit else go ?cursor (i + limit)
        in
        go 0 )
      [(false, 1); (false, 3); (true, 4); (true, 13); (false, 14); (false, 100)]
  in
  (* what isn't valid was ignored before too *)
  let%lwt () =
    Lwt_list.iter_s
      (fun limit ->
        let%lwt page = list_records db ~fields:[("limit", limit)] in
        check_page ("limit " ^ limit) page (List.rev expected) ;
        Lwt.return_unit )
      ["0"; "101"; "-1"]
  in
  let%lwt () =
    Lwt_list.iteri_s
      (fun i expected ->
        let%lwt record = get_record db (rkey i) in
        same (Printf.sprintf "record %d" i) expected record ;
        let cid = Yojson.Safe.Util.(member "cid" expected |> to_string) in
        let%lwt record = get_record db (rkey i) ~fields:[("cid", cid)] in
        same (Printf.sprintf "record %d by cid" i) expected record ;
        let other = Cid.to_string (Cid.create Dcbor (text (i + 20))) in
        let%lwt error =
          get_record db (rkey i) ~status:400 ~fields:[("cid", other)]
        in
        check string "another version" "RecordNotFound"
          Yojson.Safe.Util.(member "error" error |> to_string) ;
        Lwt.return_unit )
      expected
  in
  let%lwt error = get_record db "missing" ~status:400 in
  check string "no record" "RecordNotFound"
    Yojson.Safe.Util.(member "error" error |> to_string) ;
  let%lwt page =
    get db Api.Repo.ListRecords.handler "com.atproto.repo.listRecords"
      [("collection", "com.example.other")]
  in
  check_page "another collection" page [] ;
  nothing_left () ;
  Lwt.return_unit

(* the database has records as texts, and these have more bytes than characters, and zeros
   in between *)
let test_bytes db store () =
  let counts = [10; 20_000; 50_000; 50_000; 400_000; 10] in
  let%lwt () =
    Lwt_list.iteri_s
      (fun i count ->
        let text = String.concat "" (List.init count (fun _ -> "\u{e9}\000")) in
        put store (rkey (50 + i)) (object_with (`String text)) )
      counts
  in
  let%lwt () =
    Lwt_list.iteri_s
      (fun i _ ->
        let%lwt expected = expected store (rkey (50 + i)) in
        let%lwt record = get_record db (rkey (50 + i)) in
        same "the same" expected record ;
        Lwt.return_unit )
      counts
  in
  let%lwt data =
    User_store.get_small_record store (path (rkey 51)) ~max_size:60_006
  in
  check (option int) "small enough" (Some 60_006) (Option.map Bytes.length data) ;
  let%lwt data =
    User_store.get_small_record store (path (rkey 51)) ~max_size:60_005
  in
  check bool "too large" true (Option.is_none data) ;
  Lwt.return_unit

(* a damaged record is an error, like before *)
let test_damaged db store () =
  let%lwt () = put store (rkey 99) (Bytes.sub (text 1000) 0 900) in
  let%lwt _ = list_records db ~status:500 in
  let%lwt _ = get_record db (rkey 99) ~status:500 in
  let%lwt _ = get_record db (rkey 0) in
  let%lwt () = put store (rkey 99) (text 3) in
  let%lwt _ = list_records db in
  nothing_left () ; Lwt.return_unit

let records_of page = Yojson.Safe.Util.(member "records" page |> to_list)

(* the ones around a record that's too large are still sent *)
let test_too_large db store () =
  let%lwt () = put store (rkey 99) (text (User_store.max_record_size - 100)) in
  let%lwt _ = get_record db (rkey 99) in
  let%lwt () = put store (rkey 99) (text User_store.max_record_size) in
  let%lwt error = get_record db (rkey 99) ~status:500 in
  check string "why" "the record is too large"
    Yojson.Safe.Util.(member "message" error |> to_string) ;
  let%lwt () = put store (rkey 98) (text 200_000) in
  let%lwt last = expected store (rkey 98) in
  let%lwt page = list_records db ~fields:[("limit", "2")] in
  check bool "the other one" true
    (List.equal Yojson.Safe.equal
       (List.map Yojson.Safe.sort (records_of page))
       [Yojson.Safe.sort last] ) ;
  let%lwt page = list_records db ~fields:[("limit", "1")] in
  check int "nothing else on this page" 0 (List.length (records_of page)) ;
  check string "the next one starts after it"
    (rkey 99 ^ path (rkey 99))
    Yojson.Safe.Util.(member "cursor" page |> to_string) ;
  let%lwt () = put store (rkey 99) (text 3) in
  let%lwt () = put store (rkey 98) (text 3) in
  nothing_left () ; Lwt.return_unit

(* whether the connection is closed instead of ending the response like a complete one *)
let is_cut_off response =
  match Dream.field response Util.Http.response_failed with
  | Some failed ->
      not (Lwt.is_sleeping failed)
  | None ->
      false

(* a page ends when its account is deactivated *)
let test_deactivated db store () =
  let%lwt () = put store (rkey 98) (text 900_000) in
  let targets =
    [ ( Api.Repo.ListRecords.handler
      , Printf.sprintf
          "/xrpc/com.atproto.repo.listRecords?repo=%s&collection=%s" did
          collection )
    ; ( Api.Repo.GetRecord.handler
      , Printf.sprintf
          "/xrpc/com.atproto.repo.getRecord?repo=%s&collection=%s&rkey=%s" did
          collection (rkey 98) ) ]
  in
  let is_whole response =
    let%lwt body = Dream.body response in
    let is_json =
      match Yojson.Safe.from_string body with _ -> true | exception _ -> false
    in
    check bool "is cut off" (not is_json) (is_cut_off response) ;
    Lwt.return is_json
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (handler, target) ->
        let start () =
          let%lwt response =
            handler ({req= Dream.request ~target ""; db} : Xrpc.init)
          in
          check int "started" 200 (Dream.status_to_int (Dream.status response)) ;
          let%lwt () = Lwt_unix.sleep 0.15 in
          nothing_left () ; Lwt.return response
        in
        let%lwt response = start () in
        let%lwt whole = is_whole response in
        check bool "can wait" true whole ;
        let%lwt response = start () in
        let%lwt () = Data_store.deactivate_actor did db in
        let%lwt whole = is_whole response in
        check bool "ends" false whole ;
        let%lwt () = Data_store.activate_actor did db in
        nothing_left () ; Lwt.return_unit )
      targets
  in
  put store (rkey 98) (text 3)

(* a page of large records *)
let test_memory db store () =
  let zeros = object_with (`Array (Array.make 1_000_000 (`Integer 0L))) in
  let%lwt () =
    Lwt_list.iter_s
      (fun i -> put store (rkey (100 + i)) zeros)
      (List.init 10 Fun.id)
  in
  Gc.compact () ;
  let words () = (Gc.quick_stat ()).heap_words in
  let before = words () in
  let target =
    Printf.sprintf
      "/xrpc/com.atproto.repo.listRecords?repo=%s&collection=%s&limit=10" did
      collection
  in
  let longest = ref 0. and is_over = ref false in
  let watch =
    let rec go last =
      if !is_over then Lwt.return_unit
      else
        let%lwt () = Lwt_unix.sleep 0.001 in
        let now = Unix.gettimeofday () in
        longest := Float.max !longest (now -. last) ;
        go now
    in
    go (Unix.gettimeofday ())
  in
  let%lwt response =
    Api.Repo.ListRecords.handler
      ({req= Dream.request ~target ""; db} : Xrpc.init)
  in
  let%lwt body = Dream.body response in
  let size = String.length body in
  is_over := true ;
  let%lwt () = watch in
  check bool "all of it" true (size > 20_000_000 && size < 20_010_000) ;
  let used = (words () - before) * 8 / 1024 / 1024 in
  (* 20 MB of them are the body, which may have been copied *)
  if used > 150 then failf "it took %d MB" used ;
  if !longest > 0.25 then failf "others had to wait for %.3f s" !longest ;
  nothing_left () ;
  Lwt.return_unit

let () =
  Dream.initialize_log ~enable:false () ;
  let db, store = Lwt_main.run (open_repo ()) in
  let test name f =
    test_case name `Quick (fun () ->
        Lwt_main.run
          (Lwt.finalize (fun () -> Lwt_unix.with_timeout 60. (f db)) clean_up) )
  in
  run "record responses"
    [ ( "responses"
      , [ test "pieces" test_pieces
        ; test "without records" test_without_records
        ; test "turns" test_turns
        ; test "many addresses" test_many_addresses
        ; test "long turns" test_long_turns
        ; test "pauses" test_pauses
        ; test "busy database" test_busy_database
        ; test "changes in between" test_changes
        ; test "errors" test_errors
        ; test "many waiting" test_many_waiting
        ; test "client gone" test_client_gone ] )
    ; ( "endpoints"
      , [ test "list and get" (fun db -> test_list_records db store)
        ; test "bytes" (fun db -> test_bytes db store)
        ; test "damaged records" (fun db -> test_damaged db store)
        ; test "too large" (fun db -> test_too_large db store)
        ; test "deactivated account" (fun db -> test_deactivated db store)
        ; test "memory" (fun db -> test_memory db store) ] ) ]
