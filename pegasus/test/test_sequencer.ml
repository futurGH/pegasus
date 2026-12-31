open Pegasus
module D = Dag_cbor
module Dec = Dag_cbor.Decoder

let decode_frame frame =
  let h, rem = Dec.decode_first frame in
  let header_json = D.to_yojson h in
  let t =
    match Sequencer.Types.header_of_yojson header_json with
    | Ok (Message t) ->
        t
    | Ok Error ->
        failwith "expected message frame header; got error"
    | Error err ->
        failwith err
  in
  let payload = Dec.decode_to_yojson rem in
  let open Yojson.Safe.Util in
  let seq = payload |> member "seq" |> to_int in
  let time = payload |> member "time" |> to_string in
  let type_ = payload |> member "$type" |> to_string in
  (seq, t, type_, time, payload)

let with_db (f : Data_store.t -> unit Lwt.t) : unit Lwt.t =
  let tmp = Filename.temp_file "pegasus_sequencer_test" ".db" in
  let%lwt pool =
    Util.Sqlite.connect ~create:true ~write:true
      (Uri.of_string ("sqlite3://" ^ tmp))
  in
  let%lwt () = Migrations.run_migrations Data_store pool in
  let%lwt () = f pool in
  Lwt.return ()

let mk_cid () =
  let block =
    Dag_cbor.encode_yojson (`Assoc [("foo", `Int (Random.int 99999))])
  in
  Cid.create Dcbor block

let mk_blocks () = Bytes.create 16

let test_bus_publish_order () =
  with_db (fun conn ->
      (* subscribe before publishing *)
      let%lwt sub = Sequencer.Bus.subscribe () in
      let did = "did:example:alice" in
      let rev = "abcdef" in
      let blocks = mk_blocks () in
      let%lwt _seq = Sequencer.sequence_identity conn ~did () in
      (* publish another event *)
      let cid = mk_cid () in
      let ops =
        [ { Sequencer.Types.action= `Create
          ; path= "app.bsky.feed.post/a1b2c3"
          ; cid= Some (mk_cid ())
          ; prev= None } ]
      in
      let data =
        Sequencer.encode_commit ~did ~commit:cid ~rev ~blocks ~ops ()
      in
      let evt = Sequencer.Parse.parse_commit data |> Result.get_ok in
      let%lwt _seq = Sequencer.sequence_commit conn evt ~data in
      (* drain two events from bus *)
      let%lwt i1 = Sequencer.Bus.wait_next sub in
      let%lwt i2 = Sequencer.Bus.wait_next sub in
      let s1, t1, ty1, _, _ = decode_frame i1.bytes in
      let s2, t2, ty2, _, _ = decode_frame i2.bytes in
      (* strictly increasing seq and correct types *)
      Alcotest.(check bool) "seq increases" true (s2 > s1) ;
      Alcotest.(check string)
        "header t #identity" "#identity"
        (Sequencer.Types.header_t_to_string t1) ;
      Alcotest.(check string) "payload $type identity" "#identity" ty1 ;
      Alcotest.(check string)
        "header t #commit" "#commit"
        (Sequencer.Types.header_t_to_string t2) ;
      Alcotest.(check string) "payload $type commit" "#commit" ty2 ;
      Sequencer.Bus.unsubscribe sub )

let test_backfill_then_live () =
  with_db (fun conn ->
      let did = "did:example:bob" in
      (* add 3 identity events to db without publishing to bus *)
      let time0 = Util.Time.now_ms () in
      let mk_raw did =
        let evt : Sequencer.Types.identity_evt = {did; handle= None} in
        Dag_cbor.encode_yojson @@ Sequencer.Encode.format_identity evt
      in
      let%lwt _ =
        Sequencer.DB.append_event conn ~t:`Identity ~time:(time0 + 1)
          ~data:(mk_raw (did ^ ":1"))
      in
      let%lwt _ =
        Sequencer.DB.append_event conn ~t:`Identity ~time:(time0 + 2)
          ~data:(mk_raw (did ^ ":2"))
      in
      let%lwt _ =
        Sequencer.DB.append_event conn ~t:`Identity ~time:(time0 + 3)
          ~data:(mk_raw (did ^ ":3"))
      in
      (* start live stream with cursor=0, should receive 4 events; 3 backfill + 1 live *)
      let collected = ref [] in
      let waiter, wakener = Lwt.wait () in
      let send bytes =
        let seq, t, ty, _time, _payload = decode_frame bytes in
        collected := !collected @ [(seq, t, ty)] ;
        if List.length !collected >= 4 then Lwt.wakeup_later wakener () ;
        Lwt.return_unit
      in
      let stream =
        Lwt.catch
          (fun () ->
            Sequencer.Live.stream_with_backfill ~conn ~cursor:(Some 0) ~send )
          (fun _ -> Lwt.return_unit)
      in
      let _ = Lwt.async (fun () -> stream) in
      (* after starting, publish one live event through bus *)
      let%lwt _ = Lwt_unix.sleep 0.05 in
      let%lwt _ = Sequencer.sequence_identity conn ~did:(did ^ ":live") () in
      (* wait until we have 4 frames, then stop the stream by raising an exception in caller *)
      let%lwt () = waiter in
      let seqs = List.map (fun (s, _, _) -> s) !collected in
      Alcotest.(check int) "received 4 frames" 4 (List.length seqs) ;
      let strictly_increasing =
        List.for_all2 (fun a b -> b > a) seqs (List.tl seqs @ [max_int])
      in
      Alcotest.(check bool) "seq strictly increasing" true strictly_increasing ;
      let tys = List.map (fun (_, t, ty) -> (t, ty)) !collected in
      List.iter
        (fun (t, ty) ->
          Alcotest.(check string)
            "header t identity" "#identity"
            (Sequencer.Types.header_t_to_string t) ;
          Alcotest.(check string) "payload $type identity" "#identity" ty )
        tys ;
      Lwt.return_unit )

let test_gap_healing () =
  with_db (fun conn ->
      let did = "did:example:carol" in
      let time0 = Util.Time.now_ms () in
      (* add 2 identity events to db without publishing *)
      let mk_raw did =
        let evt : Sequencer.Types.identity_evt = {did; handle= None} in
        Dag_cbor.encode_yojson @@ Sequencer.Encode.format_identity evt
      in
      let%lwt _ =
        Sequencer.DB.append_event conn ~t:`Identity ~time:(time0 + 1)
          ~data:(mk_raw (did ^ ":1"))
      in
      let%lwt _ =
        Sequencer.DB.append_event conn ~t:`Identity ~time:(time0 + 2)
          ~data:(mk_raw (did ^ ":2"))
      in
      (* start streaming with cursor=0; expect to get 1,2 via backfill *)
      let collected = ref [] in
      let waiter, wakener = Lwt.wait () in
      let send bytes =
        let seq, _t, _ty, _time, _payload = decode_frame bytes in
        collected := !collected @ [seq] ;
        if List.length !collected >= 4 then Lwt.wakeup_later wakener () ;
        Lwt.return_unit
      in
      let _ =
        Lwt.async (fun () ->
            Lwt.catch
              (fun () ->
                Sequencer.Live.stream_with_backfill ~conn ~cursor:(Some 0) ~send )
              (fun _ -> Lwt.return_unit) )
      in
      (* after stream starts, directly insert identity row with seq=3, then publish identity for seq=4 via bus *)
      let%lwt _ = Lwt_unix.sleep 0.05 in
      let%lwt _ =
        Sequencer.DB.append_event conn ~t:`Identity ~time:(time0 + 3)
          ~data:(mk_raw (did ^ ":3"))
      in
      let%lwt _ = Sequencer.sequence_identity conn ~did:(did ^ ":4") () in
      let%lwt () = waiter in
      (* expect 1,2 from backfill, then healer inserts 3, then bus provides 4 *)
      Alcotest.(check (list int)) "gap healed 1..4" [1; 2; 3; 4] !collected ;
      Lwt.return_unit )

(* events are published after they're saved, so a later one can be first *)
let test_late_event () =
  with_db (fun conn ->
      let did = "did:example:dave" in
      let sequence_identity () = Sequencer.sequence_identity conn ~did () in
      let evt : Sequencer.Types.identity_evt = {did; handle= None} in
      (* go past what the other tests left in the bus *)
      let%lwt last = Lwt_list.map_s sequence_identity (List.init 20 ignore) in
      let last = List.fold_left max 0 last in
      let%lwt sub = Sequencer.Bus.subscribe () in
      let%lwt late =
        Sequencer.DB.append_event conn ~t:`Identity ~time:(Util.Time.now_ms ())
          ~data:(Dag_cbor.encode_yojson @@ Sequencer.Encode.format_identity evt)
      in
      let%lwt next = sequence_identity () in
      Alcotest.(check (list int)) "seqs" [last + 1; last + 2] [late; next] ;
      let receive name ~cursor ~expected f =
        let received = ref [] in
        let done_, wake = Lwt.wait () in
        let send bytes =
          let seq, _, _, _, _ = decode_frame bytes in
          received := seq :: !received ;
          if List.length !received = List.length expected then
            Lwt.wakeup_later wake () ;
          Lwt.return_unit
        in
        let stream =
          Sequencer.Live.stream_with_backfill ~conn ~cursor:(Some cursor) ~send
        in
        let%lwt () = Lwt.pause () in
        let%lwt () = f () in
        let%lwt () = Lwt.pick [done_; stream; Lwt_unix.sleep 5.] in
        Lwt.cancel stream ;
        Alcotest.(check (list int)) name expected (List.rev !received) ;
        Lwt.return_unit
      in
      let%lwt () =
        receive "not published yet" ~cursor:last ~expected:[late; next]
          (fun () -> Lwt.return_unit )
      in
      let%lwt () =
        receive "published late" ~cursor:last
          ~expected:[late; next; next + 1]
          (fun () ->
            let%lwt () = Lwt_unix.sleep 0.05 in
            let time = Util.Time.ms_to_iso8601 (Util.Time.now_ms ()) in
            let bytes =
              Sequencer.Frame.encode_message ~seq:late ~time (Identity evt)
            in
            let%lwt () = Sequencer.Bus.publish {seq= late; bytes} in
            Lwt.map ignore (sequence_identity ()) )
      in
      (* a consumer that was already there gets both, in order *)
      let received = ref [] in
      let live =
        Sequencer.Live.live_loop ~conn ~sub ~start_seq:last ~send:(fun bytes ->
            let seq, _, _, _, _ = decode_frame bytes in
            received := seq :: !received ;
            Lwt.return_unit )
      in
      let%lwt () = Lwt.pick [live; Lwt_unix.sleep 0.2] in
      Alcotest.(check (list int))
        "already connected"
        [late; next; next + 1]
        (List.rev !received) ;
      Lwt.return_unit )

(* fills the firehose much faster than append_event *)
let append_events conn ?(t = "#identity") ?data n =
  let data =
    match data with
    | Some data ->
        data
    | None ->
        Dag_cbor.encode_yojson
        @@ Sequencer.Encode.format_identity
             {did= "did:example:saved"; handle= None}
        |> Bytes.to_string
  in
  let query =
    Caqti_request.Infix.(Caqti_type.(t3 int string string) ->. Caqti_type.unit)
      {| WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n LIMIT ?)
         INSERT INTO firehose (time, t, data) SELECT 1, ?, ? FROM n |}
  in
  Util.Sqlite.use_pool conn (fun (module C : Caqti_lwt.CONNECTION) ->
      C.exec query (n, t, data) )

let range first last = List.init (last - first + 1) (fun i -> first + i)

let sequence_identity conn =
  Sequencer.sequence_identity conn ~did:"did:example:erin" ()

type consumer =
  {received: int list ref; error: string option ref; stream: unit Lwt.t}

(* [send] runs before each event that the consumer gets *)
let consume ?(send = fun _ -> Lwt.return_unit) ~cursor conn =
  let received = ref [] in
  let error = ref None in
  let stream =
    Sequencer.Live.stream_with_backfill ~conn ~cursor ~send:(fun bytes ->
        match decode_frame bytes with
        | seq, _, _, _, _ ->
            let%lwt () = send seq in
            received := seq :: !received ;
            Lwt.return_unit
        | exception Failure _ ->
            let payload =
              Dec.decode_first bytes |> snd |> Dec.decode_to_yojson
            in
            (error :=
               Yojson.Safe.Util.(payload |> member "error" |> to_string_option)
            ) ;
            Lwt.return_unit )
  in
  {received; error; stream}

let rec wait_until ?(timeout = 10.) what f =
  if f () then Lwt.return_unit
  else if timeout <= 0. then Alcotest.failf "timed out waiting until %s" what
  else
    let%lwt () = Lwt_unix.sleep 0.005 in
    wait_until ~timeout:(timeout -. 0.005) what f

(* everything from [expected], in order and once *)
let check_received name expected consumer =
  let%lwt () =
    wait_until
      (Printf.sprintf "%s: %d events" name (List.length expected))
      (fun () -> List.length !(consumer.received) >= List.length expected)
  in
  (* anything that's sent twice would come now *)
  let%lwt () = Lwt_unix.sleep 0.02 in
  let received = List.rev !(consumer.received) in
  Alcotest.(check int)
    (name ^ ": number of events")
    (List.length expected) (List.length received) ;
  Alcotest.(check bool) (name ^ ": the right events") true (expected = received) ;
  Alcotest.(check (option string)) (name ^ ": no error") None !(consumer.error) ;
  Lwt.return_unit

let test_far_behind () =
  with_db (fun conn ->
      let%lwt () = append_events conn 3210 in
      let check cursor =
        let consumer = consume conn ~cursor:(Some cursor) in
        let%lwt () =
          check_received
            (Printf.sprintf "cursor %d" cursor)
            (range (cursor + 1) 3210)
            consumer
        in
        Lwt.return (cursor, consumer)
      in
      let%lwt consumers =
        Lwt_list.map_s check
          [0; 1; 1209; 2209; 2210; 2709; 2710; 2711; 3209; 3210]
      in
      (* all of them go on with live events *)
      let%lwt _ = sequence_identity conn in
      let%lwt _ = sequence_identity conn in
      Lwt_list.iter_s
        (fun (cursor, consumer) ->
          let%lwt () =
            check_received
              (Printf.sprintf "live after cursor %d" cursor)
              (range (cursor + 1) 3212)
              consumer
          in
          Lwt.cancel consumer.stream ; Lwt.return_unit )
        consumers )

let test_large_gap () =
  with_db (fun conn ->
      let%lwt () = append_events conn 5 in
      let with_cursor = consume conn ~cursor:(Some 3) in
      let without_cursor = consume conn ~cursor:None in
      let%lwt () = check_received "backfill" [4; 5] with_cursor in
      (* saved, but not published *)
      let%lwt () = append_events conn 2600 in
      let%lwt _ = sequence_identity conn in
      let%lwt () = check_received "with a cursor" (range 4 2606) with_cursor in
      let%lwt () =
        check_received "without a cursor" (range 6 2606) without_cursor
      in
      Lwt.cancel with_cursor.stream ;
      Lwt.cancel without_cursor.stream ;
      Lwt.return_unit )

(* a consumer that's cut off can continue where it was *)
let test_slow_consumer () =
  with_db (fun conn ->
      let blocked, unblock = Lwt.wait () in
      let send = function 2 -> blocked | _ -> Lwt.return_unit in
      let consumer = consume conn ~cursor:(Some 0) ~send in
      let%lwt () = Lwt_unix.sleep 0.05 in
      let%lwt _ =
        Lwt_list.iter_s
          (fun _ -> Lwt.map ignore (sequence_identity conn))
          (range 1 1200)
      in
      Lwt.wakeup_later unblock () ;
      let%lwt () = consumer.stream in
      Alcotest.(check (option string))
        "error" (Some "ConsumerTooSlow") !(consumer.error) ;
      let received = List.rev !(consumer.received) in
      let last = List.length received in
      Alcotest.(check bool) "stopped early" true (last < 1200) ;
      Alcotest.(check (list int)) "before the error" (range 1 last) received ;
      let consumer = consume conn ~cursor:(Some last) in
      let%lwt () = check_received "after" (range (last + 1) 1200) consumer in
      Lwt.cancel consumer.stream ; Lwt.return_unit )

(* everyone who still waits is served before the pool closes, but nobody else *)
let test_closing_the_database () =
  with_db (fun conn ->
      let freed, free = Lwt.wait () in
      let holder =
        Util.Sqlite.use_pool conn (fun _ -> Lwt.map Result.ok freed)
      in
      let query _ =
        Lwt.map ignore
          (Util.Sqlite.use_pool ~timeout:5. conn (fun _ -> Lwt.return_ok ()))
      in
      let before = List.map query (range 1 20) in
      let closed = Util.Sqlite.close conn in
      let refused n =
        match%lwt query n with
        | () ->
            Alcotest.fail "should have been refused"
        | exception Util.Closable.Ended ->
            Lwt.return_unit
      in
      let after = List.map refused (range 1 20) in
      Lwt.wakeup_later free () ;
      let%lwt () = Lwt.join ((holder :: before) @ after) in
      let%lwt () = closed in
      Alcotest.(check int)
        "closed" 0
        (Caqti_lwt_unix.Pool.size conn.connections) ;
      refused 0 )

let () =
  let run_test test () =
    try Lwt_main.run (test ()) with e -> Alcotest.fail (Printexc.to_string e)
  in
  Alcotest.run "sequencer"
    [ ("bus", [("publish and order", `Quick, run_test test_bus_publish_order)])
    ; ( "live"
      , [ ("backfill then live", `Quick, run_test test_backfill_then_live)
        ; ("gap healing", `Quick, run_test test_gap_healing)
        ; ("late event", `Quick, run_test test_late_event)
        ; ("far behind", `Quick, run_test test_far_behind)
        ; ("large gap", `Quick, run_test test_large_gap)
        ; ("slow consumer", `Quick, run_test test_slow_consumer)
        ; ("closing the database", `Quick, run_test test_closing_the_database)
        ] ) ]
