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
      let%lwt item =
        Sequencer.append_commit conn ~did ~commit:cid ~rev ~blocks ~ops ()
      in
      let%lwt () = Sequencer.publish_commit item in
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

(* an event is saved before the commit that it's for, and published after *)
let test_late_event () =
  with_db (fun conn ->
      let did = "did:example:dave" in
      let sequence_identity () = Sequencer.sequence_identity conn ~did () in
      let append_commit () =
        Sequencer.append_commit conn ~did ~commit:(mk_cid ()) ~rev:"abcdef"
          ~blocks:(mk_blocks ()) ~ops:[] ()
      in
      (* go past what the other tests left in the bus *)
      let%lwt last = Lwt_list.map_s sequence_identity (List.init 20 ignore) in
      let last = List.fold_left max 0 last in
      let%lwt sub = Sequencer.Bus.subscribe () in
      let%lwt late = append_commit () in
      let%lwt next = sequence_identity () in
      Alcotest.(check (list int)) "seqs" [last + 1; last + 2] [late.seq; next] ;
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
        receive "not published yet" ~cursor:last ~expected:[late.seq; next]
          (fun () -> Lwt.return_unit )
      in
      let%lwt () =
        receive "published late" ~cursor:last ~expected:[late.seq; next; next + 1]
          (fun () ->
            let%lwt () = Lwt_unix.sleep 0.05 in
            let%lwt () = Sequencer.publish_commit late in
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
        [late.seq; next; next + 1]
        (List.rev !received) ;
      (* the commit couldn't be saved *)
      let%lwt retracted = append_commit () in
      let%lwt next = sequence_identity () in
      let%lwt () = Sequencer.retract_commit conn retracted in
      let%lwt () =
        receive "retracted" ~cursor:(retracted.seq - 1) ~expected:[next]
          (fun () -> Lwt.return_unit )
      in
      (* if it can't be deleted yet, that's done before the next event *)
      let exec sql =
        Util.Sqlite.use_pool conn (fun (module C : Caqti_lwt.CONNECTION) ->
            C.exec Caqti_request.Infix.(Caqti_type.(unit ->. unit) sql) () )
      in
      let%lwt stuck = append_commit () in
      let%lwt () =
        exec
          "CREATE TRIGGER full BEFORE DELETE ON firehose BEGIN SELECT \
           RAISE(ABORT, 'full'); END"
      in
      let%lwt () = Sequencer.retract_commit conn stuck in
      let%lwt latest = Sequencer.DB.latest_seq conn in
      Alcotest.(check int) "still there" stuck.seq latest ;
      let%lwt () = exec "DROP TRIGGER full" in
      let%lwt next = sequence_identity () in
      let%lwt events =
        Sequencer.DB.request_seq_range conn ~earliest_seq:(stuck.seq - 1)
      in
      Alcotest.(check (list (pair int bool)))
        "replaced by the next event"
        [(next, true)]
        (List.map
           (fun ({seq; kind; _} : Sequencer.Types.event) ->
             ( seq
             , match kind with Message (Identity _, _) -> true | _ -> false ) )
           events ) ;
      (* retracting it again leaves the event that took its place alone *)
      let%lwt () = Sequencer.retract_commit conn {stuck with time= 0} in
      let%lwt latest = Sequencer.DB.latest_seq conn in
      Alcotest.(check int) "not deleted" next latest ;
      Lwt.return_unit )

let () =
  let run_test test () =
    try Lwt_main.run (test ()) with e -> Alcotest.fail (Printexc.to_string e)
  in
  Alcotest.run "sequencer"
    [ ("bus", [("publish and order", `Quick, run_test test_bus_publish_order)])
    ; ( "live"
      , [ ("backfill then live", `Quick, run_test test_backfill_then_live)
        ; ("gap healing", `Quick, run_test test_gap_healing)
        ; ("late event", `Quick, run_test test_late_event) ] ) ]
