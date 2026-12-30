(* who's told when a space changes. the other servers and the apps are all on this machine,
   and the clock only moves when a test says so *)

open Alcotest
open Pegasus
open Lwt.Infix
open Space_requests
module Outbox = Space.Outbox
module Notifier = Space.Notifier
module Updates = Space.Updates
module Room = Space.Room
module Remote = Space.Remote
module Clock = Space.Clock
module Tid = Mist.Tid

let minute = Util.Time.minute

let hour = Util.Time.hour

let day = Util.Time.day

(* the clock *)

let time = ref 0

let sleepers : (int * unit Lwt.u) list ref = ref []

let sleep seconds =
  let sleeper, wake = Lwt.wait () in
  sleepers := (!time + int_of_float (seconds *. 1000.), wake) :: !sleepers ;
  sleeper

let advance ms =
  time := !time + ms ;
  let due, others = List.partition (fun (at, _) -> at <= !time) !sleepers in
  sleepers := others ;
  List.iter (fun (_, wake) -> Lwt.wakeup_later wake ()) due ;
  Lwt.pause ()

(* other servers *)

let method_path name = "/xrpc/com.atproto.space." ^ name

type received = {token: string option; body: Json.t}

(* by method, the last one is first *)
let received : (string, received) Hashtbl.t = Hashtbl.create 10

let get_received name = List.rev (Hashtbl.find_all received name)

let forget_received () = Hashtbl.reset received

let answer_with name (answer : received -> Dream.response Lwt.t) =
  Hashtbl.replace answers (method_path name) (fun req ->
      let%lwt body = Dream.body req in
      let token =
        Option.map
          (fun header ->
            check bool "bearer" true
              (String.starts_with ~prefix:"Bearer " header) ;
            String.sub header 7 (String.length header - 7) )
          (Dream.header req "Authorization")
      in
      check (option string) "sent as json" (Some "application/json")
        (Dream.header req "Content-Type") ;
      let request = {token; body= Json.from_string body} in
      Hashtbl.add received name request ;
      answer request )

let answer_status name status =
  answer_with name (fun _ -> Dream.empty (Dream.int_to_status status))

(* what an app says that it wants to be registered *)
let confirm {body; _} =
  respond_json (`Assoc [("challenge", member "challenge" body)]) ()

let publish ?(key = k256 forum_key) ~endpoint did =
  let multikey =
    let did_key = Kleidos.(pubkey_to_did_key (derive_pubkey key)) in
    String.sub did_key 8 (String.length did_key - 8)
  in
  `Assoc
    [ ("id", `String did)
    ; ( "verificationMethod"
      , `List
          [ `Assoc
              [ ("id", `String (did ^ "#atproto"))
              ; ("type", `String "Multikey")
              ; ("controller", `String did)
              ; ("publicKeyMultibase", `String multikey) ] ] )
    ; ( "service"
      , `List
          [ `Assoc
              [ ("id", `String "#atproto_pds")
              ; ("type", `String "AtprotoPersonalDataServer")
              ; ("serviceEndpoint", `String endpoint) ] ] ) ]
  |> Id_resolver.Did.Document.of_yojson |> Result.get_ok
  |> Ttl_cache.String_cache.set Id_resolver.Did.cache did

(* what's in the cache is what a new lookup finds *)
let make_known did =
  Ttl_cache.String_cache.set Id_resolver.Did.lookups.settled did None

(* nor can a new lookup find it. no test may ask a real server *)
let make_unknown did =
  Ttl_cache.String_cache.set Id_resolver.Did.lookups.settled did
    (Some "can't be looked up")

(* what's still there to be sent *)

type row =
  { kind: string
  ; space: string
  ; app: string
  ; attempts: int
  ; next_attempt_at: int
  ; expires_at: int }

let get_outbox db : row list Lwt.t =
  Util.Sqlite.use_pool db (fun (module C : Caqti_lwt.CONNECTION) ->
      let open Caqti_request.Infix in
      C.collect_list
        (Caqti_type.(unit ->* t2 (t3 string string string) (t3 int int int))
           ~oneshot:true
           "SELECT kind, space, token, attempts, next_attempt_at, expires_at \
            FROM space_notice ORDER BY id" )
        () )
  >|= List.map
        (fun ((kind, space, app), (attempts, next_attempt_at, expires_at)) ->
          {kind; space; app; attempts; next_attempt_at; expires_at} )

let check_outbox db what expected =
  get_outbox db
  >|= List.map (fun {kind; space; app; _} -> (kind, space, app))
  >|= check (list (triple string string string)) what expected

let execute db sql =
  Util.Sqlite.use_pool db (fun (module C : Caqti_lwt.CONNECTION) ->
      let open Caqti_request.Infix in
      C.exec (Caqti_type.(unit ->. unit) ~oneshot:true sql) () )

(* waits for something that happens in the background *)
let wait_until what condition =
  let rec wait n =
    if condition () then Lwt.return_unit
    else if n = 0 then fail ("waited too long until " ^ what)
    else
      let%lwt () = Lwt_unix.sleep 0.002 in
      wait (n - 1)
  in
  wait 2500

(* until every app that isn't slow has got everything *)
let settle () =
  wait_until "apps were told" (fun () ->
      Hashtbl.length Updates.ready = 0 && Updates.room.taken = [] )

(* other names of this machine. each counts as a host of its own *)
let other_hosts =
  let ( let* ) list f = List.concat_map f list in
  let* a = ["0x7f"; "127"] in
  let* b = ["0"; "00"; "0x0"] in
  let* c = ["0"; "00"; "0x0"] in
  let* d = ["1"; "01"; "001"] in
  let host = String.concat "." [a; b; c; d] in
  if host = "127.0.0.1" then [] else [host]

let at_host host origin =
  Str.global_replace (Str.regexp_string "127.0.0.1") host origin

(* until [f] is done *)
let with_limits (room : Room.t) limits f =
  let before = room.limits in
  room.limits <- limits ;
  Lwt.finalize f (fun () ->
      room.limits <- before ;
      Lwt.return_unit )

let prove origin =
  Room.note_speed (Remote.host_of_endpoint origin) ~answered:true ~seconds:0.

let with_db f =
  with_db (fun db ->
      Hashtbl.reset answers ;
      forget_received () ;
      Hashtbl.reset Rate_limiter.Route.limiters ;
      Hashtbl.reset Auth.Verifiers.space_credentials.buckets ;
      Hashtbl.reset Notifier.running ;
      Notifier.turns_again_at := 0. ;
      Hashtbl.reset Updates.apps ;
      Hashtbl.reset Updates.ready ;
      Hashtbl.reset Room.speeds ;
      List.iter
        (fun (room : Room.t) ->
          room.taken <- [] ;
          Hashtbl.reset room.served )
        [Notifier.room; Updates.room] ;
      sleepers := [] ;
      time := Util.Time.now_ms () ;
      (Clock.now := fun () -> !time) ;
      Clock.sleep := sleep ;
      Clock.jitter := Fun.id ;
      let%lwt origin = serve () in
      publish forum ~endpoint:origin ;
      publish reader_did ~endpoint:"https://reader.invalid"
        ~key:(k256 reader_key) ;
      publish did ~endpoint:Env.host_endpoint ~key:Env.jwt_key ;
      publish other_did ~endpoint:Env.host_endpoint ~key:Env.jwt_key ;
      Ttl_cache.String_cache.clear Id_resolver.Did.lookups.settled ;
      List.iter make_known [forum; reader_did; did; other_did] ;
      let%lwt () = f db origin in
      settle () )

let path = "com.example.post/a"

let run = Notifier.run_due

(* what's told to the authority of a space on another server *)

let lobby = uri ~authority:forum "lobby"

let public_policy = full_policy ~public_read:true ~public_write:true ()

let create_public ?skey db = create_with_policy ?skey db public_policy

let confirm_registration = "confirmRegistration"

let notify_space_update = "notifySpaceUpdate"

let set_up_app () =
  answer_with confirm_registration confirm ;
  answer_status notify_space_update 200

let notify ?(token = "secret") endpoint =
  ("notify", `Assoc [("endpoint", `String endpoint); ("token", `String token)])

let register ?token ?delegation_token db space endpoint =
  succeed ~auth:Anonymous db "authorizeSpaceSync"
    (authorization ?token:delegation_token space [notify ?token endpoint])

let notify_repo_update = "notifyRepoUpdate"

let get_latest ?(repo = did) space =
  let%lwt store = User_store.connect repo in
  Store.read store (fun conn -> Store.get_repo conn (parsed space))
  >|= Option.get

let update_fields ?(repo = did) ~rev ~data space =
  [ ("space", `String space)
  ; ("repo", `String repo)
  ; ("repoRev", `String rev)
  ; ("data", Hermes.lex_bytes_to_yojson data) ]

let latest_update ?repo space =
  let%lwt {rev; hash} = get_latest ?repo space in
  Lwt.return (`Assoc (update_fields ?repo ~rev ~data:(Lthash.digest hash) space))

let json =
  testable (fun f json -> Fmt.string f (Json.pretty_to_string json)) ( = )

let test_repo_notice db _ =
  answer_status notify_repo_update 200 ;
  let%lwt _ = put db lobby path in
  let%lwt () = check_outbox db "noted" [("repo", lobby, "")] in
  check int "not sent yet" 0 (List.length (get_received notify_repo_update)) ;
  let%lwt () = run db in
  let%lwt expected = latest_update lobby in
  ( match get_received notify_repo_update with
  | [{token= Some token; body}] ->
      check json "the update" expected body ;
      let _, claims = Result.get_ok (Jwt.decode_jwt token) in
      List.iter
        (fun (name, expected) -> check string name expected (text name claims))
        [ ("iss", did)
        ; ("aud", forum ^ "#atproto_pds")
        ; ("lxm", "com.atproto.space.notifyRepoUpdate") ] ;
      let public_key =
        Kleidos.(parse_multikey_str (privkey_to_multikey Env.jwt_key))
        |> Kleidos.derive_pubkey
      in
      check bool "signed" true
        (Result.is_ok (Jwt.verify_jwt token ~pubkey:public_key))
  | requests ->
      failf "got %d requests" (List.length requests) ) ;
  let%lwt () = check_outbox db "nothing left" [] in
  (* everything that changes a repo is told, with the state that it leaves *)
  let changes =
    [ ( "createRecord"
      , in_repo lobby
          [("collection", `String "com.example.post"); ("record", record "b")]
      )
    ; ("putRecord", at lobby path [("record", record "c")])
    ; ("deleteRecord", at lobby path [])
    ; ("applyWrites", in_repo lobby (apply [create_ path; delete_ path]))
    ; ("clearRecords", in_repo lobby []) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields) ->
        forget_received () ;
        let%lwt _ = succeed db name fields in
        let%lwt () = run db in
        let%lwt expected = latest_update lobby in
        Lwt.return
          (check (list json) name [expected]
             (List.map
                (fun {body; _} -> body)
                (get_received notify_repo_update) ) ) )
      changes
  in
  (* what doesn't, isn't *)
  let%lwt _ = succeed db "clearRecords" (in_repo lobby []) in
  let%lwt _ = succeed db "deleteRecord" (at lobby path []) in
  let%lwt _ = succeed db "applyWrites" (in_repo lobby (apply [])) in
  let%lwt () =
    refuse db "applyWrites"
      (in_repo lobby (apply [create_ path; create_ path]))
      (400, "RecordAlreadyExists")
  in
  let%lwt () = check_outbox db "no changes" [] in
  (* the account's own spaces are on this server *)
  let%lwt own = create_space db "own" in
  let%lwt _ = put db own path in
  check_outbox db "its own space" []

(* the time in minutes after the first attempt when each of the others is due, up to the
   one that's the last *)
let rec check_attempts db ~count ~start = function
  | [] ->
      let%lwt () = check_outbox db "gave up" [] in
      let before = count () in
      let%lwt () = advance (30 * day) in
      let%lwt () = run db in
      Lwt.return (check int "nothing after that" before (count ()))
  | minutes :: rest ->
      let before = count () in
      let due = start + (minutes * minute) in
      let%lwt rows = get_outbox db in
      check (list int) "next attempt" [due]
        (List.map (fun row -> row.next_attempt_at) rows) ;
      let%lwt () = advance (due - 1 - !time) in
      let%lwt () = run db in
      check int "not too early" before (count ()) ;
      let%lwt () = advance 1 in
      let%lwt () = run db in
      check int
        (Printf.sprintf "after %d minutes" minutes)
        (before + 1) (count ()) ;
      check_attempts db ~count ~start rest

let count_received name () = List.length (get_received name)

let test_repo_retries db _ =
  answer_status notify_repo_update 503 ;
  let%lwt _ = put db lobby path in
  let start = !time in
  let%lwt () = run db in
  let count = count_received notify_repo_update in
  check int "sent at once" 1 (count ()) ;
  (* it takes twice as long each time, and at most an hour. the first failure after a day
     is the last one *)
  let%lwt () =
    check_attempts db ~count ~start
      ([1; 3; 7; 15; 31; 63] @ List.init 23 (fun i -> 63 + ((i + 1) * 60)))
  in
  check int "in all" 30 (count ()) ;
  (* the next change is a new start *)
  answer_status notify_repo_update 503 ;
  let%lwt _ = put db lobby path ~value:(record "b") in
  let%lwt () = run db in
  let%lwt () = advance (10 * hour) in
  let%lwt () = run db in
  let%lwt () = advance (10 * hour) in
  let%lwt () = run db in
  let%lwt rows = get_outbox db in
  check (list int) "failed" [3] (List.map (fun row -> row.attempts) rows) ;
  let%lwt _ = put db lobby path ~value:(record "c") in
  let%lwt rows = get_outbox db in
  check
    (list (triple int int int))
    "as if nothing had failed"
    [(0, !time, !time + day)]
    (List.map
       (fun row -> (row.attempts, row.next_attempt_at, row.expires_at))
       rows ) ;
  answer_status notify_repo_update 200 ;
  forget_received () ;
  let%lwt () = run db in
  let%lwt expected = latest_update lobby in
  check (list json) "only the latest" [expected]
    (List.map (fun {body; _} -> body) (get_received notify_repo_update)) ;
  check_outbox db "arrived" []

(* a server that didn't run for a long time has to try more than once *)
let test_late_retries db origin =
  answer_status notify_repo_update 503 ;
  let%lwt _ = put db lobby path in
  set_up_app () ;
  answer_status notify_space_update 503 ;
  let%lwt space = create_public db in
  let%lwt _ = register db space origin in
  let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
  let count name = count_received name () in
  let rec retry n =
    if n = 0 then Lwt.return_unit
    else
      let%lwt () = run db in
      let%lwt () = advance (12 * hour) in
      retry (n - 1)
  in
  let%lwt () = advance (60 * day) in
  let%lwt () = retry 7 in
  let%lwt () =
    check_outbox db "not given up"
      [("repo", lobby, ""); ("deleted", space, "secret")]
  in
  let%lwt () = retry 1 in
  let%lwt () = check_outbox db "given up" [] in
  check int "the authority was asked" 8 (count notify_repo_update) ;
  check int "the app was asked" 8 (count notify_space_update) ;
  Lwt.return_unit

let test_delays _ _ =
  let app : Store.registration = {endpoint= "https://a.example"; token= "t"} in
  let delays kind =
    List.init 8 (fun i -> Outbox.delay kind ~attempts:(i + 1) / minute)
  in
  check (list int) "to an authority"
    [1; 2; 4; 8; 16; 32; 60; 60]
    (delays Repo_changed) ;
  let to_app = [1; 10; 60; 360; 720; 720; 720; 720] in
  check (list int) "that a space is gone" to_app (delays (Space_deleted app)) ;
  check (list int) "that it isn't registered" to_app
    (delays (Registration_expired (app, "a"))) ;
  check int "after a very long time" 60
    (Outbox.delay Repo_changed ~attempts:1_000_000 / minute) ;
  List.iter
    (fun attempts ->
      check bool "never longer than the longest one" true
        (Outbox.delay Repo_changed ~attempts <= Outbox.max_delay) )
    (List.init 100 succ) ;
  Lwt.return_unit

(* with the clock's own jitter, and not the one for tests *)
let jitter = !Clock.jitter

let test_jitter db origin =
  let values = List.init 2000 (fun _ -> jitter 1000) in
  let smallest = List.fold_left min max_int values in
  let largest = List.fold_left max 0 values in
  check bool "at least half" true (smallest >= 500 && smallest < 550) ;
  check bool "at most all of it" true (largest <= 1000 && largest > 950) ;
  List.iter
    (fun ms ->
      let delay = jitter ms in
      check bool "short ones" true (delay >= ms / 2 && delay <= ms) )
    [0; 1; 2; 3] ;
  (Clock.jitter := fun delay -> delay - 7) ;
  answer_status notify_repo_update 500 ;
  let%lwt _ = put db lobby path in
  let%lwt () = run db in
  let%lwt () =
    get_outbox db
    >|= fun rows ->
    check (list int) "used"
      [minute - 7]
      (List.map (fun row -> row.next_attempt_at - !time) rows)
  in
  set_up_app () ;
  answer_status notify_space_update 500 ;
  let%lwt space = create_public db in
  let%lwt _ = register db space origin in
  let%lwt _ = put db space path in
  let%lwt () = settle () in
  check (list int) "also for apps"
    [10_000 - 7]
    (List.map (fun (until, _) -> until - !time) !sleepers) ;
  Lwt.return_unit

(* that an xrpc method answers with *)
let answer_error ?content_type name status error =
  answer_with name
    (respond ?content_type
       ~status:(Dream.int_to_status status)
       (Json.to_string (`Assoc [("error", `String error)])) )

(* which answers are final *)
let test_answers db origin =
  let expect_after attempts what ~is_final =
    let%lwt _ = put db lobby path ~value:(record what) in
    let%lwt () = run db in
    let rec go = function
      | 1 ->
          Lwt.return_unit
      | n ->
          let%lwt () =
            check_outbox db (what ^ ", at first") [("repo", lobby, "")]
          in
          let%lwt () = advance hour in
          let%lwt () = run db in
          go (n - 1)
    in
    let%lwt () = go attempts in
    let%lwt () =
      check_outbox db what (if is_final then [] else [("repo", lobby, "")])
    in
    execute db "DELETE FROM space_notice"
  in
  let expect = expect_after 1 in
  let%lwt () =
    Lwt_list.iter_s
      (fun status ->
        answer_status notify_repo_update status ;
        expect (string_of_int status) ~is_final:true )
      [200; 204]
  in
  (* these can be from anything between the servers *)
  let%lwt () =
    Lwt_list.iter_s
      (fun status ->
        answer_status notify_repo_update status ;
        expect_after 3 (string_of_int status) ~is_final:false )
      [ 301
      ; 302
      ; 307
      ; 400
      ; 401
      ; 403
      ; 404
      ; 405
      ; 408
      ; 410
      ; 413
      ; 425
      ; 429
      ; 500
      ; 501
      ; 502
      ; 503
      ; 504
      ; 522
      ; 524 ]
  in
  (* the server says no. but the first time, that could be the wrong one *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (status, error) ->
        answer_error notify_repo_update status error ;
        expect_after 2 error ~is_final:true )
      [(400, "SpaceNotFound"); (404, "SpaceNotFound"); (400, "SpaceDeleted")]
  in
  (* that's also what something in front of the server can say *)
  answer_error notify_repo_update 403 "Forbidden" ;
  let%lwt () = expect_after 8 "Forbidden" ~is_final:true in
  (* what the server says can be different soon *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (status, error) ->
        answer_error notify_repo_update status error ;
        expect_after 3 error ~is_final:false )
      [ (400, "FutureRev")
      ; (401, "InvalidToken")
      ; (401, "ExpiredToken")
      ; (401, "AuthenticationRequired")
      ; (400, "InvalidRequest")
      ; (501, "MethodNotImplemented")
      ; (429, "Forbidden")
      ; (503, "SpaceNotFound")
      ; (400, "spacenotfound")
      ; (400, "") ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, body, content_type) ->
        answer_with notify_repo_update
          (respond ~status:`Not_Found ?content_type body) ;
        expect_after 3 what ~is_final:false )
      [ ("a page", {|{"error":"SpaceNotFound"}|}, Some "text/html")
      ; ("broken", {|{"error":"SpaceNotFound"|}, None)
      ; ("a string", {|"SpaceNotFound"|}, None)
      ; ("a list", {|[{"error":"SpaceNotFound"}]|}, None)
      ; ("not a string", {|{"error":["SpaceNotFound"]}|}, None)
      ; ("only a message", {|{"message":"SpaceNotFound"}|}, None)
      ; ("nested", String.make 100_000 '[', None) ]
  in
  (* a wrong answer for a moment doesn't matter *)
  answer_error notify_repo_update 400 "SpaceNotFound" ;
  let%lwt _ = put db lobby path ~value:(record "for a moment") in
  let%lwt () = run db in
  answer_status notify_repo_update 200 ;
  forget_received () ;
  let%lwt () = advance minute in
  let%lwt () = run db in
  let%lwt expected = latest_update lobby in
  check (list json) "arrives a minute later" [expected]
    (List.map (fun {body; _} -> body) (get_received notify_repo_update)) ;
  let%lwt () = check_outbox db "arrived" [] in
  (* a redirect isn't followed, since the token isn't for anyone else *)
  forget_received () ;
  answer_status "elsewhere" 200 ;
  answer_with notify_repo_update (fun _ ->
      redirect_to (origin ^ method_path "elsewhere") () ) ;
  let%lwt () = expect "redirect" ~is_final:false in
  check int "not followed" 0 (count_received "elsewhere" ()) ;
  (* a body that nobody needs *)
  answer_with notify_repo_update (fun _ -> respond "{" ()) ;
  let%lwt () = expect "broken json" ~is_final:true in
  answer_with notify_repo_update (fun _ -> respond (String.make 100_000 'a') ()) ;
  let%lwt () = expect "a large one" ~is_final:false in
  answer_with notify_repo_update
    (respond ~status:`Bad_Request
       (Printf.sprintf {|{"error":"Forbidden","message":%S}|}
          (String.make 100_000 'a') ) ) ;
  let%lwt () = expect_after 2 "a large refusal" ~is_final:false in
  (* one that takes too long *)
  let timeout = !Remote.timeout in
  Remote.timeout := 0.05 ;
  answer_with notify_repo_update (fun _ ->
      let%lwt () = Lwt_unix.sleep 0.3 in
      Dream.empty `OK ) ;
  let%lwt () = expect "slow" ~is_final:false in
  Remote.timeout := timeout ;
  (* nobody there *)
  let%lwt () =
    Lwt_list.iter_s
      (fun endpoint ->
        publish forum ~endpoint ;
        expect endpoint ~is_final:false )
      [ "http://127.0.0.1:1"
      ; "https://forum.invalid"
      ; ""
      ; "x"
      ; "ftp://127.0.0.1"
      ; "http://" ]
  in
  (* a did document without any, or no document *)
  publish_key forum (k256 forum_key) ;
  let%lwt () = expect "no service" ~is_final:false in
  Ttl_cache.String_cache.remove Id_resolver.Did.cache forum ;
  expect "unknown did" ~is_final:false

(* another change while the last one is being told *)
let test_change_while_sending db _ =
  let arrived, arrive = Lwt.wait () in
  let answered, answer = Lwt.wait () in
  answer_with notify_repo_update (fun _ ->
      if Lwt.is_sleeping arrived then Lwt.wakeup_later arrive () ;
      let%lwt () = answered in
      Dream.empty `OK ) ;
  let%lwt _ = put db lobby path in
  let%lwt first = latest_update lobby in
  let running = run db in
  let%lwt () = arrived in
  let%lwt _ = put db lobby path ~value:(record "b") in
  let%lwt second = latest_update lobby in
  let%lwt () = Notifier.start_due db in
  check int "one at a time" 1 (count_received notify_repo_update ()) ;
  Lwt.wakeup_later answer () ;
  let%lwt () = running in
  check (list json) "both" [first; second]
    (List.map (fun {body; _} -> body) (get_received notify_repo_update)) ;
  let%lwt () = check_outbox db "nothing left" [] in
  (* the same if the first one fails *)
  Lwt_list.iter_s
    (fun status ->
      let change () =
        put db lobby path ~value:(record (Tid.now ())) >|= ignore
      in
      let is_first = ref true in
      answer_with notify_repo_update (fun _ ->
          if !is_first then (
            is_first := false ;
            let%lwt () = change () in
            Dream.empty status )
          else Dream.empty `OK ) ;
      forget_received () ;
      let%lwt () = change () in
      let%lwt () = run db in
      check int "the new one is sent at once" 2
        (count_received notify_repo_update ()) ;
      check_outbox db "nothing left" [] )
    [`Bad_Request; `Service_Unavailable]

(* notices are in the database, and could be from before a restart, or about something that
   wasn't saved after all *)
let test_unsaved_changes db _ =
  answer_status notify_repo_update 200 ;
  let%lwt store = User_store.connect did in
  let writes : Store.write list =
    [ Create
        { collection= "com.example.post"
        ; rkey= "a"
        ; value= Mist.Lex.String_map.empty } ]
  in
  let%lwt () =
    match%lwt
      Space.Changes.transact ~did db (fun tx ->
          let%lwt _ = Store.apply_writes tx (parsed lobby) writes in
          failwith "stop" )
    with
    | exception Failure reason when reason = "stop" ->
        Lwt.return_unit
    | () ->
        fail "should have failed"
  in
  let%lwt () = check_outbox db "never noted" [] in
  let%lwt () = Outbox.put_repo_notices ~did [parsed lobby] db in
  let%lwt () = run db in
  let%lwt () = check_outbox db "nothing to tell" [] in
  check int "not told" 0 (count_received notify_repo_update ()) ;
  (* the notice is there by the time that the change is saved, not after it *)
  let%lwt () =
    Store.transact store (fun _ ->
        Outbox.put_repo_notices ~did [parsed lobby] db )
  in
  let%lwt () = check_outbox db "noted" [("repo", lobby, "")] in
  let%lwt _ =
    Store.transact store (fun tx ->
        Store.apply_writes tx (parsed lobby) writes )
  in
  let%lwt () = run db in
  let%lwt expected = latest_update lobby in
  Lwt.return
    (check (list json) "how it is now" [expected]
       (List.map (fun {body; _} -> body) (get_received notify_repo_update)) )

(* a notice can be sent as soon as it's written down, which is before the change that it's
   about is saved *)
let test_change_being_saved db _ =
  answer_status notify_repo_update 200 ;
  let%lwt _ = put db lobby path in
  let%lwt () = run db in
  forget_received () ;
  let ready, noted = Lwt.wait () and go_on, save = Lwt.wait () in
  (* it can be someone else who saves it, with a connection of their own *)
  let theirs = Hashtbl.find User_store.pool_cache did in
  Hashtbl.remove User_store.pool_cache did ;
  let%lwt _ = User_store.connect did in
  let change =
    Space.Changes.save ~tell_apps:true db theirs (fun tx ->
        let%lwt _ =
          Store.apply_writes tx (parsed lobby)
            [ Create
                { collection= "com.example.post"
                ; rkey= "b"
                ; value= Mist.Lex.String_map.empty } ]
        in
        let%lwt () = Outbox.put_repo_notices ~did [parsed lobby] db in
        Lwt.wakeup_later noted () ; go_on )
  in
  let%lwt () = ready in
  let running = run db in
  let%lwt () = Lwt_unix.sleep 0.05 in
  check int "waits" 0 (count_received notify_repo_update ()) ;
  check int "for that" 1 (List.length Notifier.room.taken) ;
  Lwt.wakeup_later save () ;
  let%lwt () = change in
  let%lwt () = running in
  let%lwt () = run db in
  let%lwt expected = latest_update lobby in
  List.iter
    (fun {body; _} -> check json "how it is now" expected body)
    (get_received notify_repo_update) ;
  check bool "told" true (count_received notify_repo_update () > 0) ;
  check_outbox db "nothing left" []

let test_clock_changes db _ =
  answer_status notify_repo_update 500 ;
  let%lwt _ = put db lobby path in
  let%lwt () = run db in
  (* set back by a year. it doesn't take a year until the next attempt *)
  time := !time - (365 * day) ;
  let%lwt () = run db in
  check int "sent" 2 (count_received notify_repo_update ()) ;
  let%lwt () = run db in
  check int "but not over and over" 2 (count_received notify_repo_update ()) ;
  let%lwt () = advance minute in
  let%lwt () = run db in
  let%lwt () = advance minute in
  let%lwt () = run db in
  Lwt.return
    (check int "goes on as usual" 3 (count_received notify_repo_update ()))

let test_accounts_that_leave db _ =
  answer_status notify_repo_update 200 ;
  let%lwt _ = put db lobby path in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = run db in
  let%lwt () = check_outbox db "on hold" [("repo", lobby, "")] in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt () = run db in
  check int "not told" 0 (count_received notify_repo_update ()) ;
  let%lwt () = advance minute in
  let%lwt () = run db in
  check int "once it's back" 1 (count_received notify_repo_update ()) ;
  (* one that doesn't come back *)
  let%lwt _ = put db lobby path ~value:(record "b") in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = run db in
  let%lwt () = advance (day - 1) in
  let%lwt () = run db in
  let%lwt () = check_outbox db "still on hold" [("repo", lobby, "")] in
  let%lwt () = advance hour in
  let%lwt () = run db in
  let%lwt () = check_outbox db "too late" [] in
  check int "never told" 1 (count_received notify_repo_update ()) ;
  (* a deleted account *)
  let%lwt () = Data_store.activate_actor did db in
  let%lwt _ = put db lobby path ~value:(record "c") in
  let%lwt _ = Data_store.delete_actor did db in
  check_outbox db "gone with it" []

(* apps can't find out anything about the spaces of an account that's deactivated, however
   long that is. so they're told as soon as it's back *)
let test_accounts_that_come_back db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let%lwt expired = create_public db ~skey:"expired" in
  let%lwt _ = register db space origin in
  let%lwt _ = register db expired origin in
  let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
  let%lwt () =
    Outbox.put_expirations (parsed expired) ~space_rev:(Tid.now ())
      [{endpoint= origin; token= "secret"}]
      db
  in
  let waiting =
    [("deleted", space, "secret"); ("expired", expired, "secret")]
  in
  let%lwt () = Data_store.deactivate_actor did db in
  let rec wait n =
    if n = 0 then Lwt.return_unit
    else
      let%lwt () = run db in
      let%lwt () = advance day in
      wait (n - 1)
  in
  let%lwt () = wait 40 in
  let%lwt () = check_outbox db "still there" waiting in
  (Clock.sleep := fun _ -> Lwt.return_unit) ;
  let%lwt () = Space.Retention.clean_all db in
  Clock.sleep := sleep ;
  check int "nobody was told" 0 (count_received notify_space_update ()) ;
  let deleted_at () =
    let%lwt store = User_store.connect did in
    let%lwt found =
      Store.read store (fun conn -> Store.get_space conn (parsed space))
    in
    match found with
    | Some (Deleted {deleted_at}) ->
        Lwt.return deleted_at
    | _ ->
        fail "it isn't deleted"
  in
  let%lwt store = User_store.connect did in
  let%lwt () =
    execute store.db "UPDATE space SET deleted_at = 5 WHERE deleted_at > 0"
  in
  let real_time = Util.Time.now_ms () in
  let%lwt () =
    User_store.with_account_lock did (fun () ->
        let%lwt announce = Space.Changes.announce_account ~did in
        Util.Sqlite.use_pool db announce )
  in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt rows = get_outbox db in
  check
    (list (triple int int int))
    "as if it was new"
    [(0, !time, !time + (3 * day)); (0, !time, !time + (3 * day))]
    (List.map
       (fun row -> (row.attempts, row.next_attempt_at, row.expires_at))
       rows ) ;
  let%lwt deleted_at = deleted_at () in
  check bool "as if it was deleted now" true (deleted_at >= real_time) ;
  let%lwt () = run db in
  check int "told" 2 (count_received notify_space_update ()) ;
  check_outbox db "done" []

(* the authority's account can move to another server *)
let test_moved_authority db origin =
  let other_origin =
    Str.global_replace (Str.regexp "127.0.0.1") "localhost" origin
  in
  let hosts = ref [] in
  let note_host answer =
    Hashtbl.replace answers (method_path notify_repo_update) (fun req ->
        let host = Option.get (Dream.header req "Host") in
        hosts := host :: !hosts ;
        if String.starts_with ~prefix:"localhost" host then Dream.empty `OK
        else (
          (* that's what the did's document says by now *)
          publish forum ~endpoint:other_origin ;
          make_known forum ;
          answer () ) )
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, answer) ->
        hosts := [] ;
        publish forum ~endpoint:origin ;
        make_known forum ;
        note_host answer ;
        let%lwt _ = put db lobby path ~value:(record name) in
        let%lwt () = run db in
        check int (name ^ ", asked both") 2 (List.length !hosts) ;
        check_outbox db (name ^ ", arrived") [] )
      [ ( "no space"
        , fun () ->
            respond ~status:`Bad_Request {|{"error":"SpaceNotFound"}|} () )
      ; ("no name", fun () -> Dream.empty `Bad_Request)
      ; ("no answer", fun () -> Dream.empty `Bad_Gateway) ]
  in
  (* one that's supposed to be here, but isn't *)
  publish forum ~endpoint:(Env.host_endpoint ^ "/") ;
  make_known forum ;
  let%lwt _ = put db lobby path ~value:(record "b") in
  let%lwt () = run db in
  (* what's known about where it is could be from before it moved *)
  let%lwt () = check_outbox db "not found" [("repo", lobby, "")] in
  let%lwt () = advance minute in
  let%lwt () = run db in
  let%lwt () = check_outbox db "nobody to tell" [] in
  (* that could be out of date too *)
  publish forum ~endpoint:Env.host_endpoint ;
  make_unknown forum ;
  let%lwt _ = put db lobby path ~value:(record "c") in
  let%lwt () = run db in
  let%lwt () = check_outbox db "can't be looked up now" [("repo", lobby, "")] in
  check int "this server isn't asked" 2 (List.length !hosts) ;
  publish forum ~endpoint:other_origin ;
  let%lwt () = advance minute in
  let%lwt () = run db in
  let%lwt () = check_outbox db "found" [] in
  check int "asked the new one" 3 (List.length !hosts) ;
  (* it says no, and is still the one to ask *)
  publish forum ~endpoint:origin ;
  make_known forum ;
  answer_error notify_repo_update 400 "SpaceDeleted" ;
  forget_received () ;
  let%lwt _ = put db lobby path ~value:(record "d") in
  let%lwt () = run db in
  check int "asked once" 1 (count_received notify_repo_update ()) ;
  let%lwt () = advance minute in
  let%lwt () = run db in
  let%lwt () = check_outbox db "refused" [] in
  check int "asked again" 2 (count_received notify_repo_update ()) ;
  check bool "that's an answer too" true
    (Room.is_proven (Remote.host_of_endpoint origin)) ;
  let host = Env.hostname in
  List.iter
    (fun (endpoint, expected) ->
      check bool endpoint expected (Remote.is_this_server endpoint) )
    [ ("https://" ^ host, true)
    ; ("https://" ^ String.uppercase_ascii host ^ ":443/path", true)
    ; ("https://" ^ host ^ ":8443", false)
    ; ("http://" ^ host, false)
    ; ("https://a." ^ host, false)
    ; ("", false) ] ;
  Lwt.return_unit

let write_as ~repo db space ~text =
  succeed db "putRecord" ~auth:(Session repo)
    (at ~repo space path [("record", record text)])
  >|= ignore

let is_for authority {body; _} =
  (parsed (text "space" body)).authority = authority

(* the places are only shared out by sender and host *)
let same_limits n : Room.limits =
  {all= n; busy= n; unproven= n; unproven_busy= n; sender= 3; host= 3}

let test_fairness db origin =
  (* a server that never answers, and one that does *)
  let slow = "did:web:slow.invalid" in
  publish slow ~endpoint:(at_host "localhost" origin) ;
  let released, release = Lwt.wait () in
  let done_ = ref 0 and at_once = ref 0 and most = ref 0 in
  let count_at_once answer =
    incr at_once ;
    most := max !most !at_once ;
    let%lwt () = answer in
    decr at_once ; Dream.empty `OK
  in
  answer_with notify_repo_update (fun request ->
      if is_for slow request then count_at_once released
      else (incr done_ ; Dream.empty `OK) ) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun i ->
        let%lwt () = advance 1 in
        write_as ~repo:did db (uri ~authority:slow (string_of_int i)) ~text:"a" )
      (List.init 10 Fun.id)
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun i ->
        let%lwt () = advance 1 in
        Lwt_list.iter_s
          (fun authority ->
            write_as ~repo:other_did db
              (uri ~authority (string_of_int i))
              ~text:"a" )
          [slow; forum] )
      (List.init 10 Fun.id)
  in
  let%lwt () =
    with_limits Notifier.room (same_limits 6) (fun () ->
        let running = run db in
        let%lwt () =
          wait_until "the others are done" (fun () -> !done_ = 10 && !most >= 3)
        in
        check int "only some of the slow ones" 3 !most ;
        Lwt.wakeup_later release () ;
        running )
  in
  check int "never more" 3 !most ;
  let%lwt () = check_outbox db "all of them" [] in
  (* no more than that in all, whoever they're from *)
  most := 0 ;
  answer_with notify_repo_update (fun _ -> count_at_once (Lwt_unix.sleep 0.05)) ;
  let%lwt () = write_as ~repo:did db (uri ~authority:slow "all") ~text:"a" in
  let%lwt () = write_as ~repo:other_did db lobby ~text:"a" in
  let%lwt () = with_limits Notifier.room (same_limits 1) (fun () -> run db) in
  check int "one after the other" 1 !most ;
  check_outbox db "both" []

(* accounts whose notices all go to servers that never answer, each to another one *)
let test_silent_servers db origin =
  let accounts = List.init 12 (Printf.sprintf "did:plc:silent%d") in
  let%lwt () =
    Lwt_list.iteri_s
      (fun i account -> create_account db account ("silent" ^ string_of_int i))
      accounts
  in
  let silent = Hashtbl.create 36 in
  let hosts = ref other_hosts in
  let%lwt () =
    Lwt_list.iter_s
      (fun n ->
        Lwt_list.iter_s
          (fun account ->
            let authority =
              Printf.sprintf "did:web:%d.%s.invalid" n
                (List.nth (String.split_on_char ':' account) 2)
            in
            let host = List.hd !hosts in
            hosts := List.tl !hosts ;
            publish authority ~endpoint:(at_host host origin) ;
            make_known authority ;
            Hashtbl.replace silent authority () ;
            let%lwt () = advance 1 in
            write_as ~repo:account db (uri ~authority "a") ~text:"a" )
          accounts )
      [1; 2; 3]
  in
  let asked = ref [] and waiting = ref [] in
  answer_with notify_repo_update (fun {body; _} ->
      if Hashtbl.mem silent (parsed (text "space" body)).authority then (
        asked := text "repo" body :: !asked ;
        let answer, answered = Lwt.wait () in
        waiting := answered :: !waiting ;
        let%lwt () = answer in
        Dream.empty `Gateway_Timeout )
      else Dream.empty `OK ) ;
  let told () =
    List.length (List.filter (is_for forum) (get_received notify_repo_update))
  in
  let asks n () = List.length !asked = n in
  let give_up () =
    let answered = !waiting in
    waiting := [] ;
    List.iter (fun answered -> Lwt.wakeup_later answered ()) answered
  in
  let batch_size = !Notifier.batch_size in
  Notifier.batch_size := 3 ;
  let time_without_turns = !Notifier.time_without_turns in
  Notifier.time_without_turns := 0. ;
  prove origin ;
  let%lwt () =
    with_limits Notifier.room
      {all= 8; busy= 7; unproven= 6; unproven_busy= 4; sender= 3; host= 2}
      (fun () ->
        let running = run db in
        let%lwt () = wait_until "they're asked" (asks 6) in
        let%lwt () = Lwt_unix.sleep 0.05 in
        check int "some places are left" 6 (List.length !asked) ;
        let%lwt () = advance 1 in
        let%lwt () = write_as ~repo:did db lobby ~text:"a" in
        let%lwt () =
          wait_until "it's told" (fun () ->
              told () = 1 && List.length Notifier.room.taken = 6 )
        in
        (* nobody knows how fast this one is, so it has to wait for its turn, but not
           for everything that's older *)
        Hashtbl.reset Room.speeds ;
        Hashtbl.reset Notifier.room.served ;
        let%lwt () = write_as ~repo:other_did db lobby ~text:"a" in
        let%lwt () = Lwt_unix.sleep 0.05 in
        check int "not yet" 1 (told ()) ;
        let rec go_on n =
          if told () = 2 then Lwt.return n
          else (
            give_up () ;
            let%lwt () =
              wait_until "others are asked" (fun () ->
                  told () = 2 || List.length !waiting = 6 )
            in
            go_on (n + 1) )
        in
        let%lwt turns = go_on 0 in
        check bool "soon" true (turns <= 3) ;
        let%lwt () =
          wait_until "all were asked" (fun () -> give_up () ; asks 36 ())
        in
        give_up () ; running )
  in
  Notifier.batch_size := batch_size ;
  Notifier.time_without_turns := time_without_turns ;
  let first = List.take 12 (List.rev !asked) in
  check (slist string compare) "everyone once before anyone again" accounts
    first ;
  let%lwt outbox = get_outbox db in
  check int "tried again later" 36 (List.length outbox) ;
  check bool "all of them" true
    (List.for_all (fun ({attempts; _} : row) -> attempts = 1) outbox) ;
  List.iter remove_store accounts ;
  Lwt.return_unit

let test_whose_turn_with_servers db origin =
  let authority n = Printf.sprintf "did:web:%d.invalid" n in
  let put_for did numbers =
    Outbox.put_repo_notices ~did
      (List.map (fun n -> parsed (uri ~authority:(authority n) "a")) numbers)
      db
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun n ->
        publish (authority n)
          ~endpoint:(at_host (List.nth other_hosts n) origin) ;
        make_known (authority n) ;
        let repo = if n < 4 then did else other_did in
        write_as ~repo db (uri ~authority:(authority n) "a") ~text:"a" )
      (List.init 8 Fun.id)
  in
  let%lwt () = execute db "DELETE FROM space_notice" in
  let gate = ref (Lwt.wait ()) in
  let asked = ref [] in
  answer_with notify_repo_update (fun {body; _} ->
      asked := text "repo" body :: !asked ;
      let%lwt () = fst !gate in
      Dream.empty `OK ) ;
  let asks n () = List.length !asked = n in
  let%lwt () = put_for did [0; 1; 2; 3] in
  let%lwt () = put_for other_did [4; 5; 6; 7] in
  let%lwt notices =
    Outbox.list_due db ~ids:[] ~limit:9
      ~full:(Room.get_full ~in_turn:false Notifier.room)
  in
  let senders = List.map (fun (notice : Outbox.notice) -> notice.did) in
  check (list string) "the oldest are first"
    [did; did; did; did; other_did; other_did; other_did; other_did]
    (senders notices) ;
  check (list string) "one after the other"
    [did; other_did; did; other_did; did; other_did; did; other_did]
    (senders (Notifier.take_turns notices)) ;
  let whose () =
    List.rev_map (fun (place : Room.place) -> place.sender) Notifier.room.taken
  in
  let%lwt () =
    with_limits Notifier.room
      {(same_limits 4) with sender= 3}
      (fun () ->
        let running = run db in
        let%lwt () = wait_until "as many as fit are asked" (asks 4) in
        check (list string) "the places are shared"
          [did; other_did; did; other_did]
          (whose ()) ;
        Lwt.wakeup_later (snd !gate) () ;
        running )
  in
  (* whoever had a turn before gets the places that are left at once, without waiting for
     an answer *)
  asked := [] ;
  gate := Lwt.wait () ;
  Hashtbl.reset Room.speeds ;
  Hashtbl.reset Notifier.room.served ;
  Notifier.turns_again_at := 0. ;
  let%lwt () = put_for did [0] in
  let running = run db in
  let%lwt () = wait_until "the first one is asked" (asks 1) in
  let%lwt () =
    with_limits Notifier.room (same_limits 0) (fun () ->
        let%lwt () = put_for did [1; 2] in
        put_for other_did [4] )
  in
  Outbox.wake () ;
  let%lwt () = wait_until "all are asked" (asks 4) in
  check (list string) "everyone has a turn first" [did; other_did; did; did]
    (whose ()) ;
  check bool "that isn't looked at again right away" true
    (!Notifier.turns_again_at > 0.) ;
  Lwt.wakeup_later (snd !gate) () ;
  let%lwt () = running in
  let%lwt () = check_outbox db "told" [] in
  (* and then everyone has one again, however much is from before *)
  Hashtbl.reset Room.speeds ;
  Notifier.turns_again_at := 0. ;
  let waiting = Hashtbl.create 8 in
  answer_with notify_repo_update (fun {body; _} ->
      let answer, answered = Lwt.wait () in
      asked := text "repo" body :: !asked ;
      Hashtbl.replace waiting (text "space" body) answered ;
      let%lwt () = answer in
      Dream.empty `OK ) ;
  let answer n =
    Lwt.wakeup_later
      (Hashtbl.find waiting (uri ~authority:(authority n) "a"))
      ()
  in
  let batch_size = !Notifier.batch_size in
  let time_without_turns = !Notifier.time_without_turns in
  Notifier.batch_size := 1 ;
  Notifier.time_without_turns := 0. ;
  asked := [] ;
  let%lwt () = put_for did [0; 1; 2; 3] in
  let%lwt () = put_for other_did [4; 5] in
  let%lwt () =
    with_limits Notifier.room
      {(same_limits 9) with unproven= 2; unproven_busy= 2}
      (fun () ->
        let running = run db in
        let rec go_on n = function
          | [] ->
              Lwt.return_unit
          | next :: rest ->
              let%lwt () = wait_until "another one is asked" (asks (min n 6)) in
              answer next ;
              go_on (n + 1) rest
        in
        let%lwt () = go_on 2 [0; 4; 1; 5; 2; 3] in
        running )
  in
  Notifier.batch_size := batch_size ;
  Notifier.time_without_turns := time_without_turns ;
  let at_once, then_ =
    (List.take 2 (List.rev !asked), List.drop 2 (List.rev !asked))
  in
  check (slist string compare) "both at once" [did; other_did] at_once ;
  check (list string) "one after the other again" [did; other_did; did; did]
    then_ ;
  (* an authority that can't be found isn't one that answers *)
  let nowhere = "did:web:nowhere.invalid" in
  make_unknown nowhere ;
  let%lwt () = write_as ~repo:did db (uri ~authority:nowhere "a") ~text:"a" in
  let%lwt () = run db in
  check bool "slow" true (Room.get_speed nowhere = Slow) ;
  check_outbox db "it's tried again" [("repo", uri ~authority:nowhere "a", "")]

(* lots of accounts can be on the same server *)
let test_one_silent_server db origin =
  let silent = List.init 10 (Printf.sprintf "did:web:%d.invalid") in
  let elsewhere = at_host "localhost" origin in
  let released, release = Lwt.wait () in
  let at_once = ref 0 and most = ref 0 in
  answer_with notify_repo_update (fun _ ->
      incr at_once ;
      most := max !most !at_once ;
      let%lwt () = released in
      decr at_once ; Dream.empty `Bad_Gateway ) ;
  let get_recipients () =
    Util.Sqlite.use_pool db (fun (module C : Caqti_lwt.CONNECTION) ->
        let open Caqti_request.Infix in
        C.collect_list
          (Caqti_type.(unit ->* string)
             ~oneshot:true "SELECT DISTINCT recipient FROM space_notice" )
          () )
  in
  let write_all text =
    Lwt_list.iteri_s
      (fun i authority ->
        write_as
          ~repo:(if i mod 2 = 0 then did else other_did)
          db (uri ~authority "a") ~text )
      silent
  in
  List.iter (publish ~endpoint:elsewhere) silent ;
  let%lwt () = write_all "a" in
  get_recipients ()
  >|= check (list string) "known" ["localhost"]
  >>= fun () ->
  let limits : Room.limits =
    {all= 10; busy= 10; unproven= 10; unproven_busy= 10; sender= 10; host= 2}
  in
  let%lwt () =
    with_limits Notifier.room limits (fun () ->
        let running = run db in
        let%lwt () = wait_until "some are asked" (fun () -> !at_once = 2) in
        let%lwt () = Lwt_unix.sleep 0.05 in
        Lwt.wakeup_later release () ;
        running )
  in
  check int "two for the server" 2 !most ;
  (* if it's not known where they are, that's found out by asking them *)
  List.iter (Ttl_cache.String_cache.remove Id_resolver.Did.cache) silent ;
  let%lwt () = write_all "b" in
  let%lwt recipients = get_recipients () in
  check (slist string compare) "not known" silent recipients ;
  List.iter (publish ~endpoint:elsewhere) silent ;
  let%lwt () = run db in
  let%lwt recipients = get_recipients () in
  check (list string) "known again" ["localhost"] recipients ;
  (* accounts on this server aren't all the same one *)
  check (option string) "here" None (Remote.known_host other_did) ;
  Lwt.return_unit

(* what there isn't a place for isn't looked at, and everything else is *)
let test_places db _ =
  let random = Random.State.make [|3|] in
  let pick list = List.nth list (Random.State.int random (List.length list)) in
  let hosts = ["a"; "b"; "c"; "d"; "e"] and token = "t" in
  let sender did = if did = other_did then "app:" ^ did else did in
  let limits : Room.limits =
    {all= 9; busy= 7; unproven= 5; unproven_busy= 3; sender= 4; host= 3}
  in
  (* each host for each sender. what's for an app counts separately *)
  let%lwt () =
    Lwt_list.iter_s
      (fun host ->
        let app : Store.registration = {endpoint= "https://" ^ host; token} in
        let%lwt () =
          Outbox.put_deletions (parsed (uri ~authority:other_did "a")) [app] db
        in
        publish ("did:web:" ^ host) ~endpoint:("https://" ^ host) ;
        Outbox.put_repo_notices ~did
          [parsed (uri ~authority:("did:web:" ^ host) "a")]
          db )
      hosts
  in
  let seen = Hashtbl.create 10 in
  let rec step n =
    if n = 0 then Lwt.return_unit
    else (
      Hashtbl.reset Room.speeds ;
      List.iter
        (fun host ->
          if Random.State.bool random then
            Room.note_speed host
              ~answered:(Random.State.int random 4 > 0)
              ~seconds:(Random.State.float random 3.) )
        hosts ;
      let room = Room.create limits in
      let rec fill left =
        if left > 0 then (
          let sender = pick [did; "app:" ^ other_did; "x"; "y"; "z"] in
          let host = pick ("f" :: "g" :: hosts) in
          if Room.has_place room ~sender ~host then
            ignore (Room.take room ~sender ~host) ;
          fill (left - 1) )
      in
      fill (Random.State.int random 16) ;
      let full = Room.get_full ~in_turn:false room in
      let%lwt due = Outbox.list_due db ~ids:[] ~full ~limit:100 in
      let due =
        List.map
          (fun (notice : Outbox.notice) -> (notice.did, notice.recipient))
          due
      in
      let expected =
        List.concat_map (fun host -> [(did, host); (other_did, host)]) hosts
        |> List.filter (fun (did, host) ->
            Room.has_place room ~sender:(sender did) ~host )
      in
      if List.length room.taken < limits.all then (
        Hashtbl.replace seen
          ( match full.unproven with
          | `Senders [] ->
              0
          | `Senders _ ->
              1
          | _ ->
              2 )
          () ;
        check (slist (pair string string) compare) "the same" expected due ) ;
      step (n - 1) )
  in
  let%lwt () = step 400 in
  check int "all cases" 3 (Hashtbl.length seen) ;
  (* each limit by itself *)
  let check_places what (limits : Room.limits) taken expected =
    let room = Room.create limits in
    List.iter
      (fun (sender, host) -> ignore (Room.take room ~sender ~host))
      taken ;
    check (list bool) what expected
      (List.map
         (fun (sender, host) -> Room.has_place room ~sender ~host)
         [("a", "fast"); ("a", "new"); ("b", "fast"); ("b", "new")] )
  in
  Hashtbl.reset Room.speeds ;
  prove "https://fast" ;
  let none : Room.limits =
    { all= 100
    ; busy= 100
    ; unproven= 100
    ; unproven_busy= 100
    ; sender= 100
    ; host= 100 }
  in
  let yes = true and no = false in
  check_places "no limits" none
    [("a", "fast"); ("a", "new")]
    [yes; yes; yes; yes] ;
  check_places "all" {none with all= 2}
    [("a", "x"); ("a", "y")]
    [yes; yes; no; no] ;
  check_places "busy" {none with busy= 2}
    [("a", "x"); ("c", "y")]
    [no; no; yes; yes] ;
  check_places "sender" {none with sender= 2}
    [("a", "x"); ("a", "y")]
    [no; no; yes; yes] ;
  check_places "host" {none with host= 2}
    [("c", "fast"); ("c", "fast")]
    [no; yes; no; yes] ;
  check_places "unproven" {none with unproven= 2}
    [("a", "x"); ("c", "y")]
    [yes; yes; yes; no] ;
  check_places "unproven, busy"
    {none with unproven_busy= 2}
    [("a", "x"); ("c", "y")]
    [yes; no; yes; yes] ;
  check_places "proven ones don't count for that"
    {none with unproven= 1; unproven_busy= 1}
    [("a", "fast"); ("c", "fast")]
    [yes; yes; yes; yes] ;
  (* some are always left for those who are better *)
  List.iter
    (fun ({limits; _} : Room.t) ->
      check bool "for hosts that are proven" true (limits.unproven < limits.all) ;
      check bool "for others" true
        ( limits.busy < limits.all
        && limits.unproven_busy < limits.unproven
        && limits.sender <= limits.busy
        && limits.host <= limits.unproven_busy ) )
    [Notifier.room; Updates.room] ;
  (* a place is given back, whatever is known about the host by then *)
  let room = Room.create {none with unproven= 1; host= 1} in
  let place = Room.take room ~sender:"a" ~host:"new" in
  let again = Room.take room ~sender:"a" ~host:"new" in
  prove "https://new" ;
  Room.leave room place ;
  check bool "one of two" false (Room.has_place room ~sender:"b" ~host:"new") ;
  Room.leave room again ;
  check bool "none are left" true
    (Room.has_place room ~sender:"b" ~host:"another") ;
  ignore (Room.take room ~sender:"c" ~host:"another") ;
  check
    (list (pair int int))
    "whose turn it is"
    [(0, 0); (0, 2); (1, 3)]
    (List.map (Room.get_turn room) ["b"; "a"; "c"]) ;
  (* how fast they are *)
  let speed ?(answered = true) seconds =
    Room.note_speed "speed" ~answered ~seconds ;
    Room.get_speed "speed"
  in
  check bool "quick" true (speed 0.4 = Quick) ;
  check bool "fine" true (speed 1.9 = Fine) ;
  check bool "that's proven too" true (Room.is_proven "speed") ;
  check bool "slow" true (speed 2.1 = Slow) ;
  check bool "that isn't" false (Room.is_proven "speed") ;
  check bool "didn't answer" true (speed 0.1 ~answered:false = Slow) ;
  check bool "unknown" true (Room.get_speed "never" = Unknown) ;
  check (list string) "proven" ["fast"; "new"]
    (List.sort compare (Room.list_proven ())) ;
  let max_speeds = !Room.max_speeds in
  Room.max_speeds := 3 ;
  prove "https://new" ;
  check int "all of them" 3 (Hashtbl.length Room.speeds) ;
  prove "https://one-more" ;
  Room.max_speeds := max_speeds ;
  Lwt.return
    (check (list string) "only the last one" ["one-more"] (Room.list_proven ()))

(* what's sent to apps doesn't count for what the same account writes elsewhere *)
let test_slow_app_and_others db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let elsewhere = at_host "localhost" origin in
  let%lwt () =
    Lwt_list.iter_s
      (fun endpoint ->
        Lwt_list.iter_s
          (fun token -> register db space endpoint ~token >|= ignore)
          ["a"; "b"] )
      [origin; elsewhere]
  in
  (* someone else who knows the same app *)
  let auth = Session other_did in
  let%lwt body =
    succeed ~auth db "createSpace"
      [ ("spaceType", `String space_type)
      ; ("skey", `String "own")
      ; ("policy", public_policy) ]
  in
  let others = text "space" body in
  let%lwt () =
    Lwt_list.iter_s
      (fun token -> register db others origin ~token >|= ignore)
      ["a"; "b"]
  in
  let released, release = Lwt.wait () in
  answer_with notify_space_update (fun _ ->
      let%lwt () = released in
      Dream.empty `OK ) ;
  answer_status notify_repo_update 200 ;
  let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
  let%lwt _ = succeed ~auth db "deleteSpace" [("space", `String others)] in
  publish forum ~endpoint:(at_host "127.1" origin) ;
  let%lwt _ = put db lobby path in
  let sent = ref [] in
  let%lwt () =
    with_limits Notifier.room
      {(same_limits 40) with sender= 2; host= 2}
      (fun () ->
        let running = run db in
        let%lwt () =
          wait_until "the authority is told" (fun () ->
              count_received notify_repo_update () = 1 )
        in
        let%lwt () = Lwt_unix.sleep 0.05 in
        sent := get_received notify_space_update ;
        Lwt.wakeup_later release () ;
        running )
  in
  let from space =
    List.length (List.filter (fun {body; _} -> text "space" body = space) !sent)
  in
  check int "two for each sender" 2 (from space) ;
  check bool "and for each app" true (from others <= 2) ;
  check int "everyone" 6 (count_received notify_space_update ()) ;
  check_outbox db "all of them" []

(* the loop that sends them by itself *)
let test_worker db origin =
  answer_status notify_repo_update 200 ;
  let worker = Notifier.run ~poll_interval:0.05 db in
  let count = count_received notify_repo_update in
  let%lwt () = Lwt_unix.sleep 0.02 in
  Outbox.has_new := false ;
  let started = Unix.gettimeofday () in
  let%lwt _ = put db lobby path in
  let%lwt () = wait_until "it's sent" (fun () -> count () = 1) in
  check bool "at once" true (Unix.gettimeofday () -. started < 1.) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun i -> put db (uri ~authority:forum (string_of_int i)) path >|= ignore)
      (List.init 30 Fun.id)
  in
  let%lwt () = wait_until "all are sent" (fun () -> count () = 31) in
  (* several at the same time *)
  let together, all_here = Lwt.wait () in
  answer_with notify_repo_update (fun _ ->
      if count () = 31 + Notifier.room.limits.sender then
        Lwt.wakeup_later all_here () ;
      let%lwt () = together in
      Dream.empty `OK ) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun i ->
        let space =
          uri ~authority:(Printf.sprintf "did:web:%d.invalid" i) "a"
        in
        publish (parsed space).authority
          ~endpoint:(at_host (List.nth other_hosts i) origin) ;
        put db space path >|= ignore )
      (List.init 8 Fun.id)
  in
  let%lwt () = wait_until "these too" (fun () -> count () = 39) in
  let%lwt () =
    wait_until "it's idle" (fun () -> Hashtbl.length Notifier.running = 0)
  in
  answer_status notify_repo_update 500 ;
  let%lwt _ = put db lobby path ~value:(record "b") in
  let%lwt () = wait_until "it failed" (fun () -> count () = 40) in
  answer_status notify_repo_update 200 ;
  let%lwt () = Lwt_unix.sleep 0.15 in
  check int "waits" 40 (count ()) ;
  let%lwt () = advance minute in
  let%lwt () = wait_until "it's tried again" (fun () -> count () = 41) in
  Lwt.cancel worker ;
  wait_until "it's idle" (fun () -> Hashtbl.length Notifier.running = 0)

(* hearing from other servers *)

let service_token ?(iss = reader_did) ?(aud = did) ?(key = k256 reader_key)
    ?(lxm = notify_repo_update) ?(life = 60) ?(typ = "JWT") () =
  let now = Util.Time.now_s () in
  Jwt.sign_jwt ~typ ~signing_key:key
    (`Assoc
       [ ("iss", `String iss)
       ; ("aud", `String aud)
       ; ("lxm", `String ("com.atproto.space." ^ lxm))
       ; ("iat", `Int now)
       ; ("exp", `Int (now + life))
       ; ("jti", `String (Oauth.Token.next_token_id "")) ] )

let bearer token = Headers [("Authorization", "Bearer " ^ token)]

let some_data text =
  Bytes.of_string Digestif.SHA256.(to_raw_string (digest_string text))

let rev_at ms = Tid.of_timestamp_us (Int64.of_int (ms * 1000)) ~clockid:1

let notice ?(repo = reader_did) ?(rev = rev_at !time) ?(data = some_data "a")
    space =
  update_fields ~repo ~rev ~data space

let tell ?auth db fields =
  let auth = Option.value auth ~default:(bearer (service_token ())) in
  succeed ~auth db notify_repo_update fields >|= ignore

let refuse_notice ?auth ?why db fields expected =
  let auth = Option.value auth ~default:(bearer (service_token ())) in
  refuse ~auth ?why db notify_repo_update fields expected

(* who the space's authority thinks is part of it, in the order of their changes *)
let get_writers ?(authority = did) space =
  let%lwt store = User_store.connect authority in
  Store.read store (fun conn ->
      Store.list_writers conn (parsed space) ~limit:10_000 )

let describe : Store.writer -> string * string option = function
  | {did; state= Written {rev; _}; _} ->
      (did, Some rev)
  | {did; state= Removed; _} ->
      (did, None)

let check_writers what space expected =
  get_writers space
  >|= fun writers ->
  check
    (list (pair string (option string)))
    what expected
    (List.map describe writers)

let test_receiving db _ =
  let%lwt space = create_public db in
  let first = rev_at (!time - 10) and second = rev_at !time in
  let%lwt () = tell db (notice space ~rev:first) in
  let%lwt () = check_writers "added" space [(reader_did, Some first)] in
  let%lwt[@warning "-8"] [writer] = get_writers space in
  let%lwt () = tell db (notice space ~rev:first ~data:(some_data "b")) in
  let%lwt () =
    tell db (notice space ~rev:(rev_at (!time - 20)) ~data:(some_data "b"))
  in
  let%lwt writers = get_writers space in
  check bool "older ones change nothing" true (writers = [writer]) ;
  let%lwt () =
    tell db
      (notice space ~rev:second ~data:(some_data "b"))
      ~auth:(bearer (service_token ~aud:(did ^ "#atproto_pds") ()))
  in
  let%lwt () =
    get_writers space
    >|= function
    | [{did; state= Written {rev; data}; space_rev}] ->
        check string "did" reader_did did ;
        check string "rev" second rev ;
        check bool "data" true (data = some_data "b") ;
        check bool "a new rev for the space" true (space_rev > writer.space_rev)
    | _ ->
        fail "wrong writers"
  in
  let%lwt _ = put db space path in
  let%lwt {rev; _} = get_latest space in
  let%lwt () =
    check_writers "in order" space [(reader_did, Some second); (did, Some rev)]
  in
  let%lwt () = tell db (notice space ~rev:(rev_at (!time + 1))) in
  let%lwt () =
    check_writers "the latest is last" space
      [(did, Some rev); (reader_did, Some (rev_at (!time + 1)))]
  in
  (* clocks don't have to be exactly right *)
  let limit = !time + (5 * minute) in
  let%lwt () =
    refuse_notice db (notice space ~rev:(rev_at (limit + 1))) (400, "FutureRev")
  in
  let%lwt () = tell db (notice space ~rev:(rev_at limit)) in
  let%lwt () =
    refuse_notice db (notice space ~rev:"jzzzzzzzzzzzz") (400, "FutureRev")
  in
  check_writers "after that" space
    [(did, Some rev); (reader_did, Some (rev_at limit))]

let test_wrong_notices db _ =
  let%lwt space = create_public db in
  let fields = notice space in
  let without name = List.remove_assoc name fields in
  let with_ name value = (name, value) :: without name in
  let%lwt () =
    Lwt_list.iter_s
      (fun fields -> refuse_notice db fields invalid)
      [ []
      ; without "space"
      ; without "repo"
      ; without "repoRev"
      ; without "data"
      ; with_ "space" (`String "x")
      ; with_ "space" (`String (space ^ "/"))
      ; with_ "space" (`String (space ^ "/" ^ did ^ "/com.example.post/a"))
      ; with_ "space" `Null
      ; with_ "repo" (`String "reader.invalid")
      ; with_ "repo" (`String (reader_did ^ "#atproto"))
      ; with_ "repo" (`String "")
      ; with_ "repo" (`Int 1)
      ; with_ "repo" (`String did)
      ; with_ "repoRev" (`String "")
      ; with_ "repoRev" (`String "zzzzzzzzzzzzz")
      ; with_ "repoRev" (`String "3")
      ; with_ "repoRev" (`Int 3)
      ; with_ "data" (`String "aaaa")
      ; with_ "data" (Hermes.lex_bytes_to_yojson Bytes.empty)
      ; with_ "data" (Hermes.lex_bytes_to_yojson (Bytes.create 31))
      ; with_ "data" (Hermes.lex_bytes_to_yojson (Bytes.create 33))
      ; with_ "data" (`Assoc [("$bytes", `String "!")])
      ; with_ "data" (`Assoc []) ]
  in
  let refuse_token what token expected =
    refuse_notice db fields expected ~auth:(bearer token) ~why:what
  in
  let bad_token = (400, "InvalidToken") in
  let%lwt () = refuse_notice db fields (401, "AuthRequired") ~auth:Anonymous in
  let%lwt () =
    refuse_notice db fields (401, "AuthRequired") ~auth:(Website did)
  in
  let%lwt () = refuse_notice db fields bad_token ~auth:me in
  let%lwt () = refuse_token "garbage" "a.b.c" (401, "AuthRequired") in
  let%lwt () =
    refuse_token "someone else"
      (service_token ~iss:forum ~key:(k256 forum_key) ())
      bad_token
  in
  let%lwt () =
    refuse_token "someone else's key"
      (service_token ~key:(k256 forum_key) ())
      bad_token
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun aud -> refuse_token aud (service_token ~aud ()) bad_token)
      [Env.did; other_did; forum; did ^ "#atproto"; did ^ "#"; reader_did; ""]
  in
  let%lwt () =
    refuse_token "another method"
      (service_token ~lxm:"notifyCredentialsRevoked" ())
      bad_token
  in
  let%lwt () =
    refuse_token "expired" (service_token ~life:(-10) ()) (400, "ExpiredToken")
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun typ -> refuse_token typ (service_token ~typ ()) bad_token)
      [ "at+jwt"
      ; "atproto-space-delegation+jwt"
      ; "atproto-space-credential+jwt"
      ; "atproto-client-attestation+jwt" ]
  in
  (* a server whose key can't be looked up now can try again later *)
  let unknown = "did:web:unknown.invalid" in
  let%lwt () =
    refuse_notice db
      (notice space ~repo:unknown)
      (500, "InternalServerError")
      ~auth:(bearer (service_token ~iss:unknown ()))
  in
  let%lwt () = check_writers "nobody" space [] in
  let%lwt () = tell db fields in
  let%lwt () =
    Lwt_list.iter_s
      (fun space ->
        refuse_notice db (notice space) not_found ~why:space
          ~auth:(bearer (service_token ~aud:(parsed space).authority ())) )
      [ uri "never"
      ; uri ~authority:"did:plc:nobody" "own"
      ; uri ~authority:other_did "own"
      ; uri ~space_type:"com.example.other" "own" ]
  in
  (* nobody's key is looked up for an account that isn't here *)
  let%lwt () =
    refuse_notice db (notice lobby) not_found ~auth:(bearer "a.b.c")
  in
  let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
  refuse_notice db (notice space) not_found

(* who can write to a space *)
let test_who_can_write db origin =
  let tell_as ?(expected = (200, "")) space who =
    let key = if who = forum then k256 forum_key else k256 reader_key in
    let%lwt () = advance 1 in
    let%lwt status, body =
      call db notify_repo_update (notice space ~repo:who)
        ~auth:(bearer (service_token ~iss:who ~key ()))
    in
    let error = if status = 200 then "" else text "error" body in
    Lwt.return (check (pair int string) who expected (status, error))
  in
  let get_dids space =
    get_writers space >|= List.map (fun ({did; _} : Store.writer) -> did)
  in
  let%lwt own = create_space db "own" in
  let%lwt () = tell_as own reader_did ~expected:not_found in
  let%lwt closed = create_with_policy db (full_policy ()) ~skey:"closed" in
  let%lwt () =
    put_members db closed [(reader_did, false, true); (forum, true, false)]
  in
  let%lwt () = tell_as closed reader_did in
  let%lwt () = tell_as closed forum ~expected:not_found in
  let%lwt () = get_dids closed >|= check (list string) "members" [reader_did] in
  (* someone can be excluded from what everyone else can do *)
  let%lwt opened = create_public db ~skey:"open" in
  let%lwt () = put_members db opened [(forum, true, false)] in
  let%lwt () = tell_as opened reader_did in
  let%lwt () = tell_as opened forum ~expected:not_found in
  let%lwt () = get_dids opened >|= check (list string) "public" [reader_did] in
  (* an app that decides *)
  let manager = "did:web:manager.invalid" in
  let document endpoint =
    `Assoc
      [ ("id", `String manager)
      ; ( "service"
        , `List
            [ `Assoc
                [ ("id", `String "#forum")
                ; ("type", `String "Forum")
                ; ("serviceEndpoint", `String endpoint) ] ] ) ]
    |> Id_resolver.Did.Document.of_yojson |> Result.get_ok
    |> Ttl_cache.String_cache.set Id_resolver.Did.cache manager
  in
  document origin ;
  let check_access = "/xrpc/com.atproto.managedspace.checkAccess" in
  let answer_access read write =
    Hashtbl.replace answers check_access (fun req ->
        check (option string) "who" (Some reader_did) (Dream.query req "repo") ;
        check (option string) "no app" None (Dream.query req "clientId") ;
        respond_json (`Assoc [("read", `Bool read); ("write", `Bool write)]) () )
  in
  let%lwt managed = create_with_policy db (managed_policy []) ~skey:"managed" in
  answer_access true false ;
  let%lwt () = tell_as managed reader_did ~expected:not_found in
  let failed = (502, "UpstreamFailure") in
  Hashtbl.replace answers check_access (fun _ ->
      Dream.empty `Internal_Server_Error ) ;
  let%lwt () = tell_as managed reader_did ~expected:failed in
  answer_access false true ;
  let%lwt () = tell_as managed reader_did in
  let%lwt () =
    get_dids managed >|= check (list string) "managed" [reader_did]
  in
  (* it isn't asked again for what's known *)
  requests := [] ;
  let%lwt () =
    get_writers managed
    >>= function
    | [{state= Written {rev; _}; _}] ->
        tell db (notice managed ~rev)
    | _ ->
        fail "no writer"
  in
  let count () =
    List.length (List.filter (fun req -> path_of req = check_access) !requests)
  in
  check int "not asked" 0 (count ()) ;
  let%lwt () = tell_as managed reader_did in
  check int "asked" 1 (count ()) ;
  (* the space changes while the app is thinking *)
  let change_policy policy =
    Hashtbl.replace answers check_access (fun _ ->
        let%lwt () = update db managed policy in
        respond_json (`Assoc [("read", `Bool true); ("write", `Bool true)]) () )
  in
  change_policy (managed_policy [] ~app:"did:web:other.invalid#forum") ;
  let%lwt () = tell_as managed reader_did ~expected:failed in
  let%lwt () = update db managed (managed_policy []) in
  change_policy personal ;
  let%lwt () = tell_as managed reader_did ~expected:not_found in
  let%lwt () = update db managed (managed_policy []) in
  Hashtbl.replace answers check_access (fun _ ->
      let%lwt _ = succeed db "deleteSpace" [("space", `String managed)] in
      respond_json (`Assoc [("read", `Bool true); ("write", `Bool true)]) () ) ;
  tell_as managed reader_did ~expected:not_found

let test_limits db _ =
  let%lwt space = create_public db in
  let refuse_all what expected =
    refuse_notice db (notice space) ~why:what expected
  in
  let limited = (429, "RateLimitExceeded") in
  let reset () = Hashtbl.reset Rate_limiter.Route.limiters in
  let fill name ~key ~max_points =
    Hashtbl.iter
      (fun limiter ({buckets; _} : Rate_limiter.t) ->
        if limiter = "com.atproto.space.notifyRepoUpdate-" ^ name then (
          let bucket = Hashtbl.find buckets key in
          check int (name ^ " used") (max_points - 1) bucket.points ;
          bucket.points <- 0 ) )
      Rate_limiter.Route.limiters
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, max_points) ->
        reset () ;
        let%lwt () = tell db (notice space) in
        fill name ~key:reader_did ~max_points ;
        (* someone else's request with this account's name doesn't use it up *)
        let%lwt () = refuse_all name limited in
        let auth = bearer (service_token ~iss:forum ~key:(k256 forum_key) ()) in
        tell db (notice space ~repo:forum) ~auth )
      [("hour", 1500); ("day", 10_000)]
  in
  reset () ;
  let%lwt () =
    refuse_notice db (notice space) (400, "InvalidToken")
      ~auth:(bearer (service_token ~key:(k256 forum_key) ()))
  in
  check bool "only counts once it's clear who sent it" false
    (Hashtbl.mem Rate_limiter.Route.limiters
       "com.atproto.space.notifyRepoUpdate-hour" ) ;
  (* new writers in a space where everyone can write *)
  let%lwt () = advance 1 in
  let%lwt () = tell db (notice space) in
  check bool "known already" false
    (Hashtbl.mem Rate_limiter.Route.limiters
       "com.atproto.space.notifyRepoUpdate-writers" ) ;
  let%lwt other = create_public db ~skey:"other" in
  let%lwt () = tell db (notice other) in
  let limiter =
    Hashtbl.find Rate_limiter.Route.limiters
      "com.atproto.space.notifyRepoUpdate-writers"
  in
  Hashtbl.iter
    (fun _ (bucket : Rate_limiter.bucket) ->
      check int "one" 9999 bucket.points ;
      bucket.points <- 0 )
    limiter.buckets ;
  let auth = bearer (service_token ~iss:forum ~key:(k256 forum_key) ()) in
  let%lwt () = refuse_notice db (notice other ~repo:forum) limited ~auth in
  let%lwt () = tell db (notice other ~rev:(rev_at (!time + 1))) in
  (* someone on the list always can *)
  let%lwt () = put_members db other [(forum, true, true)] in
  let%lwt () = tell db (notice other ~repo:forum) ~auth in
  check_writers "both" other
    [(reader_did, Some (rev_at (!time + 1))); (forum, Some (rev_at !time))]

(* the authority's account is deactivated while it moves *)
let test_deactivated_authority db origin =
  let%lwt space = create_public db in
  let%lwt () = Data_store.deactivate_actor did db in
  make_known did ;
  let%lwt () = tell db (notice space) in
  let%lwt () =
    check_writers "written down" space [(reader_did, Some (rev_at !time))]
  in
  let%lwt () = advance 1 in
  publish did ~endpoint:origin ;
  let failed = (502, "UpstreamFailure") in
  let%lwt () = refuse_notice db (notice space) failed in
  make_unknown did ;
  let%lwt () = refuse_notice db (notice space) failed in
  let%lwt () =
    check_writers "not anymore" space [(reader_did, Some (rev_at (!time - 1)))]
  in
  (* accounts on this server tell the new one, once that's certain *)
  publish did ~endpoint:Env.host_endpoint ;
  make_unknown did ;
  answer_status notify_repo_update 200 ;
  let%lwt _ =
    succeed db "putRecord" ~auth:(Session other_did)
      (at ~repo:other_did space path [("record", record "hi")])
  in
  let%lwt () = run db in
  let%lwt () = check_outbox db "can't be looked up" [("repo", space, "")] in
  publish did ~endpoint:origin ;
  make_known did ;
  let%lwt () = advance minute in
  let%lwt () = run db in
  let%lwt () = check_outbox db "told" [] in
  check int "over there" 1 (count_received notify_repo_update ()) ;
  let%lwt () = Data_store.activate_actor did db in
  let%lwt () = tell db (notice space) in
  check_writers "it's back" space [(reader_did, Some (rev_at !time))]

(* accounts on this server *)
let test_same_server db _ =
  answer_status notify_repo_update 500 ;
  let auth = Session other_did in
  let write space =
    let%lwt _ =
      succeed db "putRecord" ~auth
        (at ~repo:other_did space path [("record", record "hi")])
    in
    let%lwt {rev; _} = get_latest ~repo:other_did space in
    let%lwt () = run db in
    Lwt.return rev
  in
  let%lwt space = create_public db in
  let%lwt rev = write space in
  let%lwt () = check_writers "known" space [(other_did, Some rev)] in
  (* the clock was ahead. that's the rev that they have now, so it's right *)
  let later = rev_at (!time + day) in
  let%lwt store = User_store.connect other_did in
  let%lwt () =
    execute store.db
      (Printf.sprintf "UPDATE space_repo SET rev = '%s' WHERE space = '%s'"
         later space )
  in
  let%lwt () = Outbox.put_repo_notices ~did:other_did [parsed space] db in
  let%lwt () = run db in
  let%lwt () = check_writers "ahead" space [(other_did, Some later)] in
  let%lwt () =
    refuse_notice db
      (notice space ~rev:(rev_at (!time + day)))
      (400, "FutureRev")
  in
  let%lwt () = write space >|= ignore in
  let%lwt {hash; rev} = get_latest ~repo:other_did space in
  let%lwt () = check_writers "goes on" space [(other_did, Some rev)] in
  check bool "later" true (rev > later) ;
  let%lwt () =
    get_writers space
    >|= function
    | [{state= Written {data; _}; _}] ->
        check bool "data" true (data = Lthash.digest hash)
    | _ ->
        fail "no writer"
  in
  let%lwt () = check_outbox db "nothing left" [] in
  (* someone who was here at that time, and has lower revs on another server now *)
  let%lwt () = tell db (notice space) in
  let%lwt authority = User_store.connect did in
  let%lwt () =
    execute authority.db
      (Printf.sprintf "UPDATE space_writer SET repo_rev = '%s' WHERE did = '%s'"
         later reader_did )
  in
  let now = rev_at !time in
  let%lwt () = tell db (notice space ~rev:now) in
  let expected = [(other_did, Some rev); (reader_did, Some now)] in
  let%lwt () = check_writers "the right one" space expected in
  let%lwt () = tell db (notice space ~rev:(rev_at (!time - hour))) in
  let%lwt () = check_writers "an old one" space expected in
  let%lwt own = create_space db "own2" in
  let%lwt _ = write own in
  let%lwt () = check_writers "not allowed" own [] in
  let%lwt () = check_outbox db "isn't tried again" [] in
  let%lwt _ = write (uri "never") in
  let%lwt () = check_outbox db "no such space" [] in
  (* an app decides, but it can't be asked now *)
  let%lwt managed = create_with_policy db ~skey:"managed" (managed_policy []) in
  let%lwt _ = write managed in
  let%lwt () = check_writers "not known" managed [] in
  let%lwt () = check_outbox db "tried again" [("repo", managed, "")] in
  check int "no requests" 0 (count_received notify_repo_update ()) ;
  Lwt.return_unit

(* taking people out of a space *)

let test_removing_writers db _ =
  let%lwt space = create_public db in
  let%lwt _ = put db space path in
  let%lwt {rev= own_rev; _} = get_latest space in
  let first = rev_at !time in
  let%lwt () = tell db (notice space) in
  let remove ?auth ?(space = space) repo =
    succeed ?auth db "removeWriter" (in_repo ~repo space []) >|= ignore
  in
  let%lwt () =
    check_writers "both" space [(did, Some own_rev); (reader_did, Some first)]
  in
  let%lwt () = remove reader_did in
  let removed = [(did, Some own_rev); (reader_did, None)] in
  let%lwt () = check_writers "removed" space removed in
  let%lwt before = get_writers space in
  let%lwt () = remove reader_did in
  let%lwt () = remove forum in
  let%lwt () = remove "did:plc:nobody" in
  let%lwt after = get_writers space in
  check bool "nothing to do" true (before = after) ;
  (* only a new write brings a repo back *)
  let%lwt () = tell db (notice space) in
  let%lwt () = tell db (notice space ~rev:(rev_at (!time - 1))) in
  let%lwt () = check_writers "not with an old one" space removed in
  let%lwt () = advance 1 in
  let%lwt () = tell db (notice space) in
  let%lwt () =
    check_writers "back" space
      [(did, Some own_rev); (reader_did, Some (rev_at !time))]
  in
  (* the owner's repo can be removed too, by name *)
  let%lwt () = remove did in
  let%lwt () =
    check_writers "without the owner" space
      [(reader_did, Some (rev_at !time)); (did, None)]
  in
  let%lwt _ = put db space path ~value:(record "b") in
  let%lwt {rev= own_rev; _} = get_latest space in
  let both = [(reader_did, Some (rev_at !time)); (did, Some own_rev)] in
  let%lwt () = check_writers "the owner is back" space both in
  (* requests that aren't right *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (fields, expected) -> refuse db "removeWriter" fields expected)
      [ (in_repo ~repo:"x" space [], invalid)
      ; ([("space", `String space)], invalid)
      ; (in_repo ~repo:reader_did "at:space/x" [], invalid)
      ; (in_repo ~repo:reader_did (uri "never") [], not_found)
      ; (in_repo ~repo:reader_did lobby [], (400, "NotAuthorized")) ]
  in
  let scope = Printf.sprintf "space:%s?authority=%s&%s" space_type did in
  let%lwt () =
    Lwt_list.iter_s
      (fun fields ->
        refuse db "removeWriter"
          (in_repo ~repo:reader_did space [])
          insufficient_scope
          ~auth:(App (scope fields)) )
      ["action=read_self"; "manage=delete"; "collection=*"]
  in
  let%lwt () = check_writers "as before" space both in
  let%lwt () = remove reader_did ~auth:(App (scope "manage=update")) in
  let%lwt () =
    check_writers "by an app" space [(did, Some own_rev); (reader_did, None)]
  in
  (* it's always possible *)
  List.iter
    (fun (limiter : Rate_limiter.t) ->
      Hashtbl.replace limiter.buckets did
        {points= 0; window_start= Unix.gettimeofday () *. 1000.} )
    limiters ;
  let%lwt () = advance 1 in
  let%lwt () = tell db (notice space) in
  let%lwt () = remove reader_did in
  let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
  refuse db "removeWriter" (in_repo ~repo:reader_did space []) not_found

let test_members_who_wrote db _ =
  let%lwt space =
    create_with_policy db (full_policy ~publish_members:true ())
  in
  let auth = bearer (service_token ~iss:forum ~key:(k256 forum_key) ()) in
  let%lwt () =
    put_members db space
      [ (reader_did, true, true)
      ; (forum, true, true)
      ; (did, true, true)
      ; ("did:plc:neverwrote", true, true) ]
  in
  let rev = rev_at !time in
  let%lwt () = tell db (notice space) in
  let%lwt () = tell db (notice space ~repo:forum) ~auth in
  let get_own_rev () = get_latest space >|= fun {rev; _} -> Some rev in
  let%lwt own = get_own_rev () in
  let everyone = [(did, own); (reader_did, Some rev); (forum, Some rev)] in
  let%lwt () = check_writers "everyone" space everyone in
  (* what they can read doesn't matter *)
  let%lwt () = put_members db space [(reader_did, false, true)] in
  let%lwt own = get_own_rev () in
  let%lwt () =
    check_writers "still" space
      [(reader_did, Some rev); (forum, Some rev); (did, own)]
  in
  let%lwt () =
    put_members db space [(reader_did, true, false); (did, false, false)]
  in
  let%lwt own = get_own_rev () in
  let%lwt () =
    check_writers "can't write anymore" space
      [(forum, Some rev); (reader_did, None); (did, own)]
  in
  let%lwt () =
    remove_members db space [forum; did; reader_did; "did:plc:nobody"]
  in
  let%lwt own = get_own_rev () in
  let%lwt () =
    get_writers space
    >|= fun writers ->
    check
      (slist (pair string (option string)) compare)
      "removed"
      [(did, own); (forum, None); (reader_did, None)]
      (List.map describe writers)
  in
  let%lwt () =
    refuse_notice db (notice space ~rev:(rev_at (!time + 1))) not_found
  in
  (* a list that says something about those who aren't members isn't enough *)
  let%lwt opened = create_public db ~skey:"open" in
  let%lwt () = tell db (notice opened) in
  let%lwt () = remove_members db opened [reader_did] in
  let%lwt () = check_writers "never a member" opened [(reader_did, Some rev)] in
  (* a new policy leaves what's there *)
  let%lwt () = update db opened (full_policy ()) in
  let%lwt () = check_writers "closed" opened [(reader_did, Some rev)] in
  let%lwt () =
    refuse_notice db (notice opened ~rev:(rev_at (!time + 1))) not_found
  in
  (* if a change fails, nobody is removed *)
  let%lwt () = put_members db opened [(reader_did, true, true)] in
  let limit = !Space.Settings.max_published_members in
  let%lwt () = update db opened (full_policy ~publish_members:true ()) in
  Space.Settings.max_published_members := 1 ;
  let%lwt () =
    refuse db "putMembers"
      (put_fields opened [(reader_did, true, false); (forum, true, true)])
      invalid
  in
  Space.Settings.max_published_members := limit ;
  get_writers opened
  >|= fun writers ->
  check bool "nothing happened" true
    (List.mem (reader_did, Some rev) (List.map describe writers))

(* the list of writers *)

let list_writers ?(signing_key = Env.jwt_key) ?(repo = did) db space fields =
  let reader = get_credential space ~signing_key in
  let%lwt response =
    request db "listWriters"
      ~auth:(Headers (sign ~repo reader))
      ~query:(query_of (("space", `String space) :: fields))
  in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), parse body)

let test_listing db _ =
  let%lwt space = create_public db in
  let%lwt () =
    let%lwt status, body = list_writers db space [] in
    check int "status" 200 status ;
    check json "empty" (`Assoc [("repos", `List [])]) body ;
    Lwt.return_unit
  in
  let%lwt store = User_store.connect did in
  let%lwt () =
    Store.transact store (fun tx ->
        let%lwt () =
          Lwt_list.iter_s
            (fun i ->
              Store.put_writer tx (parsed space)
                ~did:(Printf.sprintf "did:plc:writer%04d" (9999 - i))
                ~rev:(rev_at (!time + i))
                ~data:(some_data (string_of_int i)) )
            (List.init 1100 Fun.id)
        in
        Store.remove_writers tx (parsed space) ["did:plc:writer9990"] )
  in
  let page fields =
    let%lwt status, body = list_writers db space fields in
    check int "status" 200 status ;
    Lwt.return
      ( Json.Util.(member "repos" body |> to_list)
      , Json.Util.(member "cursor" body |> to_string_option) )
  in
  let limit n = ("limit", `Int n) in
  let rec all ?cursor fields =
    let%lwt items, next =
      page
        ( Option.fold cursor ~none:[] ~some:(fun c -> [("cursor", `String c)])
        @ fields )
    in
    match next with
    | None ->
        Lwt.return [items]
    | cursor ->
        let%lwt others = all ?cursor fields in
        Lwt.return (items :: others)
  in
  let sizes = List.map List.length in
  let%lwt whole = all [limit 1000] in
  check (list int) "pages" [1000; 100; 0] (sizes whole) ;
  let whole = List.concat whole in
  let%lwt pages = all [] in
  check (list int) "by default"
    (List.init 11 (Fun.const 100) @ [0])
    (sizes pages) ;
  check bool "the same" true (List.concat pages = whole) ;
  let revs = List.map (text "spaceRev") whole in
  check bool "in order" true (List.sort_uniq compare revs = revs) ;
  check json "a writer"
    (`Assoc
       [ ("$type", `String "com.atproto.space.defs#repoWrite")
       ; ("repo", `String "did:plc:writer9999")
       ; ("repoRev", `String (rev_at !time))
       ; ("data", Hermes.lex_bytes_to_yojson (some_data "0"))
       ; ("spaceRev", `String (List.hd revs)) ] )
    (let item = List.hd whole in
     (* the clock id of a rev is random *)
     check bool "rev" true (Tid.is_valid (text "repoRev" item)) ;
     item ) ;
  check json "a removed one is last"
    (`Assoc
       [ ("$type", `String "com.atproto.space.defs#repoRemoved")
       ; ("repo", `String "did:plc:writer9990")
       ; ("spaceRev", `String (List.nth revs 1099)) ] )
    (List.nth whole 1099) ;
  (* only what changed since *)
  let%lwt items, _ = page [("cursor", `String (List.nth revs 1097))] in
  check bool "since" true (items = List.drop 1098 whole) ;
  let%lwt items, cursor = page [("cursor", `String (List.nth revs 1098))] in
  check (option string) "where to go on, even on the last page"
    (Some (List.nth revs 1099))
    cursor ;
  check int "one" 1 (List.length items) ;
  let%lwt items, cursor = page [("cursor", `String (List.nth revs 1099))] in
  check int "up to date" 0 (List.length items) ;
  check (option string) "nothing new" None cursor ;
  let refuse ?signing_key ?repo ?(space = space) what fields expected =
    let%lwt status, body = list_writers ?signing_key ?repo db space fields in
    Lwt.return
      (check (pair int string) what expected (status, text "error" body))
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (field, expected) -> refuse "bad field" [field] expected)
      [ (limit 0, invalid)
      ; (limit 1001, invalid)
      ; (limit (-1), invalid)
      ; (("limit", `String "a"), invalid)
      ; (("cursor", `String "a"), (400, "InvalidCursor"))
      ; (("cursor", `String "zzzzzzzzzzzzz"), (400, "InvalidCursor")) ]
  in
  let%lwt () =
    refuse "someone else's signature" [] (401, "BadJwtSignature")
      ~signing_key:(k256 forum_key)
  in
  let%lwt () =
    refuse "signed for another server" [] (401, "BadSpaceAudience")
      ~repo:other_did
  in
  let%lwt () =
    refuse "for a repo" [("repo", `String other_did)] (401, "BadSpaceAudience")
  in
  let%lwt () = refuse "no such space" [] not_found ~space:(uri "never") in
  let%lwt () =
    refuse "someone else's space" [] not_found ~space:lobby ~repo:forum
      ~signing_key:(k256 forum_key)
  in
  (* not even the owner can without a credential *)
  let%lwt () =
    Lwt_list.iter_s
      (fun auth ->
        let%lwt status, _ =
          call ~auth db "listWriters" [("space", `String space)]
        in
        Lwt.return (check int "without a credential" 401 status) )
      [Anonymous; me; Website did; App "space:*?authority=*&action=read"]
  in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = refuse "deactivated" [] (400, "RepoDeactivated") in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
  refuse "deleted" [] not_found

(* apps that register *)

let get_registrations space =
  let%lwt store = User_store.connect did in
  Store.read store (fun conn -> Store.list_registrations conn (parsed space))
  >|= List.map (fun ({token; _} : Store.registration) -> token)

let check_registrations what space expected =
  get_registrations space >|= check (slist string compare) what expected

let not_confirmed = (400, "RegistrationNotConfirmed")

let test_registering db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let count = count_received confirm_registration in
  let%lwt _ = put db space path in
  let%lwt body = register db space origin in
  let%lwt () = check_registrations "registered" space ["secret"] in
  let%lwt latest =
    get_writers space >|= fun writers -> (List.hd writers).space_rev
  in
  check string "the space's rev" latest (text "spaceRev" body) ;
  ( match get_received confirm_registration with
  | [{token= None; body}] ->
      check string "space" space (text "space" body) ;
      check string "token" "secret" (text "token" body) ;
      check bool "challenge" true (String.length (text "challenge" body) >= 32)
  | _ ->
      fail "not asked once" ) ;
  (* renewing it doesn't ask again *)
  let%lwt _ = register db space origin in
  check int "once" 1 (count ()) ;
  let%lwt _ = register db space origin ~token:"another" in
  check int "for each token" 2 (count ()) ;
  let%lwt () = check_registrations "both" space ["secret"; "another"] in
  let challenges =
    List.map
      (fun {body; _} -> text "challenge" body)
      (get_received confirm_registration)
  in
  check int "different challenges" 2
    (List.length (List.sort_uniq compare challenges)) ;
  (* apps that don't confirm it *)
  let refuse_registration what ?(notify = notify origin ~token:"third") expected
      =
    refuse_authorization db (authorization space [notify]) expected ~why:what
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, answer) ->
        answer_with confirm_registration answer ;
        refuse_registration what not_confirmed )
      [ ("an error", fun _ -> Dream.empty `Bad_Request)
      ; ("trouble", fun _ -> Dream.empty `Internal_Server_Error)
      ; ("nothing", fun _ -> Dream.empty `OK)
      ; ("garbage", respond "{" |> fun answer request -> answer request)
      ; ( "another challenge"
        , fun _ -> respond_json (`Assoc [("challenge", `String "a")]) () )
      ; ( "a different type"
        , fun _ -> respond_json (`Assoc [("challenge", `Int 1)]) () )
      ; ( "not json"
        , fun {body; _} ->
            respond ~content_type:"text/plain" (Json.to_string body) () )
      ; ( "a redirect"
        , fun _ -> redirect_to (origin ^ method_path confirm_registration) () )
      ]
  in
  let timeout = !Remote.timeout in
  Remote.timeout := 0.05 ;
  answer_with confirm_registration (fun request ->
      let%lwt () = Lwt_unix.sleep 0.3 in
      confirm request ) ;
  let%lwt () = refuse_registration "too slow" not_confirmed in
  Remote.timeout := timeout ;
  (* what can't be asked *)
  answer_with confirm_registration confirm ;
  let asked = count () in
  let invalid_notify =
    [ notify ""
    ; notify "x"
    ; notify "app.example.com"
    ; notify "ftp://app.example.com"
    ; notify "https://"
    ; notify (origin ^ "?a=b")
    ; notify (origin ^ "#a")
    ; notify "https://user:password@app.example.com"
    ; notify ("https://app.example.com/" ^ String.make 2048 'a')
    ; notify origin ~token:""
    ; notify origin ~token:(String.make 513 'a')
    ; ("notify", `Assoc [("endpoint", `String origin)])
    ; ("notify", `Assoc [("token", `String "a")])
    ; ("notify", `String origin)
    ; ("notify", `List []) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun notify ->
        refuse_registration (Json.to_string (snd notify)) invalid ~notify )
      invalid_notify
  in
  check int "not asked" asked (count ()) ;
  let%lwt () =
    check_registrations "still only those" space ["secret"; "another"]
  in
  (* the longest token, and a path that has no meaning *)
  let%lwt _ = register db space origin ~token:(String.make 512 'a') in
  let%lwt _ = register db space (origin ^ "/some/path") ~token:"path" in
  check_registrations "all" space
    ["secret"; "another"; "path"; String.make 512 'a']

let test_registration_limits db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let max_registrations = !Store.max_registrations in
  Store.max_registrations := 3 ;
  let%lwt () =
    Lwt_list.iter_s
      (fun token -> register db space origin ~token >|= ignore)
      ["1"; "2"; "3"]
  in
  let refuse_token token expected =
    refuse_authorization db
      (authorization space [notify origin ~token])
      expected
  in
  let%lwt () = refuse_token "4" not_confirmed in
  let%lwt _ = register db space origin ~token:"3" in
  (* other spaces have their own *)
  let%lwt other = create_public db ~skey:"two" in
  let%lwt _ = register db other origin ~token:"4" in
  (* expired ones make room *)
  let%lwt store = User_store.connect did in
  let%lwt () =
    execute store.db
      (Printf.sprintf
         "UPDATE space_registration SET expires_at = %d WHERE token IN ('1', \
          '2')"
         !time )
  in
  let%lwt _ = register db space origin ~token:"4" in
  let%lwt () = check_registrations "made room" space ["3"; "4"] in
  Store.max_registrations := max_registrations ;
  (* attempts from each address *)
  let limited = (429, "RateLimitExceeded") in
  Hashtbl.reset Rate_limiter.Route.limiters ;
  answer_status confirm_registration 400 ;
  let%lwt () =
    Lwt_list.iter_s
      (fun i -> refuse_token (string_of_int (100 + i)) not_confirmed)
      (List.init 50 Fun.id)
  in
  let%lwt () = refuse_token "5" limited in
  let%lwt _ = register db space origin ~token:"3" in
  answer_with confirm_registration confirm ;
  let%lwt _ = register db other origin ~token:"5" in
  (* one that was confirmed before can try more often, if it can't be reached now *)
  let again space token expected =
    refuse_authorization db
      (authorization space [notify origin ~token])
      expected
  in
  Hashtbl.reset Rate_limiter.Route.limiters ;
  let%lwt () =
    execute store.db "DELETE FROM space_registration WHERE token IN ('4', '5')"
  in
  answer_status confirm_registration 503 ;
  let%lwt () =
    Lwt_list.iter_s
      (fun _ -> again other "5" not_confirmed)
      (List.init 495 Fun.id)
  in
  let%lwt () = again other "6" limited in
  let%lwt () = again other "5" not_confirmed in
  (* only for that space *)
  let%lwt () = again space "5" not_confirmed in
  let used space =
    Hashtbl.fold
      (fun _ ({buckets; _} : Rate_limiter.t) used ->
        Hashtbl.fold
          (fun key (bucket : Rate_limiter.bucket) used ->
            if String.ends_with ~suffix:(" " ^ space) key then
              Api.Space_.AuthorizeSpaceSync.max_points - bucket.points
            else used )
          buckets used )
      Rate_limiter.Route.limiters 0
  in
  check (pair int int) "points" (496, 10) (used other, used space) ;
  answer_with confirm_registration confirm ;
  (* at the same time *)
  Hashtbl.reset Rate_limiter.Route.limiters ;
  let released, release = Lwt.wait () in
  answer_with confirm_registration (fun request ->
      let%lwt () = released in
      confirm request ) ;
  let asked = count_received confirm_registration in
  let before = asked () in
  let waiting =
    List.init 10 (fun i ->
        register db space origin ~token:("wait" ^ string_of_int i) )
  in
  let%lwt () = wait_until "all wait" (fun () -> asked () = before + 10) in
  let%lwt () = refuse_token "too many" limited in
  check int "that's free" 100 (used space) ;
  let%lwt _ = register db space origin ~token:"3" in
  Lwt.wakeup_later release () ;
  let%lwt () = Lwt_list.iter_p (Lwt.map ignore) waiting in
  let%lwt _ = register db space origin ~token:"later" in
  Lwt.return
    (check int "none are left" 0
       (Hashtbl.length Api.Space_.AuthorizeSpaceSync.confirming) )

(* those who can't read a space anymore don't hear of it anymore either *)
let test_losing_access db origin =
  set_up_app () ;
  let%lwt space = create_with_policy db (full_policy ()) in
  let%lwt () = put_members db space [(reader_did, true, false)] in
  let refuse_all ?(delegate = true) expected =
    let token = if delegate then Some (delegation space) else None in
    refuse_authorization db
      (authorization ?token space [notify origin])
      expected
  in
  let register ?token () =
    register ?token db space origin ~delegation_token:(delegation space)
    >|= ignore
  in
  let%lwt () = refuse_all not_found ~delegate:false in
  check int "nobody is asked about it" 0
    (count_received confirm_registration ()) ;
  let%lwt () = register () in
  let%lwt () = register () ~token:"another" in
  (* a token that's wrong says nothing about who can read it *)
  let%lwt () =
    refuse_authorization db
      (authorization ~token:"a.b.c" space [notify origin])
      bad_token
  in
  let%lwt () = check_registrations "both" space ["secret"; "another"] in
  let%lwt () = refuse_all not_found ~delegate:false in
  let%lwt () = check_registrations "withdrawn" space ["another"] in
  let%lwt () = register () in
  let%lwt () = remove_members db space [reader_did] in
  let%lwt () = refuse_all not_found in
  let%lwt () = check_registrations "not a member" space ["another"] in
  (* the same for apps *)
  let%lwt () = put_members db space [(reader_did, true, false)] in
  let%lwt () = register () in
  let%lwt () =
    update db space (full_policy ~allowed_apps:["https://app.example"] ())
  in
  let%lwt () = refuse_all (400, "AppNotAuthorized") in
  let%lwt () = check_registrations "another app" space ["another"] in
  (* if that can't be found out, nothing changes *)
  let%lwt () = update db space (full_policy ()) in
  let%lwt () = register () in
  let%lwt () = update db space (managed_policy []) in
  let%lwt () = refuse_all (502, "UpstreamFailure") in
  let%lwt () = check_registrations "maybe" space ["secret"; "another"] in
  let%lwt () = update db space (full_policy ()) in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = refuse_all (400, "RepoDeactivated") in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt () = check_registrations "deactivated" space ["secret"; "another"] in
  (* nor do they hear of what they've missed. the others still do *)
  let%lwt () = put_members db space [(reader_did, true, false)] in
  answer_status notify_space_update 503 ;
  let%lwt _ = put db space path in
  let%lwt () = settle () in
  let%lwt () =
    update db space (full_policy ~allowed_apps:["https://app.example"] ())
  in
  let%lwt () = refuse_all (400, "AppNotAuthorized") in
  let%lwt () = update db space (full_policy ()) in
  answer_status notify_space_update 200 ;
  forget_received () ;
  let%lwt () = advance minute in
  let%lwt () = settle () in
  check (list string) "only the other one" ["another"]
    (List.map
       (fun {body; _} -> text "token" body)
       (get_received notify_space_update) ) ;
  let%lwt () = register () in
  (* the space changes while the app is asked *)
  let%lwt () = put_members db space [(reader_did, true, false)] in
  answer_with confirm_registration (fun request ->
      let%lwt () = remove_members db space [reader_did] in
      confirm request ) ;
  let%lwt () =
    refuse_authorization db
      (authorization ~token:(delegation space) space
         [notify origin ~token:"third"] )
      not_found
  in
  let%lwt () = put_members db space [(reader_did, true, false)] in
  answer_with confirm_registration (fun request ->
      let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
      confirm request ) ;
  let%lwt () =
    refuse_authorization db
      (authorization ~token:(delegation space) space
         [notify origin ~token:"third"] )
      (400, "SpaceDeleted")
  in
  check_registrations "none" space []

(* telling them *)

let get_updates ?(token = "secret") () =
  get_received notify_space_update
  |> List.filter (fun {body; _} -> text "token" body = token)
  |> List.map (fun {body; token} ->
      check (option string) "no other secrets" None token ;
      member "update" body )

let type_of update =
  let name = text "$type" update in
  List.nth (String.split_on_char '#' name) 1

(* each comes after the one before *)
let check_chain ?(start = None) updates =
  List.fold_left
    (fun previous update ->
      check (option string) "previous" previous
        Json.Util.(member "prevSpaceRev" update |> to_string_option) ;
      Some (text "spaceRev" update) )
    start updates
  |> ignore

let test_telling_apps db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let%lwt _ = register db space origin in
  let%lwt _ = register db space origin ~token:"another" in
  let%lwt _ = put db space path in
  let%lwt () = settle () in
  let%lwt () = tell db (notice space) in
  let%lwt () = settle () in
  let%lwt _ = succeed db "removeWriter" (in_repo ~repo:reader_did space []) in
  let%lwt () = settle () in
  let%lwt writers = get_writers space in
  let updates = get_updates () in
  check (list string) "all of them"
    ["repoWrite"; "repoWrite"; "repoRemoved"]
    (List.map type_of updates) ;
  check_chain updates ;
  let%lwt {rev; hash} = get_latest space in
  let space_rev i = text "spaceRev" (List.nth updates i) in
  check (list json) "what they say"
    [ `Assoc
        [ ("$type", `String "com.atproto.space.defs#repoWrite")
        ; ("repo", `String did)
        ; ("repoRev", `String rev)
        ; ("data", Hermes.lex_bytes_to_yojson (Lthash.digest hash))
        ; ("spaceRev", `String (space_rev 0)) ]
    ; `Assoc
        [ ("$type", `String "com.atproto.space.defs#repoWrite")
        ; ("repo", `String reader_did)
        ; ("repoRev", `String (rev_at !time))
        ; ("data", Hermes.lex_bytes_to_yojson (some_data "a"))
        ; ("spaceRev", `String (space_rev 1))
        ; ("prevSpaceRev", `String (space_rev 0)) ]
    ; `Assoc
        [ ("$type", `String "com.atproto.space.defs#repoRemoved")
        ; ("repo", `String reader_did)
        ; ("spaceRev", `String (space_rev 2))
        ; ("prevSpaceRev", `String (space_rev 1)) ] ]
    updates ;
  check (list string) "the same as in the list"
    [space_rev 0; space_rev 2]
    (List.map (fun ({space_rev; _} : Store.writer) -> space_rev) writers) ;
  check (list json) "everyone hears the same" updates
    (get_updates ~token:"another" ()) ;
  List.iter
    (fun {body; _} -> check string "space" space (text "space" body))
    (get_received notify_space_update) ;
  (* nobody else hears of it *)
  forget_received () ;
  let%lwt other = create_public db ~skey:"other" in
  let%lwt _ = put db other path in
  let%lwt () = tell db (notice space ~rev:(rev_at (!time - 5))) in
  let%lwt () = settle () in
  check int "nothing new" 0 (count_received notify_space_update ()) ;
  (* members *)
  let%lwt () = update db space (full_policy ~publish_members:true ()) in
  let%lwt () =
    put_members db space [(reader_did, true, true); (forum, true, true)]
  in
  let%lwt () = advance 1 in
  let%lwt () = tell db (notice space) in
  let%lwt () = settle () in
  forget_received () ;
  let%lwt () =
    put_members db space [(reader_did, true, false); (forum, true, false)]
  in
  let%lwt () = settle () in
  let updates = get_updates () in
  check (list string) "in one go"
    ["repoRemoved"; "repoWrite"]
    (List.map type_of updates) ;
  check_chain updates
    ~start:
      Json.Util.(member "prevSpaceRev" (List.hd updates) |> to_string_option) ;
  check int "nothing is kept" 0 (Hashtbl.length Updates.apps) ;
  Lwt.return_unit

let test_apps_that_fail db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let%lwt _ = register db space origin in
  let write text = put db space path ~value:(record text) >|= ignore in
  let count = count_received notify_space_update in
  answer_status notify_space_update 500 ;
  let%lwt () = write "a" in
  let%lwt () = settle () in
  check int "tried" 1 (count ()) ;
  let%lwt () = write "b" in
  let%lwt () = write "c" in
  let%lwt () = settle () in
  check int "not again right away" 1 (count ()) ;
  let%lwt () = advance 9_999 in
  let%lwt () = settle () in
  check int "nor now" 1 (count ()) ;
  let%lwt () = advance 1 in
  let%lwt () = wait_until "tried" (fun () -> count () = 2) in
  let%lwt () = settle () in
  let%lwt writers = get_writers space in
  let latest = (List.hd writers).space_rev in
  let last () = List.nth (get_updates ()) (count () - 1) in
  check string "only the last one" latest (text "spaceRev" (last ())) ;
  let%lwt () = advance 19_999 in
  let%lwt () = settle () in
  check int "it takes longer now" 2 (count ()) ;
  answer_status notify_space_update 200 ;
  let%lwt () = advance 1 in
  let%lwt () = wait_until "told" (fun () -> count () = 3) in
  let%lwt () = settle () in
  check string "it knows now" latest (text "spaceRev" (last ())) ;
  let%lwt () = write "d" in
  let%lwt () = settle () in
  check int "the next one is sent at once" 4 (count ()) ;
  answer_status notify_space_update 500 ;
  let%lwt () = write "d2" in
  let%lwt () = settle () in
  let check_pause what expected =
    check (list int) what [expected]
      (List.map (fun (until, _) -> until - !time) !sleepers)
  in
  check_pause "failures from before don't count" 10_000 ;
  let%lwt () = advance 10_000 in
  let%lwt () = wait_until "tried" (fun () -> count () = 6) in
  let%lwt () = settle () in
  check_pause "the second one" 20_000 ;
  (* it works once, and then it doesn't *)
  answer_with notify_space_update (fun _ ->
      if count () = 7 then
        let%lwt () = write "d3" in
        Dream.empty `OK
      else Dream.empty `Internal_Server_Error ) ;
  let%lwt () = advance 20_000 in
  let%lwt () = wait_until "tried again" (fun () -> count () = 8) in
  let%lwt () = settle () in
  check_pause "starts from the beginning" 10_000 ;
  answer_status notify_space_update 200 ;
  let%lwt () = advance 10_000 in
  let%lwt () = wait_until "told" (fun () -> count () = 9) in
  let%lwt () = settle () in
  check (list int) "how long it takes"
    [10; 20; 40; 80; 160; 300; 300; 300]
    (List.map
       (fun failures -> Updates.pause_after ~failures / 1000)
       [1; 2; 3; 4; 5; 6; 7; 1000] ) ;
  (* an app that doesn't want it hears of the next one anyway *)
  answer_status notify_space_update 400 ;
  let%lwt () = write "e" in
  let%lwt () = settle () in
  check int "refused" 10 (count ()) ;
  let%lwt () = advance hour in
  let%lwt () = settle () in
  check int "not again" 10 (count ()) ;
  (* this goes on until the registration has expired *)
  let%lwt _ = register db space origin in
  time := Util.Time.now_ms () ;
  answer_status notify_space_update 503 ;
  let%lwt () = write "f" in
  let%lwt () = settle () in
  let before = count () in
  let rec step n =
    if n = 0 then Lwt.return_unit
    else
      let%lwt () = advance (10 * 1000) in
      let%lwt () = settle () in
      step (n - 1)
  in
  let%lwt () = step 70 in
  (* after 10, 30, 70, 150 and 310 seconds *)
  check int "attempts" 5 (count () - before) ;
  check int "forgotten" 0 (Hashtbl.length Updates.apps) ;
  check int "nobody waits" 0 (List.length !sleepers) ;
  (* or until later, if it's renewed meanwhile *)
  time := Util.Time.now_ms () ;
  let%lwt _ = register db space origin in
  let%lwt () = write "g" in
  let%lwt () = settle () in
  let%lwt store = User_store.connect did in
  let%lwt () =
    execute store.db
      (Printf.sprintf "UPDATE space_registration SET expires_at = %d"
         (!time + hour) )
  in
  let%lwt () = write "h" in
  answer_status notify_space_update 200 ;
  forget_received () ;
  let%lwt () = advance (30 * minute) in
  let%lwt () = settle () in
  Lwt.return (check int "still told" 1 (count ()))

let test_many_updates db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let%lwt _ = register db space origin in
  let released, release = Lwt.wait () in
  answer_with notify_space_update (fun _ ->
      let%lwt () = released in
      Dream.empty `OK ) ;
  let write i = put db space path ~value:(record (string_of_int i)) in
  let count = count_received notify_space_update in
  let%lwt _ = write 0 in
  let%lwt () = wait_until "sent" (fun () -> count () = 1) in
  let%lwt () =
    Lwt_list.iter_s (fun i -> write i >|= ignore) (List.init 20 succ)
  in
  check int "one at a time" 1 (count ()) ;
  Lwt.wakeup_later release () ;
  let%lwt () = settle () in
  check int "all of them" 21 (count ()) ;
  check_chain (get_updates ()) ;
  (* too many to wait *)
  forget_received () ;
  let released, release = Lwt.wait () in
  answer_with notify_space_update (fun _ ->
      let%lwt () = released in
      Dream.empty `OK ) ;
  let%lwt _ = write 100 in
  let%lwt () = wait_until "sent" (fun () -> count () = 1) in
  let%lwt () =
    Lwt_list.iter_s (fun i -> write (100 + i) >|= ignore) (List.init 21 succ)
  in
  Lwt.wakeup_later release () ;
  let%lwt () = settle () in
  let%lwt writers = get_writers space in
  check (list string) "the first and the last"
    [text "spaceRev" (List.hd (get_updates ())); (List.hd writers).space_rev]
    (List.map (text "spaceRev") (get_updates ())) ;
  (* if one of them doesn't arrive, there's no point in sending all the others *)
  forget_received () ;
  let released, release = Lwt.wait () in
  answer_with notify_space_update (fun _ ->
      let%lwt () = released in
      Dream.empty `Service_Unavailable ) ;
  let%lwt _ = write 200 in
  let%lwt () = wait_until "sent" (fun () -> count () = 1) in
  let%lwt _ = write 201 in
  let%lwt _ = write 202 in
  Lwt.wakeup_later release () ;
  let%lwt () = settle () in
  answer_status notify_space_update 200 ;
  let%lwt () = advance (10 * 1000) in
  let%lwt () = wait_until "sent again" (fun () -> count () = 2) in
  let%lwt () = settle () in
  let%lwt writers = get_writers space in
  check int "only one" 2 (count ()) ;
  check string "the last one" (List.hd writers).space_rev
    (text "spaceRev" (List.nth (get_updates ()) 1)) ;
  Lwt.return_unit

(* an app that's slow doesn't keep others waiting *)
let test_slow_apps db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let elsewhere = at_host "localhost" origin in
  let slow = List.init 9 (Printf.sprintf "slow%d") in
  let%lwt () =
    Lwt_list.iter_s
      (fun token -> register db space origin ~token >|= ignore)
      slow
  in
  let%lwt _ = register db space elsewhere ~token:"fast" in
  let released = ref (Lwt.wait ()) in
  let at_once = ref 0 and most = ref 0 in
  answer_with notify_space_update (fun {body; _} ->
      if text "token" body = "fast" then Dream.empty `OK
      else (
        incr at_once ;
        most := max !most !at_once ;
        let%lwt () = fst !released in
        decr at_once ;
        Dream.empty `Service_Unavailable ) ) ;
  let told token () = List.length (get_updates ~token ()) in
  let release () =
    let _, release = !released in
    released := Lwt.wait () ;
    Lwt.wakeup_later release ()
  in
  let rec release_all () =
    if Updates.room.taken = [] && Hashtbl.length Updates.ready = 0 then
      Lwt.return_unit
    else (
      release () ;
      let%lwt () = Lwt_unix.sleep 0.005 in
      release_all () )
  in
  let write text = put db space path ~value:(record text) >|= ignore in
  let limits : Room.limits =
    {all= 6; busy= 6; unproven= 4; unproven_busy= 4; sender= 6; host= 3}
  in
  let set_limits limits = Updates.room.limits <- limits in
  let%lwt () =
    with_limits Updates.room limits (fun () ->
        let%lwt () = write "a" in
        let%lwt () =
          wait_until "it's told" (fun () -> told "fast" () = 1 && !most >= 3)
        in
        check int "for each host" 3 !most ;
        let%lwt () = release_all () in
        most := 0 ;
        let%lwt () = advance (10 * 1000) in
        let%lwt () = wait_until "they're tried" (fun () -> !most >= 3) in
        let%lwt () = write "b" in
        let%lwt () = wait_until "it's told" (fun () -> told "fast" () = 2) in
        let%lwt () = release_all () in
        check int "not more" 3 !most ;
        check int "all were told twice" 2 (told "slow8" ()) ;
        (* the ones that aren't known to be fast don't get all of the places *)
        let try_with what ~after limits expected =
          set_limits limits ;
          most := 0 ;
          let%lwt () = advance (after * 1000) in
          let%lwt () =
            wait_until "they're tried" (fun () -> !most >= expected)
          in
          let%lwt () = release_all () in
          Lwt.return (check int what expected !most)
        in
        let%lwt () =
          try_with "for slow ones" ~after:20
            {limits with unproven= 2; unproven_busy= 2}
            2
        in
        let%lwt () =
          try_with "for one authority" ~after:40 {limits with sender= 2} 2
        in
        let%lwt () =
          try_with "for all of them" ~after:80 {limits with all= 1} 1
        in
        set_limits limits ;
        (* the same goes for apps that do answer, but only after a while *)
        Hashtbl.reset Updates.apps ;
        Hashtbl.reset Room.speeds ;
        let max_fine = !Room.max_fine in
        Room.max_fine := 0.01 ;
        at_once := 0 ;
        let wanted = ref 0 in
        let is_proven () = Room.is_proven (Remote.host_of_endpoint origin) in
        answer_with notify_space_update (fun _ ->
            incr at_once ;
            most := max !most !at_once ;
            let%lwt () = Lwt_unix.sleep 0.03 in
            let%lwt () =
              wait_until "the places are taken" (fun () ->
                  !most >= if is_proven () then !wanted else 2 )
            in
            decr at_once ; Dream.empty `OK ) ;
        let write_with what limits expected =
          set_limits limits ;
          wanted := expected ;
          most := 0 ;
          let%lwt () = write what in
          let%lwt () = settle () in
          Lwt.return (check int what expected !most)
        in
        let few : Room.limits =
          {limits with host= 6; unproven= 2; unproven_busy= 2}
        in
        let%lwt () = write_with "not known yet" few 2 in
        let%lwt () = write_with "slow" few 2 in
        Room.max_fine := max_fine ;
        let%lwt () = write_with "fast as soon as one was" few 6 in
        let%lwt () = write_with "still fast" few 6 in
        Lwt.return_unit )
  in
  Hashtbl.reset Updates.apps ; Lwt.return_unit

(* someone who has registered lots of apps in spaces of their own, each at another
   address. they never answer, or only take a while *)
let test_strangers_apps db origin =
  set_up_app () ;
  let stranger = Session other_did in
  let%lwt space = create_public db in
  let good = at_host "localhost" origin in
  let%lwt _ = register db space good ~token:"good" in
  let hosts = List.take 30 other_hosts in
  let%lwt spaces =
    Lwt_list.map_s
      (fun skey ->
        succeed ~auth:stranger db "createSpace"
          [ ("spaceType", `String space_type)
          ; ("skey", `String skey)
          ; ("policy", public_policy) ]
        >|= text "space" )
      ["a"; "b"; "c"]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun space ->
        Hashtbl.reset Rate_limiter.Route.limiters ;
        Lwt_list.iter_s
          (fun host ->
            register db space (at_host host origin) ~token:"bad" >|= ignore )
          hosts )
      spaces
  in
  let released, release = Lwt.wait () in
  let at_once = ref 0 in
  answer_with notify_space_update (fun {body; _} ->
      if text "token" body = "good" then Dream.empty `OK
      else (
        incr at_once ;
        let%lwt () = released in
        decr at_once ; Dream.empty `OK ) ) ;
  let told () = List.length (get_updates ~token:"good" ()) in
  let write_everywhere text =
    Lwt_list.iter_s
      (fun space -> write_as ~repo:other_did db space ~text)
      spaces
  in
  let limits = Updates.room.limits in
  let%lwt () = write_everywhere "a" in
  let%lwt () =
    wait_until "places are taken" (fun () -> !at_once = limits.unproven_busy)
  in
  (* nobody knows how fast it is, but its space has nothing else on the way *)
  let%lwt _ = put db space path in
  let%lwt () = wait_until "it's told" (fun () -> told () = 1) in
  check int "not more for them" limits.unproven_busy !at_once ;
  (* all of them are known to be fast, and then they aren't *)
  List.iter (fun host -> prove (at_host host origin)) hosts ;
  let%lwt () = write_everywhere "b" in
  let%lwt () =
    wait_until "more places are taken" (fun () -> !at_once = limits.sender)
  in
  let%lwt _ = put db space path ~value:(record "b") in
  let%lwt () = wait_until "it's told again" (fun () -> told () = 2) in
  check int "there's a limit" limits.sender !at_once ;
  Lwt.wakeup_later release () ;
  settle ()

let test_whose_turn _ origin =
  let asked = ref [] and waiting = Queue.create () in
  let status = ref `OK in
  answer_with notify_space_update (fun {body; _} ->
      asked := text "token" body :: !asked ;
      let answer, answered = Lwt.wait () in
      Queue.add answered waiting ;
      let%lwt () = answer in
      Dream.empty !status ) ;
  let is_asked token () = List.mem token !asked in
  let answer () = Lwt.wakeup_later (Queue.take waiting) () in
  let space name =
    parsed (uri ~authority:("did:web:" ^ name ^ ".invalid") "a")
  in
  let app (token, host) : Store.registration =
    {endpoint= at_host (List.nth other_hosts host) origin; token}
  in
  let send name apps =
    Updates.send (space name)
      (List.map (fun one -> (app one, !time + hour)) apps)
      [(Mist.Tid.now (), SpaceDeleted ())]
  in
  let%lwt () =
    with_limits Updates.room
      {(same_limits 1) with sender= 1; host= 1}
      (fun () ->
        let turns = Updates.room.turns in
        send "a" [("a1", 0); ("a2", 1); ("a3", 2); ("a4", 3)] ;
        send "b" [("b1", 4); ("b2", 5)] ;
        Updates.forget_registrations (space "a") [app ("a3", 2)] ;
        let%lwt () =
          Lwt_list.iter_s
            (fun token ->
              let%lwt () = wait_until ("asks " ^ token) (is_asked token) in
              answer () ; Lwt.return_unit )
            ["a1"; "b1"; "a2"; "b2"; "a4"]
        in
        let%lwt () = settle () in
        check int "one that was forgotten has no turn" 5
          (Updates.room.turns - turns) ;
        check (list string) "one after the other"
          ["a1"; "b1"; "a2"; "b2"; "a4"]
          (List.rev !asked) ;
        Lwt.return_unit )
  in
  asked := [] ;
  (* if there's no place for whoever is next, there can be one for someone else *)
  Hashtbl.reset Updates.room.served ;
  let%lwt () =
    with_limits Updates.room
      {(same_limits 9) with host= 1}
      (fun () ->
        send "a" [("a1", 0)] ;
        send "b" [("b1", 0); ("b2", 0)] ;
        send "c" [("c1", 1)] ;
        let%lwt () = wait_until "both are asked" (is_asked "c1") in
        check (slist string compare) "the others wait" ["a1"; "c1"] !asked ;
        let%lwt () =
          wait_until "all are asked" (fun () ->
              if not (Queue.is_empty waiting) then answer () ;
              List.length !asked = 4 && Queue.is_empty waiting )
        in
        settle () )
  in
  (* one that's forgotten while it's being told isn't told again if that fails *)
  asked := [] ;
  send "a" [("a1", 0)] ;
  let%lwt () = wait_until "it's asked" (is_asked "a1") in
  Updates.forget_registrations (space "a") [app ("a1", 0)] ;
  status := `Service_Unavailable ;
  answer () ;
  let%lwt () = settle () in
  let%lwt () = advance minute in
  let%lwt () = settle () in
  Lwt.return (check (list string) "once" ["a1"] !asked)

(* in a space that everyone can read, a stranger's apps are registered next to others *)
let test_strangers_in_space db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let hosts = List.take 12 other_hosts in
  let bad = List.map (fun host -> at_host host origin) hosts in
  let good = at_host "localhost" origin in
  let%lwt () =
    Lwt_list.iter_s
      (fun endpoint -> register db space endpoint ~token:"bad" >|= ignore)
      bad
  in
  let%lwt _ = register db space good ~token:"good" in
  let order () =
    List.map
      (fun {body; _} -> text "token" body)
      (get_received notify_space_update)
  in
  let silence () =
    let released, release = Lwt.wait () in
    answer_with notify_space_update (fun {body; _} ->
        if text "token" body = "good" then Dream.empty `OK
        else
          let%lwt () = released in
          Dream.empty `Gateway_Timeout ) ;
    release
  in
  let told () = List.mem "good" (order ()) in
  let write text = put db space path ~value:(record text) >|= ignore in
  let%lwt () =
    with_limits Updates.room
      {(same_limits 4) with sender= 4; host= 4}
      (fun () ->
        prove good ;
        let release = silence () in
        let%lwt () = write "a" in
        let%lwt () = wait_until "it's first" told in
        Lwt.wakeup_later release () ;
        let%lwt () = settle () in
        (* one that's new is before those that didn't answer *)
        Hashtbl.remove Room.speeds "localhost" ;
        let%lwt () = advance (5 * minute) in
        forget_received () ;
        let release = silence () in
        let%lwt () = write "b" in
        Lwt.wakeup_later release () ;
        let%lwt () = settle () in
        check bool "it's told" true (told ()) ;
        Lwt.return_unit )
  in
  (* the same goes for the news that the space is gone *)
  Hashtbl.reset Updates.apps ;
  forget_received () ;
  let release = silence () in
  let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
  let%lwt () =
    with_limits Notifier.room (same_limits 3) (fun () ->
        let running = run db in
        let%lwt () = wait_until "it's told that too" told in
        Lwt.wakeup_later release () ;
        running )
  in
  check int "everyone was asked" 13 (List.length (order ())) ;
  check_outbox db "the others are tried again"
    (List.map (fun _ -> ("deleted", space, "bad")) bad)

(* registrations that expire *)

let expire () = time := Util.Time.now_ms () + (11 * minute)

let test_expiry db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let%lwt _ = register db space origin in
  let%lwt _ = register db space origin ~token:"renewed" in
  let%lwt () = run db in
  expire () ;
  let%lwt store = User_store.connect did in
  let%lwt () =
    execute store.db
      (Printf.sprintf
         "UPDATE space_registration SET expires_at = %d WHERE token = 'renewed'"
         (!time + 1) )
  in
  let%lwt _ = put db space path in
  let%lwt () = settle () in
  check int "nothing about the change" 0 (List.length (get_updates ())) ;
  check int "only for the other" 1
    (List.length (get_updates ~token:"renewed" ())) ;
  let%lwt () = check_outbox db "noted" [("expired", space, "secret")] in
  let%lwt active =
    Store.read store (fun conn ->
        Store.list_active_registrations conn (parsed space) ~now:!time )
  in
  check (list string) "still registered" ["renewed"]
    (List.map (fun (({token; _} : Store.registration), _) -> token) active) ;
  answer_status notify_space_update 500 ;
  let%lwt () = run db in
  let%lwt _ = put db space path ~value:(record "b") in
  let%lwt () = settle () in
  Hashtbl.reset Updates.apps ;
  forget_received () ;
  answer_status notify_space_update 200 ;
  let%lwt () = advance minute in
  let%lwt () = run db in
  let%lwt writers = get_writers space in
  ( match get_updates () with
  | [update] ->
      check string "type"
        "com.atproto.space.notifySpaceUpdate#registrationExpired"
        (text "$type" update) ;
      check bool "rev" true
        (text "spaceRev" update < (List.hd writers).space_rev)
  | _ ->
      fail "not told once" ) ;
  let%lwt () = check_outbox db "told" [] in
  (* that's all *)
  forget_received () ;
  let%lwt _ = put db space path ~value:(record "c") in
  let%lwt () = settle () in
  let%lwt () = check_outbox db "only once" [("expired", space, "renewed")] in
  let%lwt () = run db in
  check int "silent" 0 (List.length (get_updates ())) ;
  check int "the other one" 1 (List.length (get_updates ~token:"renewed" ())) ;
  let%lwt () =
    check_registrations "for when it's deleted" space ["secret"; "renewed"]
  in
  (* it can come back, and expire again *)
  time := Util.Time.now_ms () ;
  let%lwt () =
    execute store.db
      "UPDATE space_registration SET expires_at = 1 WHERE token = 'secret'"
  in
  let%lwt _ = register db space origin in
  let%lwt _ = put db space path ~value:(record "d") in
  let%lwt () = settle () in
  check int "it's told again" 1 (List.length (get_updates ())) ;
  expire () ;
  let%lwt _ = put db space path ~value:(record "e") in
  let%lwt () = check_outbox db "again" [("expired", space, "secret")] in
  (* it registers before that's sent *)
  forget_received () ;
  let%lwt () =
    execute store.db
      (Printf.sprintf "UPDATE space_registration SET expires_at = %d"
         (!time + hour) )
  in
  let%lwt () = run db in
  check int "not true anymore" 0 (count_received notify_space_update ()) ;
  let%lwt () = check_outbox db "nothing left" [] in
  check_registrations "both" space ["secret"; "renewed"]

let app_schedule =
  (* 72 hours are over after 67:11 + 12 hours *)
  [1; 11; 71; 431; 1151; 1871; 2591; 3311; 4031; 4751]

let lose_notices db = execute db "DELETE FROM space_notice"

let test_expiry_retries db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let count = count_received notify_space_update in
  let expire_one () =
    time := Util.Time.now_ms () ;
    let%lwt _ = register db space origin in
    expire () ;
    let%lwt _ = put db space path ~value:(record (Tid.now ())) in
    Lwt.return !time
  in
  let%lwt start = expire_one () in
  answer_status notify_space_update 503 ;
  let%lwt () = run db in
  check int "tried" 1 (count ()) ;
  let%lwt () = check_attempts db ~count ~start app_schedule in
  let%lwt () = check_registrations "dropped" space [] in
  (* something in front of an app can have a problem *)
  let%lwt _ = expire_one () in
  let%lwt () =
    Lwt_list.iter_s
      (fun status ->
        answer_status notify_space_update status ;
        let%lwt () = run db in
        let%lwt () = advance hour in
        check_outbox db (string_of_int status) [("expired", space, "secret")] )
      [404; 403]
  in
  (* so an app that doesn't want to renew it is told as often as any other *)
  let%lwt () = lose_notices db in
  forget_received () ;
  let%lwt start = expire_one () in
  answer_error notify_space_update 400 "InvalidToken" ;
  let%lwt () = run db in
  let%lwt () = check_attempts db ~count ~start app_schedule in
  let%lwt () = check_registrations "refused" space [] in
  (* not if it registered while it was told for the last time *)
  let%lwt _ = expire_one () in
  let%lwt () =
    execute db "UPDATE space_notice SET attempts = 7, expires_at = 1"
  in
  let%lwt store = User_store.connect did in
  answer_with notify_space_update (fun _ ->
      let%lwt () =
        execute store.db
          (Printf.sprintf "UPDATE space_registration SET expires_at = %d"
             (!time + hour) )
      in
      respond ~status:`Bad_Request {|{"error":"InvalidToken"}|} () ) ;
  let%lwt () = run db in
  let%lwt () = check_outbox db "refused" [] in
  check_registrations "kept" space ["secret"]

let test_deletion db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let%lwt _ = register db space origin ~token:"expired" in
  let%lwt _ = register db space origin ~token:"told" in
  expire () ;
  let%lwt store = User_store.connect did in
  let set_expiry token at =
    execute store.db
      (Printf.sprintf
         "UPDATE space_registration SET expires_at = %d WHERE token = '%s'" at
         token )
  in
  let%lwt _ = put db space path in
  let%lwt () = run db in
  let%lwt () = set_expiry "told" (!time + hour) in
  let%lwt () = set_expiry "expired" (!time + hour) in
  let%lwt _ = register db space origin ~token:"active" in
  let%lwt () = set_expiry "active" (!time + hour) in
  let%lwt () = set_expiry "expired" !time in
  let%lwt () =
    execute store.db "UPDATE space_registration SET expiry_notified = 0"
  in
  (* one is waiting to hear that it isn't registered anymore, and another one has updates
     on the way *)
  answer_status notify_space_update 500 ;
  let%lwt _ = put db space path ~value:(record "b") in
  let%lwt () = settle () in
  let%lwt () = run db in
  let%lwt () = check_outbox db "expired" [("expired", space, "expired")] in
  forget_received () ;
  let delete () = succeed db "deleteSpace" [("space", `String space)] in
  let%lwt _ = delete () in
  let%lwt () =
    get_outbox db
    >|= List.map (fun {kind; app; attempts; _} -> (kind, app, attempts))
    >|= check
          (slist (triple string string int) compare)
          "all of them"
          [ ("deleted", "active", 0)
          ; ("deleted", "expired", 0)
          ; ("deleted", "told", 0) ]
  in
  check int "no more updates" 0 (Hashtbl.length Updates.apps) ;
  let%lwt () = run db in
  let updates =
    List.map
      (fun {body; _} -> member "update" body)
      (get_received notify_space_update)
  in
  let deleted =
    `Assoc
      [("$type", `String "com.atproto.space.notifySpaceUpdate#spaceDeleted")]
  in
  check (list json) "told" [deleted; deleted; deleted] updates ;
  let%lwt rows = get_outbox db in
  check (list int) "tried again later" [1; 1; 1]
    (List.map (fun row -> row.attempts) rows) ;
  (* deleting it again doesn't start over *)
  let%lwt _ = delete () in
  let%lwt again = get_outbox db in
  check bool "as before" true (rows = again) ;
  let%lwt () =
    refuse_authorization db
      (authorization space [notify origin])
      (400, "SpaceDeleted")
  in
  (* the last time that it's tried is after 72 hours *)
  let count = count_received notify_space_update in
  let start = !time in
  let%lwt () = execute db "DELETE FROM space_notice WHERE token <> 'active'" in
  let%lwt () = check_attempts db ~count ~start app_schedule in
  (* something in front of an app can have names for errors too *)
  time := Util.Time.now_ms () ;
  let%lwt _ = create_public db in
  let%lwt _ = register db space origin in
  let%lwt _ = delete () in
  let%lwt () =
    Lwt_list.iter_s
      (fun (status, error) ->
        answer_error notify_space_update status error ;
        let%lwt () = run db in
        let%lwt () = advance day in
        check_outbox db error [("deleted", space, "secret")] )
      [ (404, "Not Found")
      ; (403, "Forbidden")
      ; (501, "MethodNotImplemented")
      ; (400, "InvalidToken") ]
  in
  set_up_app () ;
  forget_received () ;
  let%lwt () = run db in
  let%lwt () = check_outbox db "told in the end" [] in
  check int "once" 1 (count_received notify_space_update ()) ;
  (* a space that's created again isn't gone *)
  time := Util.Time.now_ms () ;
  let%lwt _ = create_public db in
  let%lwt _ = register db space origin in
  let%lwt () = settle () in
  let%lwt _ = delete () in
  let%lwt _ = create_public db in
  forget_received () ;
  let%lwt () = run db in
  check int "not told" 0 (count_received notify_space_update ()) ;
  check_outbox db "nothing left" []

(* an app that doesn't hear that a space was deleted before it's created again. it only
   has the list from before *)
let test_created_again db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let%lwt store = User_store.connect did in
  let writers = List.init 600 (Printf.sprintf "did:plc:writer%03d") in
  let%lwt () =
    Store.transact store (fun tx ->
        let%lwt () =
          Lwt_list.iter_s
            (fun did ->
              Store.put_writer tx (parsed space) ~did ~rev:(rev_at !time)
                ~data:(some_data "a") )
            writers
        in
        Store.remove_writers tx (parsed space) ["did:plc:writer300"] )
  in
  let%lwt _ = put db space path in
  let list_after ?(cursor = "") () =
    Store.read store (fun conn ->
        Store.list_writers conn (parsed space) ~cursor ~limit:1000 )
  in
  let%lwt before = list_after () in
  let last writers : Store.writer =
    List.nth writers (List.length writers - 1)
  in
  let known = (last before).space_rev in
  let%lwt _ = register db space origin in
  let%lwt () = settle () in
  forget_received () ;
  let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
  check int "nobody is told about each of them" 0
    (count_received notify_space_update ()) ;
  let%lwt _ = create_public db in
  let%lwt () = run db in
  let%lwt body = register db space origin in
  let%lwt removed = list_after ~cursor:known () in
  check bool "something is new" true (text "spaceRev" body > known) ;
  check string "the space's rev" (last removed).space_rev (text "spaceRev" body) ;
  check (slist string compare) "everyone who was there"
    (did :: List.filter (( <> ) "did:plc:writer300") writers)
    (List.map
       (fun ({did; state; _} : Store.writer) ->
         check bool "removed" true (state = Removed) ;
         did )
       removed ) ;
  let revs = List.map (fun ({space_rev; _} : Store.writer) -> space_rev) in
  check int "each with a rev of its own" 600
    (List.length (List.sort_uniq compare (revs removed))) ;
  (* they can come back *)
  let%lwt () = tell db (notice space) in
  let%lwt _ = put db space path in
  let%lwt now = list_after ~cursor:(text "spaceRev" body) () in
  check (list string) "new ones" [reader_did; did]
    (List.map
       (fun ({did; state; _} : Store.writer) ->
         check bool "there" true (state <> Removed) ;
         did )
       now ) ;
  let%lwt () = settle () in
  check_chain ~start:(Some (text "spaceRev" body)) (get_updates ()) ;
  Lwt.return_unit

(* what's new while an app is told something else *)
let test_deletion_while_sending db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let%lwt _ = register db space origin in
  expire () ;
  let%lwt _ = put db space path in
  let sent, release = Lwt.wait () in
  answer_with notify_space_update (fun _ ->
      let%lwt () = sent in
      Dream.empty `OK ) ;
  let running = run db in
  let count = count_received notify_space_update in
  let%lwt () = wait_until "sent" (fun () -> count () = 1) in
  let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
  Lwt.wakeup_later release () ;
  let%lwt () = running in
  let%lwt () = run db in
  check (list string) "both"
    ["registrationExpired"; "spaceDeleted"]
    (List.map type_of (get_updates ())) ;
  let%lwt () = check_outbox db "nothing left" [] in
  (* another space of the same account, with an app that couldn't be told something *)
  time := Util.Time.now_ms () ;
  let%lwt other = create_public db ~skey:"other" in
  let%lwt _ = create_public db in
  let%lwt _ = register db space origin in
  let%lwt _ = register db other origin in
  answer_status notify_space_update 500 ;
  let%lwt _ = put db space path in
  let%lwt _ = put db other path in
  let%lwt () = settle () in
  forget_received () ;
  let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
  let%lwt () = execute db "DELETE FROM space_notice" in
  answer_status notify_space_update 200 ;
  let%lwt () = advance minute in
  let%lwt () = settle () in
  check (list string) "only the other one" [other]
    (List.map
       (fun {body; _} -> text "space" body)
       (get_received notify_space_update) ) ;
  (* a space that was created again, before anyone was told that it was deleted *)
  time := Util.Time.now_ms () ;
  let%lwt _ = create_public db in
  let%lwt _ = register db space origin in
  let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
  let%lwt _ = create_public db in
  let%lwt _ = register db space origin in
  expire () ;
  forget_received () ;
  let%lwt _ = put db space path in
  let%lwt () = run db in
  check (list string) "the last one" ["registrationExpired"]
    (List.map type_of (get_updates ())) ;
  check_outbox db "nothing left" []

let test_deactivated_authority_and_apps db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let%lwt _ = register db space origin in
  let%lwt _ = register db space origin ~token:"expired" in
  let%lwt store = User_store.connect did in
  let%lwt () =
    execute store.db
      (Printf.sprintf
         "UPDATE space_registration SET expires_at = %d WHERE token = 'expired'"
         !time )
  in
  let%lwt () = Data_store.deactivate_actor did db in
  make_known did ;
  let%lwt () = tell db (notice space) in
  let%lwt () = settle () in
  let%lwt () = run db in
  check int "nobody is told" 0 (count_received notify_space_update ()) ;
  let%lwt () = check_outbox db "nor later" [] in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt () = advance 1 in
  let%lwt () = tell db (notice space) in
  let%lwt () = settle () in
  let%lwt () = run db in
  ( match get_updates () with
  | [update] ->
      check bool "it has missed one" true (member "prevSpaceRev" update <> `Null)
  | _ ->
      fail "not told once" ) ;
  Lwt.return
    (check (list string) "expired" ["registrationExpired"]
       (List.map type_of (get_updates ~token:"expired" ())) )

(* a space that's imported can be one that apps already know from here *)
let test_imports db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let%lwt _ = put db space path in
  let export () =
    let%lwt response =
      request ~auth:me db "exportSpaceMeta" ~query:[("space", space)]
    in
    check int "exported" 200 (Dream.status_to_int (Dream.status response)) ;
    Dream.body response
  in
  let import archive =
    let%lwt response =
      request ~auth:me db "importSpaceMeta" ~body:archive
        ~content_type:Space.Archive.content_type
    in
    check int "imported" 200 (Dream.status_to_int (Dream.status response)) ;
    settle ()
  in
  let%lwt before = export () in
  let%lwt () = tell db (notice space) in
  let%lwt after = export () in
  let%lwt _ = register db space origin in
  let get_rev () =
    let%lwt store = User_store.connect did in
    Store.read store (fun conn -> Store.get_space_rev conn (parsed space))
  in
  let check_update what expected previous =
    match get_updates () with
    | [update] ->
        check string what expected (type_of update) ;
        check string "whose" reader_did (text "repo" update) ;
        check (option string) "comes after what they know" previous
          Json.Util.(member "prevSpaceRev" update |> to_string_option) ;
        forget_received () ;
        let%lwt rev = get_rev () in
        check (option string) "is the last one" rev
          (Some (text "spaceRev" update)) ;
        Lwt.return_unit
    | updates ->
        failf "%s: told %d times" what (List.length updates)
  in
  let%lwt () = import after in
  check int "nothing has changed" 0 (count_received notify_space_update ()) ;
  let%lwt rev = get_rev () in
  let%lwt () = import before in
  let%lwt () = check_update "one is gone" "repoRemoved" rev in
  let%lwt rev = get_rev () in
  let%lwt () = import after in
  let%lwt () = check_update "and back" "repoWrite" rev in
  (* the other server still is the one that tells them *)
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = import before in
  check int "not while it's inactive" 0 (count_received notify_space_update ()) ;
  check_outbox db "nor later" []

(* credentials that aren't good anymore *)

let notify_revoked = "notifyCredentialsRevoked"

let revoke ?auth ?(aud = did) db space ids =
  let auth =
    Option.value auth
      ~default:
        (bearer
           (service_token ~iss:forum ~key:(k256 forum_key) ~aud
              ~lxm:notify_revoked () ) )
  in
  call ~auth db notify_revoked
    [("space", `String space); ("credentials", strings ids)]

let test_revoking db _ =
  answer_status notify_repo_update 200 ;
  let%lwt _ = put db lobby path in
  let reader = get_credential lobby in
  let id, _ = Space.Token.describe_credential reader.credential in
  let read reader =
    let%lwt response =
      request db "listRecords"
        ~auth:(Headers (sign reader))
        ~query:(query_of (in_repo lobby []))
    in
    let%lwt body = Dream.body response in
    let status = Dream.status_to_int (Dream.status response) in
    Lwt.return (status, if status = 200 then "" else text "error" (parse body))
  in
  let check_read what reader expected =
    read reader >|= check (pair int string) what expected
  in
  let%lwt () = check_read "before" reader (200, "") in
  let expect what ?auth ?aud ?(space = lobby) ids (status, error) =
    let%lwt actual, body = revoke ?auth ?aud db space ids in
    check (pair int string) what (status, error)
      (actual, if actual = 200 then "" else text "error" body) ;
    Lwt.return_unit
  in
  let forbidden = (403, "Forbidden") and bad_token = (400, "InvalidToken") in
  let token ?iss ?(key = k256 forum_key) ?(aud = did) ?(lxm = notify_revoked) ()
      =
    bearer
      (service_token ~iss:(Option.value iss ~default:forum) ~key ~aud ~lxm ())
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, auth, expected) -> expect what ~auth [id] expected)
      [ ("nobody", Anonymous, (401, "AuthRequired"))
      ; ("garbage", bearer "a.b.c", (401, "AuthRequired"))
      ; ("the account itself", me, forbidden)
      ; ( "someone else"
        , token ~iss:reader_did ~key:(k256 reader_key) ()
        , bad_token )
      ; ("another key", token ~key:(k256 reader_key) (), bad_token)
      ; ("another method", token ~lxm:notify_repo_update (), bad_token)
      ; ("for this server", token ~aud:Env.did (), forbidden)
      ; ("for nobody", token ~aud:"" (), forbidden)
      ; ("by handle", token ~aud:"space-owner.invalid" (), forbidden)
      ; ("unknown account", token ~aud:"did:plc:nobody" (), forbidden)
      ; ("account without a repo there", token ~aud:other_did (), forbidden)
      ; ("another service", token ~aud:(did ^ "#other") (), bad_token) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (space, ids) -> expect "wrong" ~space ids invalid)
      [ (lobby, [])
      ; (lobby, List.init 101 string_of_int)
      ; (lobby, [id; ""])
      ; (lobby, [String.make 513 'a'])
      ; ("at:space/x", [id]) ]
  in
  let%lwt () = check_read "still" reader (200, "") in
  (* for another space *)
  let other = uri ~authority:forum "other" in
  let%lwt _ = put db other path in
  let%lwt () = expect "another space" ~space:other [id] (200, "") in
  let%lwt () = check_read "not this one" reader (200, "") in
  let%lwt () = expect "many" (List.init 99 string_of_int @ [id]) (200, "") in
  let revoked = (401, "CredentialRevoked") in
  let%lwt () = check_read "revoked" reader revoked in
  let%lwt () = expect "again" [id] (200, "") in
  let%lwt () = check_read "still revoked" reader revoked in
  let%lwt () = check_read "others aren't" (get_credential lobby) (200, "") in
  (* long enough for any credential *)
  let%lwt expires_at =
    Util.Sqlite.use_pool db (fun (module C : Caqti_lwt.CONNECTION) ->
        let open Caqti_request.Infix in
        C.find
          (Caqti_type.(unit ->! int)
             ~oneshot:true
             "SELECT min(expires_at) FROM space_revoked_credential" )
          () )
  in
  let left = expires_at - Util.Time.now_s () in
  check bool "for an hour" true (left >= 3600 && left < 3700) ;
  (* a deactivated account's repo can be read again soon *)
  let%lwt () = Data_store.deactivate_actor did db in
  let another = get_credential lobby in
  let id, _ = Space.Token.describe_credential another.credential in
  let%lwt () =
    expect "deactivated" [id] (200, "")
      ~auth:(token ~aud:(did ^ "#atproto_pds") ())
  in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt () = check_read "also revoked" another revoked in
  (* limits *)
  Hashtbl.reset Rate_limiter.Route.limiters ;
  let ids = List.init 100 string_of_int in
  let%lwt () =
    Lwt_list.iter_s
      (fun _ -> expect "many" ids (200, ""))
      (List.init 100 Fun.id)
  in
  let limited = (429, "RateLimitExceeded") in
  let%lwt () = expect "too many" ["a"] limited in
  (* the same account can be told by other authorities as well *)
  let find what =
    "com.atproto.space.notifyCredentialsRevoked-credentials-" ^ what
  in
  Hashtbl.remove Rate_limiter.Route.limiters (find "10000") ;
  let {buckets; _} : Rate_limiter.t =
    Hashtbl.find Rate_limiter.Route.limiters (find "20000")
  in
  let bucket = Hashtbl.find buckets did in
  check int "left" 10_000 bucket.points ;
  bucket.points <- 0 ;
  expect "too many for the account" ["a"] limited

(* the owner of a space, on the same server as the repos in it *)
let test_revoking_registrations db origin =
  set_up_app () ;
  let%lwt space = create_public db in
  let%lwt body = register db space origin in
  let%lwt _ = register db space origin ~token:"another" in
  let id, _ = Space.Token.describe_credential (text "credential" body) in
  let auth ?(aud = did) () =
    bearer (service_token ~iss:did ~key:Env.jwt_key ~aud ~lxm:notify_revoked ())
  in
  let%lwt status, _ = revoke db space [id] ~auth:(auth ()) in
  check int "revoked" 200 status ;
  let%lwt () = check_registrations "not told anymore" space ["another"] in
  let%lwt () = check_outbox db "it knows" [] in
  (* only the latest credential counts *)
  let%lwt body = register db space origin ~token:"another" in
  let first, _ = Space.Token.describe_credential (text "credential" body) in
  let%lwt body = register db space origin ~token:"another" in
  let second, _ = Space.Token.describe_credential (text "credential" body) in
  let%lwt _ = revoke db space [first] ~auth:(auth ()) in
  (* nor does one for another space *)
  let%lwt other = create_public db ~skey:"other" in
  let%lwt status, _ = revoke db other [second] ~auth:(auth ()) in
  check int "nothing to do" 200 status ;
  let%lwt () = check_registrations "renewed since" space ["another"] in
  let%lwt _ =
    succeed db "putRecord" ~auth:(Session other_did)
      (at ~repo:other_did space path [("record", record "hi")])
  in
  answer_status notify_space_update 503 ;
  let%lwt _ = put db space path in
  let%lwt () = settle () in
  let%lwt status, _ = revoke db space [second] ~auth:(auth ~aud:other_did ()) in
  check int "through another account" 200 status ;
  let%lwt () = check_registrations "none" space [] in
  (* what it has missed isn't tried again *)
  answer_status notify_space_update 200 ;
  forget_received () ;
  let%lwt () = advance hour in
  let%lwt () = settle () in
  check int "nothing more" 0 (count_received notify_space_update ()) ;
  Lwt.return_unit

(* whatever happens on the way, everyone knows how things are in the end *)
let test_random_changes db origin =
  Random.init 7 ;
  (* the other server keeps what it was told, and an app what it heard *)
  let spaces = [uri ~authority:forum "a"; uri ~authority:forum "b"] in
  let theirs : (string, string * Json.t) Hashtbl.t = Hashtbl.create 4 in
  let trouble () = Random.int 3 = 0 in
  answer_with notify_repo_update (fun {body; _} ->
      let space = text "space" body and rev = text "repoRev" body in
      let is_newer =
        match Hashtbl.find_opt theirs space with
        | Some (known, _) ->
            rev > known
        | None ->
            true
      in
      if trouble () then Dream.empty `Service_Unavailable
      else (
        if is_newer then Hashtbl.replace theirs space (rev, member "data" body) ;
        if trouble () then Dream.empty `Bad_Gateway else Dream.empty `OK ) ) ;
  answer_with confirm_registration confirm ;
  let%lwt own = create_public db in
  let heard = ref [] in
  answer_with notify_space_update (fun {body; _} ->
      if trouble () then Dream.empty `Service_Unavailable
      else (
        heard := member "update" body :: !heard ;
        Dream.empty `OK ) ) ;
  let%lwt _ = register db own origin in
  let accounts = [(me, did); (Session other_did, other_did)] in
  let%lwt () =
    Lwt_list.iter_s
      (fun i ->
        let auth, repo = List.nth accounts (Random.int 2) in
        let space =
          if repo = did then List.nth (own :: spaces) (Random.int 3) else own
        in
        let%lwt () =
          match Random.int 10 with
          | 0 ->
              succeed ~auth db "clearRecords" (in_repo ~repo space [])
              >|= ignore
          | 1 ->
              succeed ~auth db "deleteRecord" (at ~repo space path [])
              >|= ignore
          | 2 ->
              succeed db "removeWriter" (in_repo ~repo:other_did own [])
              >|= ignore
          | 3 | 4 ->
              run db
          | 5 ->
              advance (Random.int hour)
          | _ ->
              succeed ~auth db "putRecord"
                (at ~repo space path [("record", record (string_of_int i))])
              >|= ignore
        in
        (* its registration isn't what this is about *)
        let%lwt store = User_store.connect did in
        execute store.db
          (Printf.sprintf "UPDATE space_registration SET expires_at = %d"
             (!time + day) ) )
      (List.init 300 Fun.id)
  in
  let%lwt _ =
    succeed db "putRecord" ~auth:(Session other_did)
      (at ~repo:other_did own path [("record", record "last")])
  in
  let rec finish n =
    let%lwt () = run db in
    let%lwt () = settle () in
    let%lwt rows = get_outbox db in
    if (rows = [] && !sleepers = []) || n = 0 then Lwt.return_unit
    else
      let%lwt () = advance (10 * minute) in
      finish (n - 1)
  in
  let%lwt () = finish 60 in
  let%lwt () = check_outbox db "everything arrived" [] in
  let%lwt () =
    Lwt_list.iter_s
      (fun space ->
        let%lwt {rev; hash} = get_latest space in
        check
          (option (pair string json))
          space
          (Some (rev, Hermes.lex_bytes_to_yojson (Lthash.digest hash)))
          (Hashtbl.find_opt theirs space) ;
        Lwt.return_unit )
      spaces
  in
  let%lwt mine = get_latest own in
  let%lwt other = get_latest ~repo:other_did own in
  let%lwt writers = get_writers own in
  check
    (slist (pair string (option string)) compare)
    "writers"
    [(did, Some mine.rev); (other_did, Some other.rev)]
    (List.map describe writers) ;
  let revs = List.rev_map (text "spaceRev") !heard in
  check bool "in order" true (List.sort_uniq compare revs = revs) ;
  check string "the last one" (List.nth writers 1).space_rev
    (List.nth revs (List.length revs - 1)) ;
  Lwt.return_unit

(* databases that were replaced with older copies *)

let copy_of ?(is_ours = true) did =
  let file = Filename.temp_file "pegasus-restored-test" ".db" in
  let%lwt damage = Util.Sqlite.copy (User_store.db_location did) ~file in
  check (option string) "copied" None damage ;
  let%lwt () =
    if is_ours then User_store.prepare_backup file else Lwt.return_unit
  in
  Lwt.return file

(* the server isn't running while that's done *)
let stop did =
  match Hashtbl.find_opt User_store.pool_cache did with
  | Some {db; _} ->
      let%lwt () = Util.Sqlite.close db in
      Lwt.return (Hashtbl.remove User_store.pool_cache did)
  | None ->
      Lwt.return_unit

let restore did file =
  let%lwt () = stop did in
  remove_store did ;
  Sys.rename file (Util.Constants.user_db_filepath did) ;
  Lwt.return_unit

let is_marked did =
  let%lwt marked = User_store.peek did Util.Sqlite.is_from_backup in
  Lwt.return (Result.get_ok marked)

let is_main_marked db = Util.Sqlite.use_pool db Util.Sqlite.is_from_backup

let mark_main db =
  Util.Sqlite.use_pool db (fun conn -> Util.Sqlite.set_from_backup conn true)

let check_marks db what expected =
  let%lwt marks = Lwt_list.map_s is_marked [did; other_did] in
  let%lwt main = is_main_marked db in
  Lwt.return (check (list bool) (what ^ ", marks") expected (main :: marks))

let write_there db ~repo space text = write_as ~repo db space ~text

(* the list of a space has exactly the repo that [repo] has now *)
let check_listed ?(repo = other_did) what space =
  let%lwt {rev; hash} = get_latest ~repo space in
  get_writers space
  >|= fun writers ->
  match List.find_opt (fun ({did; _} : Store.writer) -> did = repo) writers with
  | Some {state= Written {rev= listed; data}; _} ->
      check string (what ^ ", rev") rev listed ;
      check bool (what ^ ", data") true (data = Lthash.digest hash)
  | _ ->
      failf "%s: isn't listed" what

let test_restored_authority db origin =
  set_up_app () ;
  answer_status notify_repo_update 200 ;
  let%lwt space = create_public db in
  let%lwt gone = create_public db ~skey:"gone" in
  let%lwt _ = register db space origin in
  let%lwt _ = put db space path in
  let%lwt _ = put db lobby path in
  let%lwt _ = succeed db "deleteSpace" [("space", `String gone)] in
  (* one with only people from elsewhere, who don't say anything new *)
  let%lwt quiet = create_public db ~skey:"quiet" in
  let%lwt _ = register db quiet origin ~token:"quiet" in
  let%lwt () = tell db (notice quiet) in
  let%lwt () = lose_notices db in
  let%lwt () = settle () in
  let%lwt copy = copy_of did in
  let%lwt () = is_marked did >|= check bool "not the original" false in
  (* someone here writes for the first time, and someone elsewhere *)
  let%lwt () = write_there db ~repo:other_did space "hi" in
  let%lwt () = run db in
  let%lwt () = tell db (notice space) in
  let%lwt () = tell db (notice quiet ~rev:(rev_at (!time + 1))) in
  let%lwt () = settle () in
  let get_last space =
    get_writers space
    >|= fun writers -> (Option.get (Mist.Util.last writers)).space_rev
  in
  let%lwt latest = get_last space and latest_in_quiet = get_last quiet in
  let%lwt old = get_latest lobby in
  let%lwt () = restore did copy in
  let%lwt () = check_marks db "restored" [false; true; false] in
  forget_received () ;
  let%lwt () = Space.Restored.run db in
  let%lwt () = settle () in
  let%lwt () = run db in
  let%lwt () = settle () in
  let%lwt () = check_listed "someone here" space in
  let%lwt () = check_listed ~repo:did "the account itself" space in
  let%lwt writers = get_writers space in
  check int "elsewhere, only with the next write" 2 (List.length writers) ;
  check bool "apps ask for all of them" true
    (List.for_all
       (fun ({space_rev; _} : Store.writer) -> space_rev > latest)
       writers ) ;
  let%lwt rev = get_last quiet in
  check bool "also if nobody has written" true (rev > latest_in_quiet) ;
  ( match get_updates ~token:"quiet" () with
  | [update] ->
      check string "that's told" rev (text "spaceRev" update) ;
      check bool "so that they see what they've missed" true
        (member "prevSpaceRev" update <> `String latest_in_quiet)
  | updates ->
      failf "%d updates" (List.length updates) ) ;
  check bool "they notice" true
    (List.exists
       (fun update -> member "prevSpaceRev" update <> `Null)
       (get_updates ()) ) ;
  let%lwt expected = latest_update lobby in
  let%lwt now = get_latest lobby in
  check bool "a new rev" true (now.rev > old.rev) ;
  check (list json) "other authorities are told" [expected]
    (List.map (fun {body; _} -> body) (get_received notify_repo_update)) ;
  let%lwt () = check_outbox db "nothing left" [] in
  let%lwt () = check_marks db "done" [false; false; false] in
  (* a deleted space stays deleted *)
  let%lwt () =
    refuse_authorization db (authorization gone []) (400, "SpaceDeleted")
  in
  (* only once *)
  forget_received () ;
  let%lwt () = Space.Restored.run db in
  let%lwt () = settle () in
  let%lwt () = check_outbox db "nothing new" [] in
  let%lwt later = get_latest lobby in
  check string "same rev" now.rev later.rev ;
  Lwt.return (check int "silent" 0 (count_received notify_space_update ()))

let test_restored_writer db _ =
  answer_status notify_repo_update 200 ;
  let%lwt space = create_public db in
  let%lwt () = write_there db ~repo:other_did space "a" in
  let%lwt () = write_there db ~repo:other_did lobby "a" in
  let%lwt copy = copy_of other_did in
  let%lwt () = write_there db ~repo:other_did space "b" in
  let%lwt () = write_there db ~repo:other_did lobby "b" in
  let%lwt () = run db in
  let%lwt latest = get_latest ~repo:other_did space in
  let%lwt () = restore other_did copy in
  let%lwt restored = get_latest ~repo:other_did space in
  check bool "older" true (restored.rev < latest.rev) ;
  forget_received () ;
  let%lwt () = Space.Restored.run db in
  let%lwt () = run db in
  let%lwt () = check_listed "what they have now" space in
  let%lwt now = get_latest ~repo:other_did space in
  check bool "newer than what's known" true (now.rev > latest.rev) ;
  check bool "the same records as in the copy" true (now.hash = restored.hash) ;
  let%lwt expected = latest_update ~repo:other_did lobby in
  check (list json) "elsewhere" [expected]
    (List.map (fun {body; _} -> body) (get_received notify_repo_update)) ;
  (* apps can't ask for only what's new, since what they have isn't what it was then *)
  let%lwt store = User_store.connect other_did in
  let%lwt ops =
    Util.Sqlite.use_pool store.db (fun (module C : Caqti_lwt.CONNECTION) ->
        C.find
          (Caqti_request.Infix.(Caqti_type.(unit ->! int))
             ~oneshot:true "SELECT count(*) FROM space_op" )
          () )
  in
  check int "no log" 0 ops ;
  check_marks db "done" [false; false; false]

(* backups are made of one account after another, and everything can be from another time *)
let test_restored_server db _ =
  answer_status notify_repo_update 200 ;
  let%lwt space = create_public db in
  let%lwt mine = copy_of did in
  let%lwt () = write_there db ~repo:other_did space "a" in
  let%lwt () = run db in
  let%lwt theirs = copy_of other_did in
  let%lwt () = restore did mine in
  let%lwt () = restore other_did theirs in
  let%lwt () = mark_main db in
  let%lwt () = check_writers "missing" space [] in
  let%lwt () = Space.Restored.run db in
  let%lwt () = run db in
  let%lwt () = check_listed "listed" space in
  let%lwt () = check_marks db "done" [false; false; false] in
  (* only the main one, which had what's still to be told *)
  let%lwt () = write_there db ~repo:other_did space "b" in
  let%lwt () = lose_notices db in
  let%lwt () = mark_main db in
  let%lwt before = get_latest ~repo:other_did space in
  let%lwt () = Space.Restored.run db in
  let%lwt () = run db in
  let%lwt () = check_listed "told again" space in
  let%lwt after = get_latest ~repo:other_did space in
  check string "nothing else changes" before.rev after.rev ;
  check_marks db "done" [false; false; false]

(* everything is done again until all of it has worked *)
let test_restoring_interrupted db _ =
  answer_status notify_repo_update 200 ;
  let%lwt space = create_public db in
  let%lwt copy = copy_of did in
  let%lwt () = write_there db ~repo:other_did space "a" in
  let%lwt () = write_there db ~repo:other_did lobby "a" in
  let%lwt () = run db in
  let%lwt () = restore did copy in
  let rename from upto =
    execute db (Printf.sprintf "ALTER TABLE %s RENAME TO %s" from upto)
  in
  let%lwt () = rename "space_notice" "elsewhere" in
  let%lwt () = Space.Restored.run db in
  let%lwt () = rename "elsewhere" "space_notice" in
  let%lwt () = check_marks db "not done" [false; true; false] in
  let%lwt () = check_writers "missing" space [] in
  let%lwt () = Space.Restored.run db in
  let%lwt () = run db in
  let%lwt () = check_listed "the next time" space in
  let%lwt () = check_marks db "done" [false; false; false] in
  (* only one account's spaces can't be changed now *)
  let%lwt _ = Space.Restored.mark_all () in
  let rename from upto =
    let%lwt store = User_store.connect did in
    execute store.db (Printf.sprintf "ALTER TABLE %s RENAME TO %s" from upto)
  in
  let%lwt () = rename "space_writer" "elsewhere" in
  let%lwt () = Space.Restored.run db in
  let%lwt () = rename "elsewhere" "space_writer" in
  let%lwt () = check_marks db "only that one is left" [false; true; false] in
  let%lwt () = Space.Restored.run db in
  let%lwt () = check_marks db "done" [false; false; false] in
  Lwt.return_unit

let write_file did contents =
  Out_channel.with_open_bin (Util.Constants.user_db_filepath did) (fun file ->
      Out_channel.output_string file contents )

(* an account whose database is damaged or missing doesn't keep the others from this *)
let test_restoring_with_trouble db _ =
  let%lwt space = create_public db in
  let%lwt _ = put db space path in
  let%lwt () = run db in
  let%lwt before = get_latest space in
  let try_with ?(can_be_marked = false) what break =
    let%lwt () = Lwt_list.iter_s stop [did; other_did] in
    let%lwt () = break () in
    let%lwt count, failed = Space.Restored.mark_all () in
    check int (what ^ ", marked") (if can_be_marked then 2 else 1) count ;
    check (list string) (what ^ ", not marked")
      (if can_be_marked then [] else [other_did])
      (List.map fst failed) ;
    check bool (what ^ ", with a reason") true
      (List.for_all (fun (_, reason) -> String.length reason > 5) failed) ;
    let%lwt () =
      is_main_marked db >|= check bool (what ^ ", the main one") true
    in
    let%lwt () = Space.Restored.run db in
    let%lwt () = is_marked did >|= check bool (what ^ ", done") false in
    let%lwt () = is_main_marked db >|= check bool (what ^ ", all done") false in
    let%lwt after = get_latest space in
    Lwt.return (check bool (what ^ ", renewed") true (after.rev > before.rev))
  in
  let%lwt () =
    try_with "damaged" (fun () ->
        remove_store other_did ;
        Lwt.return (write_file other_did (String.make 10_000 'a')) )
  in
  let%lwt () =
    (* that's a database without any tables *)
    try_with "empty" ~can_be_marked:true (fun () ->
        Lwt.return (write_file other_did "") )
  in
  try_with "missing" (fun () -> Lwt.return (remove_store other_did))

(* a database that can't be opened for now doesn't make every start tell everyone about
   everything again. it has a mark of its own if it was restored *)
let test_restoring_later db _ =
  answer_status notify_repo_update 200 ;
  let%lwt space = create_public db in
  let%lwt _ = put db space path in
  let%lwt () = write_there db ~repo:other_did space "a" in
  let%lwt () = run db in
  let%lwt _ = Space.Restored.mark_all () in
  let%lwt () = stop other_did in
  let in_the_way = Util.Constants.user_db_filepath other_did ^ "-wal" in
  (* the sqlite of macos leaves an empty one there *)
  (try Sys.remove in_the_way with Sys_error _ -> ()) ;
  Unix.symlink "/nowhere/a" in_the_way ;
  let%lwt () =
    match%lwt is_marked other_did with
    | exception Caqti_error.Exn _ ->
        Lwt.return_unit
    | _ ->
        fail "it can be opened"
  in
  let%lwt before = get_latest space in
  let%lwt () = Space.Restored.run db in
  let%lwt () = run db in
  let%lwt () = is_main_marked db >|= check bool "all done" false in
  let%lwt () = is_marked did >|= check bool "done" false in
  let%lwt renewed = get_latest space in
  check bool "renewed" true (renewed.rev > before.rev) ;
  let%lwt () = Space.Restored.run db in
  let%lwt again = get_latest space in
  check string "only once" renewed.rev again.rev ;
  Sys.remove in_the_way ;
  let%lwt () = is_marked other_did >|= check bool "still marked" true in
  let%lwt before = get_latest ~repo:other_did space in
  let%lwt () = Space.Restored.run db in
  let%lwt () = run db in
  let%lwt () = check_marks db "in the end" [false; false; false] in
  let%lwt after = get_latest ~repo:other_did space in
  check bool "it's renewed too" true (after.rev > before.rev) ;
  check_listed "listed" space

(* copies that the server didn't make have to be marked by an admin *)
let test_marking db _ =
  let mark did = Space.Restored.mark_account did in
  let expect_mark what did expected =
    mark did >|= fun result -> check bool what expected (Result.is_ok result)
  in
  let%lwt () = expect_mark "unknown" "did:plc:nobody" false in
  check bool "nothing is created" false (User_store.has_file "did:plc:nobody") ;
  let%lwt () = expect_mark "not a did" "../../pegasus" false in
  let%lwt () = expect_mark "one" other_did true in
  let%lwt () = check_marks db "only that one" [false; false; true] in
  let%lwt () = Space.Restored.run db in
  let%lwt () = check_marks db "done" [false; false; false] in
  let%lwt count, failed = Space.Restored.mark_all () in
  check (pair int int) "all" (2, 0) (count, List.length failed) ;
  let%lwt () = check_marks db "all of them" [true; true; true] in
  let%lwt () = Space.Restored.run db in
  let%lwt () = check_marks db "done" [false; false; false] in
  (* one from before there were spaces *)
  let%lwt () = stop other_did in
  remove_store other_did ;
  let path = Util.Constants.user_db_filepath other_did in
  let%lwt () =
    Util.Sqlite.with_connection
      (Uri.add_query_param' (Util.Sqlite.uri_of_file path) ("create", "true"))
      (fun (module C : Caqti_lwt.CONNECTION) ->
        C.exec
          (Caqti_request.Infix.(Caqti_type.(unit ->. unit))
             ~oneshot:true "CREATE TABLE a (b)" )
          () )
  in
  let%lwt () = User_store.prepare_backup path in
  is_marked other_did >|= check bool "an old one" true

(* nobody else is told while the account is deactivated *)
let test_restored_while_deactivated db origin =
  set_up_app () ;
  answer_status notify_repo_update 200 ;
  let%lwt space = create_public db in
  let%lwt _ = register db space origin in
  let%lwt _ = put db space path in
  let%lwt _ = put db lobby path in
  let%lwt () = run db in
  let%lwt () = settle () in
  let%lwt before = get_latest lobby in
  let%lwt copy = copy_of did in
  let%lwt () = restore did copy in
  let%lwt () = Data_store.deactivate_actor did db in
  forget_received () ;
  let%lwt () = Space.Restored.run db in
  let%lwt () = run db in
  let%lwt () = settle () in
  check int "authorities" 0 (count_received notify_repo_update ()) ;
  check int "apps" 0 (count_received notify_space_update ()) ;
  let%lwt () = check_marks db "done" [false; false; false] in
  let%lwt after = get_latest lobby in
  check bool "a new rev" true (after.rev > before.rev) ;
  let%lwt () = Data_store.activate_actor did db in
  let%lwt () = advance hour in
  let%lwt () = run db in
  Lwt.return
    (check int "once it's back" 1 (count_received notify_repo_update ()))

(* neither secrets nor which spaces there are *)
let test_logs db origin =
  let logged = Buffer.create 1000 in
  let report src _level ~over k msgf =
    msgf (fun ?header:_ ?tags:_ fmt ->
        Format.kasprintf
          (fun message ->
            (* http libraries log everything if they're told to *)
            if Logs.Src.name src = "pegasus" then
              Buffer.add_string logged (message ^ "\n") ;
            over () ;
            k () )
          fmt )
  in
  let reporter = Logs.reporter () and level = Logs.level () in
  let has affix = Util.str_contains ~affix (Buffer.contents logged) in
  Lwt.finalize
    (fun () ->
      Logs.set_reporter {report} ;
      Logs.set_level ~all:true (Some Debug) ;
      set_up_app () ;
      let%lwt space = create_public db in
      let token = "very-secret" in
      let%lwt _ = register db space origin ~token in
      let%lwt () =
        Lwt_list.iter_s
          (fun status ->
            List.iter
              (fun name -> answer_status name status)
              [notify_repo_update; notify_space_update; confirm_registration] ;
            let%lwt () =
              refuse_authorization db
                (authorization space [notify origin ~token:"another-secret"])
                not_confirmed
            in
            let%lwt _ =
              put db space path ~value:(record (string_of_int status))
            in
            let%lwt _ =
              put db lobby path ~value:(record (string_of_int status))
            in
            let%lwt () = settle () in
            let%lwt () = run db in
            let%lwt () = advance minute in
            settle () )
          [500; 400]
      in
      let%lwt () =
        (* a name that somebody made up mustn't break the log *)
        answer_error notify_repo_update 400 ("Odd\nname" ^ String.make 5000 'x') ;
        let%lwt () = run db in
        answer_error notify_repo_update 400 "SpaceNotFound" ;
        let%lwt () = advance hour in
        run db
      in
      let%lwt () =
        refuse_notice db
          (notice space ~rev:(rev_at (!time + hour)))
          (400, "FutureRev")
      in
      expire () ;
      answer_status notify_space_update 500 ;
      let%lwt _ = put db space path in
      let%lwt () = run db in
      let%lwt _ = succeed db "deleteSpace" [("space", `String space)] in
      let%lwt () = run db in
      List.iter
        (fun text -> check bool text true (has text))
        [ "couldn't tell 127.0.0.1 about a space"
        ; "127.0.0.1 refused to be told"
        ; "couldn't tell " ^ forum
        ; "gave up telling " ^ forum
        ; "127.0.0.1 didn't confirm" ] ;
      List.iter
        (fun text -> check bool text false (has text))
        [ "secret"
        ; "at:space"
        ; "com.example"
        ; "eyJ"
        ; "challenge"
        ; "Odd\nname"
        ; String.make 1000 'x' ] ;
      Lwt.return_unit )
    (fun () ->
      Logs.set_reporter reporter ;
      Logs.set_level ~all:true level ;
      Lwt.return_unit )

let test name f = test_case name `Quick (with_db f)

let () =
  Alcotest.run "space notices"
    [ ( "to authorities"
      , [ test "after every change" test_repo_notice
        ; test "tried again" test_repo_retries
        ; test "tried again after a long time" test_late_retries
        ; test "delays" test_delays
        ; test "jitter" test_jitter
        ; test "answers" test_answers
        ; test "changes while one is sent" test_change_while_sending
        ; test "changes that weren't saved" test_unsaved_changes
        ; test "changes that are being saved" test_change_being_saved
        ; test "a clock that's set back" test_clock_changes
        ; test "accounts that leave" test_accounts_that_leave
        ; test "accounts that come back" test_accounts_that_come_back
        ; test "authorities that move" test_moved_authority
        ; test "slow servers" test_fairness
        ; test "silent servers" test_silent_servers
        ; test "one silent server" test_one_silent_server
        ; test "whose turn it is" test_whose_turn_with_servers
        ; test "places" test_places
        ; test "slow apps and others" test_slow_app_and_others
        ; test "in the background" test_worker ] )
    ; ( "from other servers"
      , [ test "new writers" test_receiving
        ; test "wrong ones" test_wrong_notices
        ; test "who can write" test_who_can_write
        ; test "limits" test_limits
        ; test "deactivated authority" test_deactivated_authority
        ; test "the same server" test_same_server ] )
    ; ( "writers"
      , [ test "removing" test_removing_writers
        ; test "members" test_members_who_wrote
        ; test "listing" test_listing ] )
    ; ( "registrations"
      , [ test "confirming" test_registering
        ; test "limits" test_registration_limits
        ; test "losing access" test_losing_access ] )
    ; ( "to apps"
      , [ test "updates" test_telling_apps
        ; test "failures" test_apps_that_fail
        ; test "many updates" test_many_updates
        ; test "slow apps" test_slow_apps
        ; test "strangers' apps" test_strangers_apps
        ; test "whose turn it is" test_whose_turn
        ; test "strangers' apps in a space" test_strangers_in_space
        ; test "expiry" test_expiry
        ; test "expiry, tried again" test_expiry_retries
        ; test "deletion" test_deletion
        ; test "a space that's created again" test_created_again
        ; test "deletion while sending" test_deletion_while_sending
        ; test "deactivated authority" test_deactivated_authority_and_apps
        ; test "imports" test_imports ] )
    ; ( "revoked credentials"
      , [ test "rejected" test_revoking
        ; test "registrations" test_revoking_registrations ] )
    ; ( "restored backups"
      , [ test "of a space's authority" test_restored_authority
        ; test "of a writer" test_restored_writer
        ; test "of the whole server" test_restored_server
        ; test "interrupted" test_restoring_interrupted
        ; test "damaged databases" test_restoring_with_trouble
        ; test "one that can't be opened" test_restoring_later
        ; test "marked by an admin" test_marking
        ; test "while deactivated" test_restored_while_deactivated ] )
    ; ( "everything"
      , [test "logs" test_logs; test "random changes" test_random_changes] ) ]
