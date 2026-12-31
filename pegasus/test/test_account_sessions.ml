(* which account someone is signed in to, if the one they used was deleted, and maybe
   created again with the same did *)

open Alcotest
open Pegasus

let did = "did:plc:sessiontest"

let other_did = "did:plc:sessiontestother"

let create_account ?(did = did) db =
  let name = List.nth (String.split_on_char ':' did) 2 in
  Data_store.create_actor db ~did ~handle:(name ^ ".invalid")
    ~email:(name ^ "@example.invalid")
    ~password:"test-only"
    ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
    ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)

(* of the database that a test uses *)
let db_path = ref ""

let with_db f () =
  let path = Filename.temp_file "pegasus-sessions-test" ".db" in
  db_path := path ;
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     Lwt.finalize
       (fun () ->
         let%lwt () = Migrations.run_migrations Data_store db in
         Data_store.pool := Some db ;
         let%lwt () = create_account db in
         let%lwt () = create_account ~did:other_did db in
         let%lwt () =
           Lwt_list.iter_s
             (fun did -> User_store.connect ~create:true did |> Lwt.map ignore)
             [did; other_did]
         in
         f db )
       (fun () ->
         Data_store.pool := None ;
         let%lwt () = Util.Sqlite.close db in
         List.iter
           (fun suffix ->
             try Sys.remove (path ^ suffix) with Sys_error _ -> () )
           [""; "-wal"; "-shm"] ;
         Lwt.return_unit ) )

let execute db sql =
  Util.Sqlite.use_pool db (fun conn -> Migrations.execute_raw conn sql)

let get_actor ?(did = did) db =
  Data_store.get_actor_by_identifier did db |> Lwt.map Option.get

(* times are in milliseconds, so this makes sure that it isn't the same one *)
let create_again ?did db =
  let%lwt () = Lwt_unix.sleep 0.002 in
  create_account ?did db

let answer = pair int string

(* the status, and the name of the error *)
let read response =
  let%lwt body = Dream.body response in
  let error =
    try Yojson.Safe.(from_string body |> Util.member "error" |> Util.to_string)
    with _ -> ""
  in
  Lwt.return (Dream.status_to_int (Dream.status response), error)

(* tokens *)

(* a pair of tokens like Jwt.generate_jwt makes, from another time *)
let tokens_from iat =
  let sign scope =
    Jwt.symmetric_jwt_to_yojson
      { scope
      ; aud= Env.did
      ; sub= did
      ; iat
      ; exp= iat + Util.Time.hour
      ; jti= Printf.sprintf "%s-%d" scope iat }
    |> Jwt.sign_jwt ~signing_key:Env.jwt_key
  in
  (sign "com.atproto.access", sign "com.atproto.refresh")

let call db ?token method_ target handler =
  let headers =
    match token with
    | Some token ->
        [("Authorization", "Bearer " ^ token)]
    | None ->
        []
  in
  let%lwt response =
    handler ({req= Dream.request ~method_ ~target ~headers ""; db} : Xrpc.init)
  in
  read response

let get_session db token =
  call db ~token `GET "/xrpc/com.atproto.server.getSession"
    Api.Server.GetSession.handler

let refresh db token =
  call db ~token `POST "/xrpc/com.atproto.server.refreshSession"
    Api.Server.RefreshSession.handler

let delete_session db token =
  call db ~token `POST "/xrpc/com.atproto.server.deleteSession"
    Api.Server.DeleteSession.handler

let expired = (400, "ExpiredToken")

let test_tokens db =
  let now = Util.Time.now_s () in
  let access, refresh_token = tokens_from now in
  let%lwt result = get_session db access in
  check answer "access" (200, "") result ;
  let%lwt result = refresh db refresh_token in
  check answer "refresh" (200, "") result ;
  let check_refused name iat =
    let access, refresh_token = tokens_from iat in
    let%lwt result = get_session db access in
    check answer (name ^ ": access") expired result ;
    let%lwt result = refresh db refresh_token in
    check answer (name ^ ": refresh") expired result ;
    let%lwt result = delete_session db refresh_token in
    check answer (name ^ ": sign out") expired result ;
    Lwt.return_unit
  in
  let%lwt () = Data_store.delete_actor did db in
  let%lwt () = check_refused "deleted" (now - 1) in
  let%lwt () = create_again db in
  let%lwt () = check_refused "created again" (now - 1) in
  let access, refresh_token = Jwt.generate_jwt did in
  let%lwt result = get_session db access in
  check answer "new access" (200, "") result ;
  let%lwt result = refresh db refresh_token in
  check answer "new refresh" (200, "") result ;
  Lwt.return_unit

(* keeps its cookie like a browser. copies of it are separate *)
type browser = {mutable cookie: string option}

let new_browser () = {cookie= None}

let copy {cookie} = {cookie}

let cookie_name = "dream.session"

let form = "application/x-www-form-urlencoded"

(* a body that arrives only after something else has happened *)
let set_late_body req body what_happens =
  let open Dream_pure in
  let is_sent = ref false in
  let read ~data ~flush:_ ~ping:_ ~pong:_ ~close ~exn =
    if !is_sent then close 1000
    else
      Lwt.on_any (what_happens ())
        (fun () ->
          is_sent := true ;
          data
            (Bigarray.Array1.of_array Char C_layout
               (Array.of_seq (String.to_seq body)) )
            0 (String.length body) true true )
        exn
  in
  Message.set_server_stream req
    (Stream.stream
       (Stream.reader ~read ~close:ignore ~abort:ignore)
       Stream.no_writer )

(* what the server does with a request before a page gets it *)
let visit db browser ?(method_ = `GET) ?(target = "/account") ?(fields = [])
    ?(content_type = form) ?(body = Dream.to_form_urlencoded fields) ?meanwhile
    handler =
  let headers =
    ("Content-Type", content_type)
    ::
    ( match browser.cookie with
    | Some cookie ->
        [("Cookie", cookie)]
    | None ->
        [] )
  in
  let req = Dream.request ~method_ ~target ~headers body in
  Option.iter (set_late_body req body) meanwhile ;
  let%lwt response =
    req
    |> Dream.set_secret "test-only"
       @@ Dream.cookie_sessions
       @@ fun req -> handler ({req; db} : Xrpc.init)
  in
  List.iter
    (fun cookie ->
      let cookie = List.hd (String.split_on_char ';' cookie) in
      if Util.str_contains ~affix:cookie_name cookie then
        browser.cookie <- Some cookie )
    (Dream.headers response "Set-Cookie") ;
  Lwt.return response

let sign_in db browser did =
  let%lwt _ =
    visit db browser ~method_:`POST (fun {req; _} ->
        let%lwt () = Session.log_in_did req did in
        Dream.empty `OK )
  in
  Lwt.return_unit

let accounts = pair (option string) (list string)

(* the account that a browser uses, and all it's signed in to *)
let get_accounts ?method_ db browser =
  let result = ref (None, []) in
  let%lwt _ =
    visit db browser ?method_ (fun {req; _} ->
        let%lwt current = Session.Raw.get_current_did req in
        let%lwt all = Session.Raw.get_logged_in_dids req in
        let%lwt is_logged_in = Session.is_logged_in req did in
        check bool "is_logged_in" (List.mem did all) is_logged_in ;
        result := (current, all) ;
        Dream.empty `OK )
  in
  Lwt.return !result

let check_accounts ?method_ db browser name expected =
  let%lwt result = get_accounts ?method_ db browser in
  check accounts name expected result ;
  Lwt.return_unit

(* the session's data is also kept in memory for a while *)
let forget_sessions () = Hashtbl.reset Session.cache

let with_and_without_memory f db =
  let%lwt () = f ~forget:ignore db in
  f ~forget:forget_sessions db

let test_cookie ~forget db =
  let browser = new_browser () in
  let%lwt () = check_accounts db browser "nobody" (None, []) in
  let%lwt () = sign_in db browser did in
  let%lwt () = check_accounts db browser "signed in" (Some did, [did]) in
  let earlier = copy browser in
  let%lwt () = Data_store.delete_actor did db in
  forget () ;
  let%lwt () = check_accounts db browser "deleted" (None, []) in
  (* like when it's deleted in one browser and created again in the other *)
  let browser = copy earlier in
  let%lwt () = create_again db in
  forget () ;
  let%lwt () = check_accounts db browser "created again" (None, []) in
  let%lwt () = check_accounts db (copy earlier) "another copy" (None, []) in
  let browser = copy earlier in
  let%lwt () = sign_in db browser did in
  let%lwt () = check_accounts db browser "new sign-in" (Some did, [did]) in
  forget () ;
  let%lwt () = check_accounts db browser "still signed in" (Some did, [did]) in
  let%lwt () = check_accounts db earlier "copy from before" (None, []) in
  let%lwt () = check_accounts db browser "not affected" (Some did, [did]) in
  Lwt.return_unit

(* how the website saved this before it said when the account was created *)
let older_cookie db dids =
  let browser = new_browser () in
  let%lwt _ =
    visit db browser (fun {req; _} ->
        let%lwt () =
          Dream.set_session_field req "pegasus.session"
            (Yojson.Safe.to_string
               (`Assoc
                  [ ("current_did", `String (List.hd dids))
                  ; ( "logged_in_dids"
                    , `List (List.map (fun d -> `String d) dids) )
                  ; ("session_id", `String (Mist.Tid.now ()))
                  ; ("admin_authenticated", `Bool false) ] ) )
        in
        Dream.empty `OK )
  in
  Lwt.return browser

let test_older_cookie ~forget db =
  let%lwt () = execute db "UPDATE actors SET has_older_cookies = 1" in
  let%lwt browser = older_cookie db [did; other_did] in
  let earlier = copy browser in
  let%lwt () =
    check_accounts db browser "stays signed in" (Some did, [did; other_did])
  in
  check bool "saves when the accounts were created" true
    (browser.cookie <> earlier.cookie) ;
  forget () ;
  let updated = copy browser in
  let%lwt () =
    check_accounts db browser "and still is" (Some did, [did; other_did])
  in
  check bool "only once" true (browser.cookie = updated.cookie) ;
  let%lwt () = Data_store.delete_actor did db in
  let%lwt () = create_again db in
  forget () ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, browser) ->
        check_accounts db browser name (Some other_did, [other_did]) )
      [("created again", earlier); ("updated", updated)]
  in
  (* an account that was created since never had such a cookie *)
  let%lwt browser = older_cookie db [did] in
  check_accounts db browser "new account" (None, [])

(* everyone is signed out while the account stays *)
let test_ending_sessions ~forget db =
  let%lwt () = execute db "UPDATE actors SET has_older_cookies = 1" in
  let%lwt older = older_cookie db [did; other_did] in
  let browser = new_browser () in
  let%lwt () = sign_in db browser did in
  let ending = Data_store.end_sessions ~did db in
  (* for example with a password that was checked right before *)
  let%lwt () = Lwt_unix.sleep 0.1 in
  let late = new_browser () in
  let%lwt () = sign_in db late did in
  let%lwt () = ending in
  forget () ;
  let%lwt () = check_accounts db browser "signed out" (None, []) in
  let%lwt () = check_accounts db late "too early" (None, []) in
  let%lwt () =
    check_accounts db older "other accounts stay" (Some other_did, [other_did])
  in
  let%lwt () = sign_in db browser did in
  forget () ;
  check_accounts db browser "signed in again" (Some did, [did])

let get_status response = Dream.status_to_int (Dream.status response)

let status_and_location response =
  ( get_status response
  , Option.value ~default:"" (Dream.header response "Location") )

(* the token in a page's forms *)
let get_form_token db browser =
  let token = ref "" in
  let%lwt _ =
    visit db browser (fun {req; _} ->
        token := Dream.csrf_token req ;
        Dream.empty `OK )
  in
  Lwt.return !token

(* the database *)

let get_counts db did =
  Lwt_list.map_s
    (fun (table, column) ->
      let query =
        Caqti_request.Infix.(Caqti_type.(string ->! int) ~oneshot:true)
          (Printf.sprintf "SELECT count(*) FROM %s WHERE %s = ?" table column)
      in
      Util.Sqlite.use_pool db (fun conn ->
          let module C = (val conn : Caqti_lwt.CONNECTION) in
          C.find query did ) )
    [ ("oauth_tokens", "did")
    ; ("oauth_codes", "authorized_by")
    ; ("pending_2fa", "did")
    ; ("email_codes", "did") ]

(* one of each, for an account that doesn't have to exist *)
let add_sessions ?(created_at = Util.Time.now_ms ()) ?(name = "") db did =
  let id = did ^ name in
  let expires_at = Util.Time.now_ms () + Util.Time.hour in
  let%lwt () =
    Oauth.Queries.insert_par_request db
      { request_id= id
      ; client_id= "client"
      ; request_data= "{}"
      ; dpop_jkt= None
      ; client_auth= None
      ; expires_at
      ; created_at }
  in
  let%lwt () =
    Oauth.Queries.insert_auth_code db
      { code= id
      ; request_id= id
      ; authorized_by= Some did
      ; authorized_at= Some created_at
      ; authorized_ip= None
      ; authorized_user_agent= None
      ; scope= Some "atproto"
      ; shown_to= Some did
      ; expires_at
      ; used= false }
  in
  let%lwt () =
    Oauth.Queries.insert_oauth_token db
      { session_id= id
      ; refresh_token= id
      ; client_id= "client"
      ; did
      ; dpop_jkt= "jkt"
      ; client_auth= None
      ; scope= "atproto"
      ; created_at
      ; last_refreshed_at= created_at
      ; session_expires_at= Oauth.Token.session_expires_at_ms created_at
      ; expires_at
      ; last_ip= ""
      ; last_user_agent= None }
  in
  let%lwt _ = Two_factor.create_pending_session ~did db in
  Data_store.set_email_code ~did ~purpose:"reset_password" ~code:id ~expires_at
    db

let counts = list int

(* new passwords *)

let count_passkeys db =
  Util.Sqlite.use_pool db
    Caqti_lwt.(
      fun (module C : CONNECTION) ->
        C.find
          Caqti_request.Infix.(
            (Caqti_type.unit ->! Caqti_type.int) "SELECT count(*) FROM passkeys" )
          () )

let can_log_in db password =
  Data_store.try_login ~id:did ~password db |> Lwt.map Option.is_some

(* [change] is given a browser that's signed in to both accounts, and [stays] is what
   it's signed in to after that *)
let check_password_change ~forget ~stays db change =
  let%lwt () = add_sessions db did in
  let%lwt () = add_sessions db other_did in
  let%lwt () =
    execute db
      (Printf.sprintf
         {|INSERT INTO passkeys (did, credential_id, public_key, created_at)
           VALUES ('%s', x'00', x'00', 1);
           UPDATE actors SET email_2fa_enabled = 1 WHERE did = '%s';|}
         did did )
  in
  let%lwt before = get_actor db in
  let browser = new_browser () in
  let%lwt () = sign_in db browser other_did in
  let%lwt () = sign_in db browser did in
  let earlier = copy browser in
  let elsewhere = new_browser () in
  let%lwt () = sign_in db elsewhere did in
  let access, refresh_token = Jwt.generate_jwt did in
  let other_access, _ = Jwt.generate_jwt other_did in
  let%lwt () = change browser in
  forget () ;
  let%lwt () = check_accounts db browser "the browser that did it" stays in
  let%lwt () =
    check_accounts db earlier "its cookie from before"
      (Some other_did, [other_did])
  in
  let%lwt () = check_accounts db elsewhere "another browser" (None, []) in
  let%lwt result = get_session db access in
  check answer "access token" expired result ;
  let%lwt result = refresh db refresh_token in
  check answer "refresh token" expired result ;
  let%lwt result = get_counts db did in
  check counts "apps and codes" [0; 0; 0; 0] result ;
  let%lwt result = get_counts db other_did in
  check counts "of another account" [1; 1; 1; 1] result ;
  let%lwt result = get_session db other_access in
  check answer "token of another account" (200, "") result ;
  let%lwt result = can_log_in db "test-only" in
  check bool "old password" false result ;
  let%lwt result = can_log_in db "a new password" in
  check bool "new password" true result ;
  let%lwt result = count_passkeys db in
  check int "passkeys stay" 1 result ;
  let%lwt after = get_actor db in
  check bool "nothing else is different" true
    ( after
    = { before with
        password_hash= after.password_hash
      ; sessions_since= after.sessions_since } ) ;
  let access, refresh_token = Jwt.generate_jwt did in
  let%lwt result = get_session db access in
  check answer "new sign-in" (200, "") result ;
  let%lwt result = refresh db refresh_token in
  check answer "and it can be refreshed" (200, "") result ;
  Lwt.return_unit

let send_password ?(did = did) ?(current = "test-only") ?confirm db ~token
    browser password =
  let%lwt response =
    visit db browser ~method_:`POST Api.Account_.Security.Index.post_handler
      ~fields:
        [ ("dream.csrf", token)
        ; ("did", did)
        ; ("action", "change_password")
        ; ("current_password", current)
        ; ("new_password", password)
        ; ("confirm_password", Option.value confirm ~default:password) ]
  in
  Lwt.return (status_and_location response)

let page_message kind message =
  ( 303
  , Printf.sprintf "/account/security?%s=%s" kind
      (String.concat "+" (String.split_on_char ' ' message)) )

let changed =
  page_message "success"
    "Password updated. All other browsers and apps were signed out."

let test_password_on_the_page ~forget db =
  check_password_change ~forget db
    ~stays:(Some did, [did; other_did])
    (fun browser ->
      let%lwt token = get_form_token db browser in
      let%lwt result = send_password db ~token browser "a new password" in
      check (pair int string) "changed" changed result ;
      Lwt.return_unit )

let test_password_reset db =
  let create_code () =
    Auth_code.create ~purpose:Reset_password ~did ~ttl_ms:Util.Time.hour db
  in
  check_password_change ~forget:ignore db ~stays:(Some other_did, [other_did])
    (fun browser ->
      let%lwt csrf_token = get_form_token db browser in
      let send code password =
        let%lwt response =
          visit db browser ~method_:`POST
            Api.Account_.Password_reset.post_handler
            ~fields:
              [ ("dream.csrf", csrf_token)
              ; ("step", "reset")
              ; ("token", code)
              ; ("password", password) ]
        in
        Lwt.return (status_and_location response)
      in
      let%lwt code = create_code () in
      let%lwt result = send code "short" in
      check (pair int string) "too short" (400, "") result ;
      let%lwt result = send code "a new password" in
      let success = "/account/reset?step=success" in
      check (pair int string) "changed" (303, success) result ;
      let%lwt result = send code "another password" in
      check (pair int string) "only once" (400, "") result ;
      let%lwt response =
        visit db browser ~target:success Api.Account_.Password_reset.get_handler
      in
      let%lwt body = Dream.body response in
      check bool "says what happened" true
        (Util.str_contains ~affix:"all browsers and apps were signed out" body) ;
      Lwt.return_unit )

(* nothing changes, and nobody is signed out *)
let test_refused_passwords db =
  let browser = new_browser () in
  let%lwt () = sign_in db browser did in
  let%lwt () = add_sessions db did in
  let access, _ = Jwt.generate_jwt did in
  let%lwt before = get_actor db in
  let%lwt token = get_form_token db browser in
  let try_ ?current ?confirm name password message =
    let%lwt result =
      send_password db ~token (copy browser) ?current ?confirm password
    in
    check (pair int string) name (page_message "error" message) result ;
    Lwt.return_unit
  in
  let%lwt () =
    try_ "wrong password" "a new password" ~current:"wrong"
      "Incorrect current password."
  in
  let%lwt () =
    try_ "no password" "a new password" ~current:""
      "Incorrect current password."
  in
  let%lwt () =
    try_ "not the same" "a new password" ~confirm:"another password"
      "Passwords do not match."
  in
  let too_short = "Password must be at least 8 characters." in
  let%lwt () = try_ "short" "1234567" too_short in
  let%lwt () = try_ "empty" "" too_short in
  let%lwt after = get_actor db in
  check bool "the same" true (before = after) ;
  let%lwt result = get_session db access in
  check answer "token" (200, "") result ;
  let%lwt result = get_counts db did in
  check counts "apps and codes" [1; 1; 1; 1] result ;
  check_accounts db browser "browser" (Some did, [did])

let () =
  Mirage_crypto_rng_unix.use_default () ;
  let case name f = test_case name `Quick (with_db f) in
  run "account sessions"
    [ ( "tokens"
      , [ case "deleted account" test_tokens
        ] )
    ; ( "website"
      , [ case "deleted account" (with_and_without_memory test_cookie)
        ; case "older cookie" (with_and_without_memory test_older_cookie)
        ; case "ending sessions" (with_and_without_memory test_ending_sessions)
        ] )
    ; ( "new password"
      , [ case "on the page" (test_password_on_the_page ~forget:ignore)
        ; case "with a code" test_password_reset
        ; case "refused" test_refused_passwords
        ] )
    ]
