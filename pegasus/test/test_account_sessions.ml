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

let with_db f () =
  let path = Filename.temp_file "pegasus-sessions-test" ".db" in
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
         let%lwt () = Caqti_lwt_unix.Pool.drain db in
         List.iter
           (fun suffix ->
             try Sys.remove (path ^ suffix) with Sys_error _ -> () )
           [""; "-wal"; "-shm"] ;
         Lwt.return_unit ) )

let execute db sql =
  Util.Sqlite.use_pool db (fun conn -> Migrations.execute_raw conn sql)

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

(* the account seems to have been created later than now *)
let test_tokens_after_clock_change db =
  let set_created_at ms =
    execute db (Printf.sprintf "UPDATE actors SET created_at = %d" ms)
  in
  let%lwt () = set_created_at (Util.Time.now_ms () + Util.Time.hour) in
  let access, refresh_token = Jwt.generate_jwt did in
  let%lwt result = get_session db access in
  check answer "access" (200, "") result ;
  let%lwt result = refresh db refresh_token in
  check answer "refresh" (200, "") result ;
  (* an account that's as old as the token *)
  let now = Util.Time.now_s () in
  let%lwt () = set_created_at ((now * 1000) + 999) in
  let%lwt result = get_session db (fst (tokens_from now)) in
  check answer "same second" (200, "") result ;
  let%lwt result = get_session db (fst (tokens_from (now - 1))) in
  check answer "second before" expired result ;
  Lwt.return_unit

(* methods that also work without a token *)
let test_optional_token db =
  let access, _ = tokens_from (Util.Time.now_s ()) in
  let%lwt () = Data_store.delete_actor did db in
  let handler =
    Xrpc.handler (fun {auth; _} ->
        Dream.empty (if auth = Unauthenticated then `OK else `Unauthorized) )
  in
  let%lwt result = call db ~token:access `GET "/xrpc/x" handler in
  check answer "signed out" (200, "") result ;
  Lwt.return_unit

(* the website *)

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

(* signing in is only for the cookie that the browser gets then *)
let test_signing_in_again db =
  let browser = new_browser () in
  let%lwt () = sign_in db browser other_did in
  let earlier = copy browser in
  let%lwt () = sign_in db browser did in
  let%lwt () = check_accounts db browser "both" (Some did, [did; other_did]) in
  let%lwt () =
    check_accounts db earlier "only the first" (Some other_did, [other_did])
  in
  let is_admin browser =
    let result = ref false in
    let%lwt _ =
      visit db browser (fun {req; _} ->
          let%lwt is_admin = Session.is_admin_authenticated req in
          result := is_admin ;
          Dream.empty `OK )
    in
    Lwt.return !result
  in
  let earlier = copy browser in
  let%lwt _ =
    visit db browser ~method_:`POST (fun {req; _} ->
        let%lwt () = Session.set_admin_authenticated req true in
        Dream.empty `OK )
  in
  let%lwt result = is_admin browser in
  check bool "admin" true result ;
  let%lwt result = is_admin earlier in
  check bool "copy from before" false result ;
  let%lwt () =
    check_accounts db browser "still signed in" (Some did, [did; other_did])
  in
  Lwt.return_unit

(* the other accounts stay signed in *)
let test_other_accounts ~forget db =
  let browser = new_browser () in
  let%lwt () = sign_in db browser other_did in
  let%lwt () = sign_in db browser did in
  let%lwt () = Data_store.delete_actor did db in
  forget () ;
  let%lwt () =
    check_accounts db browser "goes on with the other one"
      (Some other_did, [other_did])
  in
  let%lwt () = create_again db in
  let browser = new_browser () in
  let%lwt () = sign_in db browser did in
  let%lwt () = sign_in db browser other_did in
  let%lwt () = Data_store.delete_actor did db in
  forget () ;
  let%lwt () =
    check_accounts db browser "current one is still here"
      (Some other_did, [other_did])
  in
  create_again db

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

(* the server can also go back to an older version for a while, which leaves out what
   it doesn't know *)
let test_unknown_fields () =
  let session =
    {|{"current_did":"a","logged_in_dids":["a"],"created_at":[1],"new":1}|}
    |> Yojson.Safe.from_string |> Session.data_of_yojson |> Result.get_ok
  in
  check (list int) "known" [1] session.created_at ;
  check (list string) "and unknown fields" ["a"] session.logged_in_dids

let get_status response = Dream.status_to_int (Dream.status response)

let status_and_location response =
  ( get_status response
  , Option.value ~default:"" (Dream.header response "Location") )

let forms =
  let open Api.Account_ in
  [ ("account form", Index.post_handler)
  ; ("security form", Security.Index.post_handler)
  ; ("permissions form", Permissions.post_handler)
  ; ("identity form", Identity.post_handler) ]

(* what the scripts of the security page ask for, with what they send *)
let scripts =
  let open Api.Account_ in
  let open Security in
  [ ("passkeys", `GET, Passkeys.list_handler, "")
  ; ("new passkey", `GET, Passkeys.register_options_handler, "")
  ; ( "add passkey"
    , `POST
    , Passkeys.register_verify_handler
    , {|{"challenge":"","response":"","name":""}|} )
  ; ("rename passkey", `POST, Passkeys.rename_handler, {|{"name":"a"}|})
  ; ("delete passkey", `DELETE, Passkeys.delete_handler, "")
  ; ("backup codes", `GET, Security_backup_codes.count_handler, "")
  ; ("new backup codes", `POST, Security_backup_codes.regenerate_handler, "")
  ; ("new code", `GET, Security_totp.setup_handler, "")
  ; ("add code", `POST, Security_totp.verify_handler, {|{"code":"000000"}|})
  ; ("delete code", `POST, Security_totp.disable_handler, "")
  ; ("keys", `GET, Security_keys.list_handler, "")
  ; ("new key", `POST, Security_keys.setup_handler, {|{"name":"a"}|})
  ; ("add key", `POST, Security_keys.verify_handler, {|{"code":"000000"}|})
  ; ( "resync key"
    , `POST
    , Security_keys.resync_handler
    , {|{"code1":"000000","code2":"000000"}|} )
  ; ("delete key", `DELETE, Security_keys.delete_handler, "") ]

(* the page that a script is on is for this account *)
let run_script ?page_did ?meanwhile db (_, method_, handler, body) browser =
  let target =
    "/7"
    ^ Option.fold ~none:""
        ~some:(fun did -> "?did=" ^ Uri.pct_encode did)
        page_did
  in
  visit db browser ~method_ ~target ~content_type:"application/json" ~body
    ?meanwhile (fun {req; db} ->
      Dream.router
        [Dream.any "/:id" (fun req -> handler ({req; db} : Xrpc.init))]
        req )

let test_pages db =
  let browser = new_browser () in
  let%lwt () = sign_in db browser did in
  let%lwt () = Data_store.delete_actor did db in
  let open Api.Account_ in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, method_, handler) ->
        let%lwt response = visit db (copy browser) ~method_ handler in
        check (pair int string) name
          (if name = "identity form" then (401, "") else (303, "/account/login"))
          (status_and_location response) ;
        Lwt.return_unit )
      ( [ ("account", `GET, Index.get_handler)
        ; ("security", `GET, Security.Index.get_handler)
        ; ("permissions", `GET, Permissions.get_handler)
        ; ("identity", `GET, Identity.get_handler) ]
      @ List.map (fun (name, handler) -> (name, `POST, handler)) forms )
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun ((name, _, _, _) as script) ->
        let%lwt response = run_script db script (copy browser) ~page_did:did in
        check int name 401 (get_status response) ;
        Lwt.return_unit )
      scripts
  in
  let%lwt response =
    visit db (copy browser) ~method_:`POST Api.Repo.ImportRepo.handler
  in
  check int "import" 401 (get_status response) ;
  (* the button to switch accounts on a page that was open *)
  let%lwt response =
    visit db (copy browser) ~method_:`POST
      ~fields:[("did", did)]
      Login.switch_account_handler
  in
  check int "switch account" 400 (get_status response) ;
  Lwt.return_unit

(* the token in a page's forms *)
let get_form_token db browser =
  let token = ref "" in
  let%lwt _ =
    visit db browser (fun {req; _} ->
        token := Dream.csrf_token req ;
        Dream.empty `OK )
  in
  Lwt.return !token

let is_deactivated db did =
  Data_store.get_actor_by_identifier did db
  |> Lwt.map (fun actor -> (Option.get actor).Data_store.Types.deactivated_at)
  |> Lwt.map Option.is_some

let check_shows_error name response =
  let%lwt body = Dream.body response in
  check bool (name ^ " says why") true
    (Util.str_contains ~affix:Session.wrong_page_error body) ;
  Lwt.return_unit

(* pages that are still open while the browser goes on with another account, because
   theirs is gone or someone switched in another tab *)
let test_pages_of_other_accounts db =
  let browser = new_browser () in
  let%lwt () = sign_in db browser other_did in
  let%lwt () = sign_in db browser did in
  let%lwt token = get_form_token db browser in
  let switched = copy browser in
  let%lwt () = sign_in db switched other_did in
  let send browser ?page_did ?(fields = []) handler =
    let page_did =
      Option.fold ~none:[] ~some:(fun did -> [("did", did)]) page_did
    in
    visit db browser ~method_:`POST handler
      ~fields:((("dream.csrf", token) :: page_did) @ fields)
  in
  let check_refused name browser =
    Lwt_list.iter_s
      (fun (page, page_did) ->
        let name = name ^ ", " ^ page ^ ": " in
        let%lwt () =
          Lwt_list.iter_s
            (fun (form, handler) ->
              let%lwt response =
                send (copy browser) handler ?page_did
                  ~fields:
                    [("action", "deactivate"); ("action", "enable_email_2fa")]
              in
              check (pair int string) (name ^ form)
                ( match form with
                | "security form" ->
                    (303, "/account/security?wrong_page=1")
                | "permissions form" ->
                    (303, "/account/permissions?wrong_page=1")
                | _ ->
                    (409, "") )
                (status_and_location response) ;
              if form = "account form" then
                check_shows_error (name ^ form) response
              else Lwt.return_unit )
            forms
        in
        Lwt_list.iter_s
          (fun ((script, _, _, _) as request) ->
            let%lwt response = run_script db request (copy browser) ?page_did in
            check int (name ^ script) 401 (get_status response) ;
            Lwt.return_unit )
          scripts )
      [("page of the first", Some did); ("older page", None)]
  in
  let%lwt () = check_refused "switched" switched in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, handler) ->
        let%lwt response =
          visit db switched ~target:"/account?wrong_page=1" handler
        in
        check_shows_error name response )
      Api.Account_.
        [ ("account", Index.get_handler)
        ; ("security", Security.Index.get_handler)
        ; ("permissions", Permissions.get_handler) ]
  in
  let%lwt () = Data_store.delete_actor did db in
  let%lwt () = check_refused "deleted" browser in
  let%lwt () = check_accounts db browser "page" (Some other_did, [other_did]) in
  let%lwt () = check_refused "deleted, after another page" browser in
  let%lwt result = is_deactivated db other_did in
  check bool "nothing has changed" false result ;
  let%lwt result = Two_factor.is_2fa_enabled ~did:other_did db in
  check bool "here either" false result ;
  (* and with a page of its own *)
  let%lwt () =
    Lwt_list.iter_s
      (fun ((name, _, _, _) as script) ->
        let%lwt response = run_script db script browser ~page_did:other_did in
        let status = get_status response in
        check bool name true (status <> 401 && status < 500) ;
        Lwt.return_unit )
      scripts
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, action, expected) ->
        let%lwt response =
          send browser (List.assoc name forms) ~page_did:other_did
            ~fields:[("action", action)]
        in
        check (pair int string) name expected (status_and_location response) ;
        Lwt.return_unit )
      [ ("permissions form", "", (303, "/account/permissions"))
      ; ("identity form", "", (400, ""))
      ; ( "security form"
        , "enable_email_2fa"
        , (303, "/account/security?success=Email+2FA+enabled%21") )
      ; ("account form", "deactivate", (303, "/account/login")) ]
  in
  let%lwt result = is_deactivated db other_did in
  check bool "deactivated" true result ;
  Lwt.return_unit

(* signs out only of the account that's deleted *)
let test_deleting_on_the_page db =
  let browser = new_browser () in
  let%lwt () = sign_in db browser other_did in
  let%lwt () = sign_in db browser did in
  let%lwt form_token = get_form_token db browser in
  let%lwt code =
    Auth_code.create ~purpose:Delete_account ~did ~ttl_ms:Util.Time.hour db
  in
  let delete browser token =
    visit db browser ~method_:`POST Api.Account_.Index.post_handler
      ~fields:
        [ ("dream.csrf", form_token)
        ; ("did", did)
        ; ("action", "confirm_delete")
        ; ("token", token) ]
  in
  let%lwt _ = delete browser "wrong" in
  let%lwt () =
    check_accounts db browser "wrong code" (Some did, [did; other_did])
  in
  let%lwt response = delete browser code in
  check (pair int string) "deleted" (303, "/account/login")
    (status_and_location response) ;
  check_accounts db browser "the other one" (Some other_did, [other_did])

(* requests that started before an account was deleted, and end after it came back *)
let test_late_requests db =
  let browser = new_browser () in
  let%lwt () = sign_in db browser did in
  let%lwt token = get_form_token db browser in
  let send name request expected =
    let is_late = ref false in
    let meanwhile () =
      let%lwt () = Data_store.delete_actor did db in
      let%lwt () = create_again db in
      is_late := true ;
      Lwt.return_unit
    in
    let browser = copy browser in
    let%lwt () = sign_in db browser did in
    let%lwt response = request browser ~meanwhile in
    check bool (name ^ " was late") true !is_late ;
    check (pair int string) name expected (status_and_location response) ;
    Lwt.return_unit
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, handler) ->
        send name
          (fun browser ~meanwhile ->
            visit db browser ~method_:`POST handler ~meanwhile
              ~fields:[("dream.csrf", token); ("did", did)] )
          (if name = "identity form" then (401, "") else (303, "/account/login")) )
      forms
  in
  Lwt_list.iter_s
    (fun ((name, _, _, body) as script) ->
      if body = "" then Lwt.return_unit
      else
        send name
          (fun browser ~meanwhile ->
            run_script db script browser ~page_did:did ~meanwhile )
          (401, "") )
    scripts

(* the same for apps. a body can take as long as it wants to arrive *)
let test_late_api_requests db =
  let service = "did:web:service.invalid" in
  Ttl_cache.String_cache.set Id_resolver.Did.cache service
    ( Id_resolver.Did.Document.of_yojson
        (`Assoc
           [ ("id", `String service)
           ; ( "service"
             , `List
                 [ `Assoc
                     [ ("id", `String "#service")
                     ; ("type", `String "Service")
                     ; ("serviceEndpoint", `String "https://service.invalid") ]
                 ] ) ] )
    |> Result.get_ok ) ;
  let send ~token ?(headers = []) ~meanwhile (nsid, content_type, body, handler)
      =
    let req =
      Dream.request ~method_:`POST ~target:("/xrpc/" ^ nsid)
        ~headers:
          ( [ ("Authorization", "Bearer " ^ token)
            ; ("Content-Type", content_type) ]
          @ headers )
        ""
    in
    set_late_body req body meanwhile ;
    let%lwt response = handler ({req; db} : Xrpc.init) in
    read response
  in
  let json = "application/json" in
  let requests =
    [ ( "app.bsky.actor.putPreferences"
      , json
      , {|{"preferences": []}|}
      , Api.Proxy.AppBskyActorPutPreferences.handler )
    ; ( "com.atproto.repo.uploadBlob"
      , "text/plain"
      , "a file"
      , Api.Repo.UploadBlob.handler )
    ; ( "com.atproto.server.createInviteCode"
      , json
      , {|{"useCount": 1}|}
      , Xrpc.handler ~auth:Authorization (fun {req; _} ->
            let%lwt _ = Xrpc.parse_body req Result.ok in
            Dream.empty `OK ) ) ]
  in
  let passed_on =
    ( "com.example.call"
    , json
    , "{}"
    , fun ({req; db} : Xrpc.init) -> Xrpc.service_proxy_handler db req )
  in
  let headers = [("atproto-proxy", service ^ "#service")] in
  let token () = fst (Jwt.generate_jwt did) in
  let name (nsid, _, _, _) = nsid in
  let nothing () = Lwt.return_unit in
  let%lwt () =
    Lwt_list.iter_s
      (fun request ->
        let%lwt result = send ~token:(token ()) request ~meanwhile:nothing in
        check answer (name request) (200, "") result ;
        Lwt.return_unit )
      requests
  in
  (* the service isn't there, but was asked *)
  let%lwt result =
    send ~token:(token ()) ~headers passed_on ~meanwhile:nothing
  in
  check bool "passed on" true (result <> expired) ;
  let check_refused what what_happens =
    Lwt_list.iter_s
      (fun (request, headers) ->
        let token = token () in
        let%lwt works = get_session db token in
        check answer "signed in" (200, "") works ;
        let%lwt result = send ~token ~headers request ~meanwhile:what_happens in
        check answer (what ^ ": " ^ name request) expired result ;
        Lwt.return_unit )
      ((passed_on, headers) :: List.map (fun request -> (request, [])) requests)
  in
  let%lwt () =
    check_refused "created again" (fun () ->
        let%lwt () = Data_store.delete_actor did db in
        create_again db )
  in
  let%lwt () =
    check_refused "signed out everywhere" (fun () ->
        Data_store.end_sessions ~did db )
  in
  let%lwt () =
    let request = List.hd requests in
    let%lwt result =
      send ~token:(token ()) request ~meanwhile:(fun () ->
          Data_store.delete_actor did db )
    in
    check answer "deleted" expired result ;
    create_again db
  in
  (* from the website *)
  let%lwt () =
    let browser = new_browser () in
    let%lwt () = sign_in db browser did in
    let%lwt response =
      visit db browser ~method_:`POST ~content_type:json ~body:"{}"
        ~meanwhile:(fun () -> Data_store.end_sessions ~did db)
        (Xrpc.handler ~auth:Session (fun {req; _} ->
             let%lwt _ = Xrpc.parse_body req Result.ok in
             Dream.empty `OK ) )
    in
    let%lwt result = read response in
    check answer "from the website" expired result ;
    Lwt.return_unit
  in
  (* nothing of it was saved *)
  let%lwt us = User_store.connect did in
  let%lwt blobs = User_store.count_blobs us in
  check int "only the first file" 1 blobs ;
  Lwt.return_unit

(* an account that's deleted while someone is signing in *)
let test_deleted_during_sign_in db =
  let%lwt () = Data_store.delete_actor did db in
  let browser = new_browser () in
  let%lwt () = sign_in db browser did in
  let%lwt () = check_accounts db browser "nobody" (None, []) in
  let%lwt () = sign_in db browser other_did in
  let%lwt () = sign_in db browser did in
  check_accounts db browser "the one that's here" (Some other_did, [other_did])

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

let test_database db =
  let%lwt () = add_sessions db did in
  let%lwt () = add_sessions db other_did in
  let%lwt result = get_counts db did in
  check counts "before" [1; 1; 1; 1] result ;
  let%lwt () = Data_store.delete_actor did db in
  let%lwt result = get_counts db did in
  check counts "deleted" [0; 0; 0; 0] result ;
  (* requests that were still going on *)
  let%lwt () = add_sessions db did ~name:"2" in
  let%lwt () = create_again db in
  let%lwt result = get_counts db did in
  check counts "created again" [0; 0; 0; 0] result ;
  let%lwt () = add_sessions db did ~name:"3" in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt result = get_counts db did in
  check counts "deactivated and activated" [1; 1; 1; 1] result ;
  let%lwt result = get_counts db other_did in
  check counts "another account" [1; 1; 1; 1] result ;
  Lwt.return_unit

(* a database from before this migration *)
let test_migration () =
  let path = Filename.temp_file "pegasus-sessions-test" ".db" in
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     let%lwt () = Migrations.run_migrations Data_store db in
     (* like it was before *)
     let%lwt () =
       execute db
         {|DROP TRIGGER delete_sessions;
           DROP TRIGGER delete_earlier_sessions;
           ALTER TABLE actors DROP COLUMN has_older_cookies;
           DELETE FROM schema_migrations WHERE name = 'account_sessions';|}
     in
     let created_at = Util.Time.now_ms () - Util.Time.day in
     let add_account ?(created_at = created_at) did =
       execute db
         (Printf.sprintf
            {|INSERT INTO actors
                (did, handle, email, password_hash, signing_key, preferences, created_at)
              VALUES ('%s', '%s.invalid', '%s@example.invalid', '', '', '[]', %d)|}
            did did did created_at )
     in
     let%lwt () = add_account "old" in
     let%lwt () = add_account "returned" in
     (* the clock was wrong when it was created *)
     let%lwt () =
       add_account "future" ~created_at:(created_at + (2 * Util.Time.day))
     in
     let%lwt () = add_sessions db "old" ~created_at in
     let%lwt () =
       add_sessions db "old" ~created_at:(created_at + 1) ~name:"2"
     in
     let%lwt () = add_sessions db "returned" ~created_at:(created_at - 1) in
     let%lwt () = add_sessions db "deleted" ~created_at in
     let%lwt () = add_sessions db "future" ~created_at in
     let%lwt () = Migrations.run_migrations Data_store db in
     let count did = get_counts db did |> Lwt.map List.hd in
     let%lwt result = count "old" in
     check int "sessions that go on" 2 result ;
     let%lwt result = count "returned" in
     check int "from before the account was created" 0 result ;
     let%lwt result = count "deleted" in
     check int "of a deleted account" 0 result ;
     let%lwt result = count "future" in
     check int "from before a wrong clock was set" 1 result ;
     let%lwt () = create_account db in
     (* the server went back to an older version for a while *)
     let%lwt () = add_account "new" in
     let%lwt result =
       Data_store.get_creations ["old"; did; "nobody"; "new"] db
     in
     check
       (list (pair string bool))
       "accounts that can have older cookies"
       [(did, false); ("new", true); ("old", true)]
       ( List.map (fun (did, (_, has_older)) -> (did, has_older)) result
       |> List.sort compare ) ;
     let%lwt result = Data_store.get_creations [] db in
     check int "no accounts" 0 (List.length result) ;
     let%lwt () = Caqti_lwt_unix.Pool.drain db in
     List.iter
       (fun suffix -> try Sys.remove (path ^ suffix) with Sys_error _ -> ())
       [""; "-wal"; "-shm"] ;
     Lwt.return_unit )

(* a database from before accounts could sign everyone out *)
let test_migration_of_moves () =
  let path = Filename.temp_file "pegasus-sessions-test" ".db" in
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     let%lwt () = Migrations.run_migrations Data_store db in
     let%lwt () = create_account db in
     let%lwt () = add_sessions db did in
     let%lwt () = add_sessions db other_did in
     let%lwt () =
       execute db
         {|DROP TRIGGER end_sessions;
           ALTER TABLE actors DROP COLUMN identity_confirmed;
           DELETE FROM schema_migrations WHERE name = 'continued_moves';|}
     in
     let%lwt () = Migrations.run_migrations Data_store db in
     let%lwt is_confirmed = Data_store.is_identity_confirmed ~did db in
     check bool "can have been used" true is_confirmed ;
     let%lwt result = get_counts db did in
     check counts "nobody is signed out" [1; 1; 1; 1] result ;
     let%lwt () = Data_store.end_sessions ~did db in
     let%lwt result = get_counts db did in
     check counts "until now" [0; 0; 0; 0] result ;
     let%lwt result = get_counts db other_did in
     check counts "not from other accounts" [1; 1; 1; 1] result ;
     let%lwt () = Caqti_lwt_unix.Pool.drain db in
     List.iter
       (fun suffix -> try Sys.remove (path ^ suffix) with Sys_error _ -> ())
       [""; "-wal"; "-shm"] ;
     Lwt.return_unit )

let () =
  Mirage_crypto_rng_unix.use_default () ;
  let case name f = test_case name `Quick (with_db f) in
  run "account sessions"
    [ ( "tokens"
      , [ case "deleted account" test_tokens
        ; case "clock" test_tokens_after_clock_change
        ; case "optional" test_optional_token ] )
    ; ( "website"
      , [ case "deleted account" (with_and_without_memory test_cookie)
        ; case "signing in again" test_signing_in_again
        ; case "several accounts" (with_and_without_memory test_other_accounts)
        ; case "older cookie" (with_and_without_memory test_older_cookie)
        ; case "ending sessions" (with_and_without_memory test_ending_sessions)
        ; test_case "other versions" `Quick test_unknown_fields
        ; case "pages" test_pages
        ; case "pages of other accounts" test_pages_of_other_accounts
        ; case "deleting on the page" test_deleting_on_the_page
        ; case "late requests" test_late_requests
        ; case "late requests of apps" test_late_api_requests
        ; case "deleted while signing in" test_deleted_during_sign_in ] )
    ; ( "database"
      , [ case "deleted account" test_database
        ; test_case "migration" `Quick test_migration
        ; test_case "migration of moves" `Quick test_migration_of_moves ] ) ]
