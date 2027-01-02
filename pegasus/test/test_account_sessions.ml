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

let incorrect = page_message "error" "Incorrect current password."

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

(* only one of two can be right about the current password *)
let test_passwords_at_once db =
  let sign_in () =
    let browser = new_browser () in
    let%lwt () = sign_in db browser did in
    let%lwt token = get_form_token db browser in
    Lwt.return (browser, token)
  in
  let%lwt first, first_token = sign_in () in
  let%lwt second, second_token = sign_in () in
  let%lwt results =
    Lwt.both
      (send_password db ~token:first_token first "the first one")
      (send_password db ~token:second_token second "the second one")
  in
  let winner, loser, password, other_result =
    if fst results = changed then (first, second, "the first one", snd results)
    else (second, first, "the second one", fst results)
  in
  (* it depends on how far the other one was *)
  check bool "only one" true
    (List.mem other_result [incorrect; (303, "/account/login")]) ;
  let%lwt result = can_log_in db password in
  check bool "has the password" true result ;
  let%lwt () = check_accounts db winner "stays" (Some did, [did]) in
  let%lwt () = check_accounts db loser "is signed out" (None, []) in
  let%lwt {password_hash= current_hash; _} = get_actor db in
  let%lwt results =
    Lwt_list.map_p
      (fun password ->
        Data_store.change_password ~did ~current_hash ~password db )
      ["the third one"; "the fourth one"]
  in
  check (list bool) "both were right at first" [true; false]
    (List.map Option.is_some results) ;
  let%lwt result = can_log_in db "the third one" in
  check bool "the one that worked" true result ;
  let%lwt {sessions_since; _} = get_actor db in
  check (option int) "what new sign-ins need" (Some sessions_since)
    (List.hd results) ;
  Lwt.return_unit

(* what was started with the old password can't be finished *)
let test_unfinished_sign_ins db =
  let browser = new_browser () in
  let%lwt csrf_token = get_form_token db browser in
  let%lwt pending = Two_factor.create_pending_session ~did db in
  let%lwt actor = get_actor db in
  let%lwt () = add_sessions db did in
  let%lwt () = add_sessions db other_did in
  let use_code did =
    let now = Util.Time.now_ms () in
    Oauth.Queries.insert_oauth_token_for_code db ~code:did
      { session_id= did ^ "new"
      ; refresh_token= did ^ "new"
      ; client_id= "client"
      ; did
      ; dpop_jkt= "jkt"
      ; client_auth= None
      ; scope= "atproto"
      ; created_at= now
      ; last_refreshed_at= now
      ; session_expires_at= now + Util.Time.hour
      ; expires_at= now + Util.Time.hour
      ; last_ip= ""
      ; last_user_agent= None }
  in
  let%lwt () = Data_store.update_password ~did ~password:"a new password" db in
  let%lwt response =
    visit db browser ~method_:`POST Api.Account_.Login.post_handler
      ~fields:
        [ ("dream.csrf", csrf_token)
        ; ("pending_2fa_token", pending)
        ; ("two_fa_code", "000000") ]
  in
  check int "second factor" 401 (get_status response) ;
  let%lwt result =
    Two_factor.delete_pending_session ~session_token:pending db
  in
  check bool "nothing is pending" false result ;
  let%lwt result = Auth.is_up_to_date actor db in
  check bool "was looked up before" false result ;
  let%lwt _ =
    visit db browser ~method_:`POST (fun {req; _} ->
        let%lwt () = Session.log_in_did req did ~since:actor.sessions_since in
        Dream.empty `OK )
  in
  let%lwt () = check_accounts db browser "too late" (None, []) in
  let%lwt result = use_code did in
  check bool "an app's code" false result ;
  let%lwt result = use_code other_did in
  check bool "for another account" true result ;
  let%lwt result = get_counts db did in
  check counts "nothing is saved" [0; 0; 0; 0] result ;
  let%lwt result = get_counts db other_did in
  check counts "but it is there" [2; 1; 1; 1] result ;
  Lwt.return_unit

(* like [did], with its password *)
let copy_account ~did:copy ~password_hash db =
  execute db
    (Printf.sprintf
       {|CREATE TABLE copied AS SELECT * FROM actors WHERE did = '%s';
         UPDATE copied SET id = NULL, did = '%s', handle = '%s', email = '%s',
           password_hash = '%s';
         INSERT INTO actors SELECT * FROM copied;
         DROP TABLE copied|}
       did copy
       (List.nth (String.split_on_char ':' copy) 2 ^ ".invalid")
       (List.nth (String.split_on_char ':' copy) 2 ^ "@example.invalid")
       password_hash )

(* what an app wants, shown to the owner of the account *)
let add_app_request ~did db id =
  let now = Util.Time.now_ms () in
  let expires_at = now + Util.Time.hour in
  let%lwt () =
    Oauth.Queries.insert_par_request db
      { request_id= id
      ; client_id= "client"
      ; request_data=
          Yojson.Safe.to_string
            (`Assoc
               (List.map
                  (fun (key, value) -> (key, `String value))
                  [ ("client_id", "client")
                  ; ("response_type", "code")
                  ; ("redirect_uri", "https://client.invalid/callback")
                  ; ("scope", "atproto")
                  ; ("state", "test")
                  ; ("code_challenge", "")
                  ; ("code_challenge_method", "S256") ] ) )
      ; dpop_jkt= None
      ; client_auth= None
      ; expires_at
      ; created_at= now }
  in
  Oauth.Queries.insert_auth_code db
    { code= id
    ; request_id= id
    ; authorized_by= None
    ; authorized_at= None
    ; authorized_ip= None
    ; authorized_user_agent= None
    ; scope= Some "atproto"
    ; shown_to= Some did
    ; expires_at
    ; used= false }

(* a new password at every point of requests that someone started with the old one, or
   while they were still signed in. in the end they aren't signed in *)
let test_new_password_meanwhile db =
  let hash password = Bcrypt.(hash ~count:4 password |> string_of_hash) in
  let password_hash = hash "test-only" in
  let count = ref 0 in
  let create_account ?secret () =
    incr count ;
    let did = Printf.sprintf "did:plc:meanwhile%d" !count in
    let%lwt () = copy_account ~did ~password_hash db in
    let%lwt () =
      match secret with
      | Some secret ->
          let%lwt () = Totp.create_secret ~did ~secret db in
          Totp.verify_and_enable ~did ~code:(Totp.generate_code ~secret) db
          |> Lwt.map Result.get_ok
      | None ->
          Lwt.return_unit
    in
    Lwt.return did
  in
  (* returns what's left to do after the change *)
  let try_ ?secret name ~prepare ~check:check_result =
    let dids = Hashtbl.create 10 in
    let%lwt requests =
      Meanwhile.start_all !db_path ~prepare:(fun uses ->
          let%lwt did = create_account ?secret () in
          Hashtbl.replace dids uses did ;
          prepare did )
    in
    check bool (name ^ " was stopped") true (List.length requests > 3) ;
    let finish ({uses; is_answered; go_on} : _ Meanwhile.stopped) =
      let did = Hashtbl.find dids uses in
      let name = Printf.sprintf "%s, %d" name uses in
      let%lwt result = go_on () in
      if is_answered then check bool (name ^ " works") true (result <> None) ;
      let%lwt () =
        match result with
        | Some result ->
            check_result name result
        | None ->
            Lwt.return_unit
      in
      let%lwt result = get_counts db did in
      check counts (name ^ ": nothing is left") [0; 0; 0; 0] result ;
      Lwt.return_unit
    in
    Lwt.return (fun () -> Lwt_list.iter_s finish requests)
  in
  let post ?token ?(body = "") handler db =
    let headers =
      ("Content-Type", "application/json")
      :: Option.fold token ~none:[] ~some:(fun token ->
          [("Authorization", "Bearer " ^ token)] )
    in
    let%lwt response =
      handler ({req= Dream.request ~method_:`POST ~headers body; db} : Xrpc.init)
    in
    let%lwt body = Dream.body response in
    Lwt.return
      ( match get_status response with
      | 200 ->
          Some
            Yojson.Safe.(
              from_string body |> Util.member "accessJwt" |> Util.to_string )
      | _ ->
          None )
  in
  let check_token name token =
    let%lwt result = get_session db token in
    check answer (name ^ ": token") expired result ;
    Lwt.return_unit
  in
  let check_browser name browser =
    check_accounts db browser (name ^ ": browser") (None, [])
  in
  let create_session ?code did =
    let fields =
      [("identifier", `String did); ("password", `String "test-only")]
      @ Option.fold code ~none:[] ~some:(fun code ->
          [("authFactorToken", `String code)] )
    in
    post Api.Server.CreateSession.handler
      ~body:(Yojson.Safe.to_string (`Assoc fields))
  in
  let log_in fields =
    let browser = new_browser () in
    let%lwt token = get_form_token db browser in
    Lwt.return (fun db ->
        let%lwt response =
          visit db browser ~method_:`POST Api.Account_.Login.post_handler
            ~fields:(("dream.csrf", token) :: fields)
        in
        Lwt.return
          ( if List.mem (get_status response) [200; 303] then Some browser
            else None ) )
  in
  let allow_app did =
    let browser = new_browser () in
    let%lwt () = sign_in db browser did in
    let%lwt token = get_form_token db browser in
    let%lwt () = add_app_request ~did db did in
    Lwt.return (fun db ->
        let%lwt response =
          visit db browser ~method_:`POST Api.Oauth_.Authorize.post_handler
            ~fields:
              [ ("dream.csrf", token)
              ; ("action", "allow")
              ; ("code", did)
              ; ("request_uri", Oauth.Constants.request_uri_prefix ^ did)
              ; ("did", did) ]
        in
        let is_allowed =
          Dream.header response "Location"
          |> Option.fold ~none:false
               ~some:(String.starts_with ~prefix:"https://client.invalid/")
        in
        Lwt.return (if is_allowed then Some () else None) )
  in
  let secret = Totp.generate_secret () in
  let%lwt finish =
    Lwt_list.map_s
      (fun start -> start ())
      [ (fun () ->
          try_ "password session" ~check:check_token ~prepare:(fun did ->
              Lwt.return (create_session did) ) )
      ; (fun () ->
          try_ "password session with a code" ~secret ~check:check_token
            ~prepare:(fun did ->
              Lwt.return (create_session did ~code:(Totp.generate_code ~secret)) ) )
      ; (fun () ->
          try_ "refreshing" ~check:check_token ~prepare:(fun did ->
              let _, token = Jwt.generate_jwt did in
              Lwt.return (post ~token Api.Server.RefreshSession.handler) ) )
      ; (fun () ->
          try_ "website" ~check:check_browser ~prepare:(fun did ->
              log_in [("identifier", did); ("password", "test-only")] ) )
      ; (fun () ->
          try_ "website, first step" ~secret ~check:check_browser
            ~prepare:(fun did ->
              log_in [("identifier", did); ("password", "test-only")] ) )
      ; (fun () ->
          try_ "website, second step" ~secret ~check:check_browser
            ~prepare:(fun did ->
              let%lwt token = Two_factor.create_pending_session ~did db in
              log_in
                [ ("pending_2fa_token", token)
                ; ("two_fa_code", Totp.generate_code ~secret) ] ) )
      ; (fun () ->
          try_ "allowing an app" ~prepare:allow_app ~check:(fun _ () ->
              Lwt.return_unit ) ) ]
  in
  (* what they get from now on would work, if they weren't stopped from getting it *)
  let%lwt since = Meanwhile.wait_for_second () in
  let%lwt () =
    execute db
      (Printf.sprintf
         "UPDATE actors SET password_hash = '%s', signed_out_at = %d"
         (hash "a new password") since )
  in
  Lwt_list.iter_s (fun finish -> finish ()) finish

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
       Data_store.get_session_starts ["old"; did; "nobody"; "new"] db
     in
     check
       (list (pair string bool))
       "accounts that can have older cookies"
       [(did, false); ("new", true); ("old", true)]
       ( List.map (fun (did, (_, has_older)) -> (did, has_older)) result
       |> List.sort compare ) ;
     let%lwt result = Data_store.get_session_starts [] db in
     check int "no accounts" 0 (List.length result) ;
     let%lwt () = Util.Sqlite.close db in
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
        ; case "clock" test_tokens_after_clock_change ] )
    ; ( "website"
      , [ case "deleted account" (with_and_without_memory test_cookie)
        ; case "older cookie" (with_and_without_memory test_older_cookie)
        ; case "ending sessions" (with_and_without_memory test_ending_sessions)
        ; case "pages of other accounts" test_pages_of_other_accounts
        ; case "deleting on the page" test_deleting_on_the_page
        ; case "late requests of apps" test_late_api_requests ] )
    ; ( "new password"
      , [ case "on the page" (test_password_on_the_page ~forget:ignore)
        ; case "with a code" test_password_reset
        ; case "refused" test_refused_passwords
        ; case "two at once" test_passwords_at_once
        ; case "unfinished sign-ins" test_unfinished_sign_ins
        ; case "at every step of a request" test_new_password_meanwhile ] )
    ; ("database", [test_case "migration" `Quick test_migration]) ]
