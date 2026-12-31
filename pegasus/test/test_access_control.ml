open Alcotest
open Pegasus

let did = "did:plc:accesscontroltest"

let public_multikey =
  let did_key = Kleidos.K256.pubkey_to_did_key (fst Env.jwt_pubkey) in
  String.sub did_key 8 (String.length did_key - 8)

let jwk =
  let raw = Kleidos.K256.normalize_pubkey_to_raw (fst Env.jwt_pubkey) in
  Oauth.Dpop.
    { crv= "secp256k1"
    ; kty= "EC"
    ; x= Jwt.b64_encode (Bytes.sub_string raw 0 32)
    ; y= Jwt.b64_encode (Bytes.sub_string raw 32 32) }

(* a did document in the resolver's cache, so nothing is fetched *)
let cache_did ?(service_id = "#test_service") ?service_endpoint did =
  let service =
    match service_endpoint with
    | None ->
        []
    | Some endpoint ->
        [ `Assoc
            [ ("id", `String service_id)
            ; ("type", `String "TestService")
            ; ("serviceEndpoint", `String endpoint) ] ]
  in
  `Assoc
    [ ("id", `String did)
    ; ( "verificationMethod"
      , `List
          [ `Assoc
              [ ("id", `String (did ^ "#atproto"))
              ; ("type", `String "Multikey")
              ; ("controller", `String did)
              ; ("publicKeyMultibase", `String public_multikey) ] ] )
    ; ("service", `List service) ]
  |> Id_resolver.Did.Document.of_yojson |> Result.get_ok
  |> Ttl_cache.String_cache.set Id_resolver.Did.cache did

let with_db f () =
  let path = Filename.temp_file "pegasus-access-test" ".db" in
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     Lwt.finalize
       (fun () ->
         let%lwt () = Migrations.run_migrations Data_store db in
         let%lwt () =
           Data_store.create_actor db ~did ~handle:"access-test.invalid"
             ~email:"test@example.invalid" ~password:"test-only"
             ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
             ~kem_key:
               Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
         in
         cache_did did ;
         Data_store.pool := Some db ;
         f db )
       (fun () ->
         Data_store.pool := None ;
         let%lwt () = Util.Sqlite.close db in
         List.iter
           (fun suffix ->
             try Sys.remove (path ^ suffix) with Sys_error _ -> () )
           [""; "-wal"; "-shm"] ;
         Lwt.return_unit ) )

type auth = App of string | Bearer of string

let auth_headers auth ~method_ ~target =
  match auth with
  | Bearer token ->
      [("Authorization", "Bearer " ^ token)]
  | App scope ->
      let now = Util.Time.now_s () in
      let token =
        Jwt.sign_jwt ~typ:"at+jwt" ~signing_key:Env.jwt_key
          (`Assoc
             [ ("sub", `String did)
             ; ("iat", `Int now)
             ; ("exp", `Int (now + 60))
             ; ("scope", `String scope)
             ; ( "cnf"
               , `Assoc
                   [("jkt", `String (Oauth.Dpop.compute_jwk_thumbprint jwk))] )
             ] )
      in
      let encode json = Jwt.b64_encode (Yojson.Safe.to_string json) in
      let input =
        encode
          (`Assoc
             [ ("typ", `String "dpop+jwt")
             ; ("alg", `String "ES256K")
             ; ("jwk", Oauth.Dpop.ec_jwk_to_yojson jwk) ] )
        ^ "."
        ^ encode
            (`Assoc
               [ ("jti", `String (Oauth.Token.next_token_id "proof-"))
               ; ("htm", `String (Dream.method_to_string method_))
               ; ( "htu"
                 , `String
                     ( Env.host_endpoint
                     ^ List.hd (String.split_on_char '?' target) ) )
               ; ("iat", `Int now)
               ; ("nonce", `String (Oauth.Dpop.next_nonce ()))
               ; ( "ath"
                 , `String
                     Digestif.SHA256.(
                       digest_string token |> to_raw_string |> Jwt.b64_encode )
                 ) ] )
      in
      let signature =
        Kleidos.sign ~privkey:Env.jwt_key ~msg:(Bytes.of_string input)
      in
      [ ("Authorization", "DPoP " ^ token)
      ; ("DPoP", input ^ "." ^ Jwt.b64_encode (Bytes.to_string signature)) ]

let call db ?(headers = []) ?(body = "") auth method_ path handler =
  let target = "/xrpc/" ^ path in
  let req =
    Dream.request ~method_ ~target
      ~headers:(headers @ auth_headers auth ~method_ ~target)
      body
  in
  let%lwt response = handler ({req; db} : Xrpc.init) in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), body)

let service_token lxm =
  Jwt.generate_service_jwt ~did ~aud:Env.did ~lxm ~signing_key:Env.jwt_key

let is_active db =
  let%lwt actor = Data_store.get_actor_by_identifier did db in
  Lwt.return ((Option.get actor).deactivated_at = None)

let deactivate db auth =
  call db auth `POST "com.atproto.server.deactivateAccount" ~body:"{}"
    ~headers:[("Content-Type", "application/json")]
    Api.Server.DeactivateAccount.handler

let import ?(body = "not a car") db auth =
  call db auth `POST "com.atproto.repo.importRepo" ~body
    Api.Repo.ImportRepo.handler

let upload ?(body = "blob") ?(mimetype = Some "text/plain") db auth =
  call db auth `POST "com.atproto.repo.uploadBlob" ~body
    ~headers:
      (List.map
         (fun mimetype -> ("Content-Type", mimetype))
         (Option.to_list mimetype) )
    Api.Repo.UploadBlob.handler

let get_service_auth db auth query =
  call db auth `GET
    ("com.atproto.server.getServiceAuth?aud=" ^ Env.did ^ query)
    Api.Server.GetServiceAuth.handler

let proxy db ?(auth = App "atproto transition:generic") ?(method_ = `GET)
    ?(service = "did:web:service.invalid") nsid =
  call db auth method_ nsid
    ~headers:[("atproto-proxy", service ^ "#test_service")]
    (fun {req; db} -> Xrpc.service_proxy_handler db req)

let test_service_token_is_not_account_access db =
  let app = App "atproto transition:generic" in
  let%lwt status, body = get_service_auth db app "" in
  check int "token for any method" 200 status ;
  let token =
    Yojson.Safe.(from_string body |> Util.member "token" |> Util.to_string)
  in
  let%lwt status, _ = deactivate db (Bearer token) in
  check int "can't deactivate" 400 status ;
  let%lwt active = is_active db in
  check bool "still active" true active ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (nsid, method_, handler) ->
        Lwt_list.iter_s
          (fun token ->
            let%lwt status, _ = call db (Bearer token) method_ nsid handler in
            check int nsid 400 status ; Lwt.return_unit )
          [token; service_token nsid] )
      [ ("com.atproto.server.getSession", `GET, Api.Server.GetSession.handler)
      ; ( "com.atproto.server.deactivateAccount"
        , `POST
        , Api.Server.DeactivateAccount.handler )
      ; ("com.atproto.repo.importRepo", `POST, Api.Repo.ImportRepo.handler)
      ; ("com.atproto.repo.applyWrites", `POST, Api.Repo.ApplyWrites.handler)
      ; ( "com.atproto.identity.signPlcOperation"
        , `POST
        , Api.Identity.SignPlcOperation.handler )
      ; ( "com.atproto.server.getServiceAuth"
        , `GET
        , Api.Server.GetServiceAuth.handler ) ]
  in
  let%lwt active = is_active db in
  check bool "still active" true active ;
  Lwt.return_unit

let test_protected_methods db =
  let app = App "atproto transition:generic" in
  Lwt_list.iter_s
    (fun nsid ->
      let%lwt status, _ = get_service_auth db app ("&lxm=" ^ nsid) in
      check int ("no token for " ^ nsid) 400 status ;
      let%lwt status, body = proxy db ~method_:`POST nsid in
      check int ("no proxying " ^ nsid) 400 status ;
      check bool "refused as protected" true
        (Util.str_contains ~affix:"protected method" body) ;
      Lwt.return_unit )
    [ "com.atproto.server.deactivateAccount"
    ; "com.atproto.server.updateEmail"
    ; "com.atproto.identity.signPlcOperation"
    ; "com.atproto.managedspace.checkAccess"
    ; "com.atproto.space.notifyRepoUpdate"
    ; "com.atproto.space.notifyCredentialsRevoked"
    ; "com.atproto.space.NOTIFYREPOUPDATE" ]

let test_upload_with_service_token db =
  Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
  let%lwt _ = User_store.connect ~create:true did in
  let%lwt status, _ =
    upload db (Bearer (service_token "com.atproto.repo.uploadBlob"))
  in
  check int "token for uploadBlob" 200 status ;
  let%lwt status, _ = upload db (Bearer (service_token "*")) in
  check int "token for any method" 400 status ;
  let%lwt status, _ =
    upload db (Bearer (service_token "com.atproto.repo.importRepo"))
  in
  check int "token for another method" 400 status ;
  let access, _ = Jwt.generate_jwt did in
  let%lwt status, _ = upload db (Bearer access) in
  check int "normal session" 200 status ;
  (* services count as an app, and the account itself doesn't *)
  let check_app name expected token =
    let%lwt _, app =
      call db (Bearer token) `POST "com.atproto.repo.uploadBlob"
        (Xrpc.handler ~auth:AuthorizationOrServiceAuth (fun ctx ->
             Auth.Verifiers.find_app ctx.req ctx.auth
             |> Option.value ~default:"none"
             |> Dream.respond ) )
    in
    check string name expected app ;
    Lwt.return_unit
  in
  let%lwt () = check_app "normal session" "none" access in
  let service = service_token "com.atproto.repo.uploadBlob" in
  let%lwt () = check_app "service" "a service" service in
  (* so their large files wait for different turns *)
  let before = Incoming_file.(!max_small_size, !max_wait) in
  let turns =
    List.init 3 (fun _ ->
        Util.Turns.create_turn Incoming_file.app_turns
          ~owner:(did ^ " a service") ~group:did )
  in
  let set (small_size, wait) =
    Incoming_file.max_small_size := small_size ;
    Incoming_file.max_wait := wait
  in
  let check_upload name expected auth =
    let%lwt status, _ = upload db auth in
    check int ("large file from " ^ name) expected status ;
    Lwt.return_unit
  in
  let app = App "atproto blob:*/*" in
  Lwt.finalize
    (fun () ->
      set (1, 0.05) ;
      let%lwt () = Lwt_list.iter_s Util.Turns.start turns in
      let%lwt () = check_upload "a service" 429 (Bearer service) in
      let%lwt () = check_upload "the owner" 200 (Bearer access) in
      let%lwt () = check_upload "an app" 200 app in
      List.iter Util.Turns.stop turns ;
      check_upload "a service, later" 200 (Bearer service) )
    (fun () ->
      List.iter Util.Turns.stop turns ;
      set before ;
      Lwt.return_unit )

(* what an app can upload depends on the type that it says, or on what's in the file *)
let test_upload_scopes db =
  Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
  let%lwt us = User_store.connect ~create:true did in
  let png = "\x89PNG\r\n\x1a\n" in
  Lwt_list.iteri_s
    (fun i (what, mimetype, start, expected) ->
      let body = Printf.sprintf "%s%d" start i in
      let%lwt status, answer =
        upload db (App "atproto blob:image/*") ~body ~mimetype
      in
      check int (what ^ answer) expected status ;
      check bool what (expected <> 200)
        (Util.str_contains ~affix:"InsufficientScope" answer) ;
      let%lwt stored =
        User_store.get_blob us (Cid.create Raw (Bytes.of_string body))
      in
      check bool (what ^ "stored") (expected = 200) (Option.is_some stored) ;
      Lwt.return_unit )
    [ ("image: ", Some "image/png", png, 200)
    ; ("something else: ", Some "video/mp4", png, 401)
    ; ("no type, image: ", None, png, 200)
    ; ("no type, something else: ", None, "text", 401) ]

let test_deactivate_scope db =
  let%lwt () =
    Lwt_list.iter_s
      (fun scope ->
        let%lwt status, body = deactivate db (App scope) in
        check int scope 401 status ;
        check bool "insufficient scope" true
          (Util.str_contains ~affix:"InsufficientScope" body) ;
        let%lwt active = is_active db in
        check bool "still active" true active ;
        Lwt.return_unit )
      [ "atproto"
      ; "atproto transition:generic transition:email"
      ; "atproto account:status"
      ; "atproto account:repo?action=manage" ]
  in
  let access, _ = Jwt.generate_jwt did in
  Lwt_list.iter_s
    (fun auth ->
      let%lwt status, _ = deactivate db auth in
      check int "allowed" 200 status ;
      let%lwt active = is_active db in
      check bool "deactivated" false active ;
      Data_store.activate_actor did db )
    [App "atproto account:status?action=manage"; Bearer access]

let test_import_scope db =
  let%lwt () =
    Lwt_list.iter_s
      (fun scope ->
        let%lwt status, body = import db (App scope) in
        check int scope 401 status ;
        check bool "insufficient scope" true
          (Util.str_contains ~affix:"InsufficientScope" body) ;
        Lwt.return_unit )
      [ "atproto"
      ; "atproto transition:generic transition:email"
      ; "atproto account:repo"
      ; "atproto repo:*"
      ; "atproto account:status?action=manage" ]
  in
  let access, _ = Jwt.generate_jwt did in
  Lwt_list.iter_s
    (fun auth ->
      (* it isn't a car, so getting past the check is a 400 *)
      let%lwt status, body = import db auth in
      check int "allowed" 400 status ;
      check bool "has the scope" false
        (Util.str_contains ~affix:"InsufficientScope" body) ;
      Lwt.return_unit )
    [App "atproto account:repo?action=manage"; Bearer access]

(* the car is fine, so the client should try again later *)
let test_import_without_directory db =
  (* a method that no directory is asked about *)
  let did = "did:example:accesscontroltest" in
  let%lwt () =
    Data_store.create_actor db ~did ~handle:"import-test.invalid"
      ~email:"import@example.invalid" ~password:"test-only"
      ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
      ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
  Lwt.finalize
    (fun () ->
      let%lwt repo = Repository.load ~create:true did in
      let%lwt _ = Repository.put_initial_commit repo in
      let car = Repository.export_car repo in
      let%lwt car = Car.collect_stream car in
      let access, _ = Jwt.generate_jwt did in
      let%lwt status, body =
        import ~body:(Bytes.to_string car) db (Bearer access)
      in
      check int "status" 500 status ;
      check bool "says why" true
        (Util.str_contains ~affix:"could not resolve commit signer" body) ;
      Lwt.return_unit )
    (fun () ->
      let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
      Lwt.return_unit )

let preferences_scope method_ aud =
  Printf.sprintf "atproto rpc:app.bsky.actor.%s?aud=%s" method_
    (Uri.pct_encode ~component:`Query_value aud)

let test_preferences_scope db =
  let appview = "did:web:api.bsky.app#bsky_appview" in
  let get ?headers auth =
    call db ?headers auth `GET "app.bsky.actor.getPreferences"
      Api.Proxy.AppBskyActorGetPreferences.handler
  in
  let put ?headers auth =
    call db ?headers auth `POST "app.bsky.actor.putPreferences"
      ~body:{|{"preferences":[]}|} Api.Proxy.AppBskyActorPutPreferences.handler
  in
  let access, _ = Jwt.generate_jwt did in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, expected, auth) ->
        let%lwt status, _ = get auth in
        check int ("get: " ^ name) (fst expected) status ;
        let%lwt status, _ = put auth in
        check int ("put: " ^ name) (snd expected) status ;
        Lwt.return_unit )
      [ ("no scopes", (401, 401), App "atproto")
      ; ("transition:generic", (200, 200), App "atproto transition:generic")
      ; ( "get only"
        , (200, 401)
        , App (preferences_scope "getPreferences" appview) )
      ; ( "put only"
        , (401, 200)
        , App (preferences_scope "putPreferences" appview) )
      ; ("normal session", (200, 200), Bearer access) ]
  in
  let other = "did:web:appview.invalid#bsky_appview" in
  let auth = App (preferences_scope "getPreferences" other) in
  let%lwt status, _ = get auth in
  check int "scope for another appview" 401 status ;
  (* the request is for that appview, so it's passed on, and what's stored here isn't involved *)
  cache_did "did:web:appview.invalid" ~service_id:"#bsky_appview"
    ~service_endpoint:"https://127.0.0.1" ;
  let stored = {|[{"$type":"app.example.secret"}]|} in
  let%lwt () =
    Data_store.put_preferences ~did ~prefs:(Yojson.Safe.from_string stored) db
  in
  let headers = [("atproto-proxy", other)] in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, request) ->
        let%lwt status, body = request () in
        check int name 400 status ;
        check bool name true
          (Util.str_contains ~affix:"cannot proxy to service" body) ;
        Lwt.return_unit )
      [ ("get from that appview", fun () -> get ~headers auth)
      ; ( "put to that appview"
        , fun () -> put ~headers (App (preferences_scope "putPreferences" other))
        )
      ; ( "signed in, get from that appview"
        , fun () -> get ~headers (Bearer access) ) ]
  in
  let%lwt actor =
    Data_store.get_actor_by_identifier did db |> Lwt.map Option.get
  in
  check string "unchanged" stored (Yojson.Safe.to_string actor.preferences) ;
  let%lwt status, _ =
    get ~headers:[("atproto-proxy", appview)] (App "atproto transition:generic")
  in
  check int "the one they're stored for" 200 status ;
  Lwt.return_unit

(* dids are checked before they're used in a file name *)
let test_did_file_names () =
  let is_refused did =
    match%lwt User_store.connect ~create:false did with
    | _ ->
        Lwt.return_false
    | exception Errors.InvalidRequestError _ ->
        Lwt.return_true
    | exception _ ->
        Lwt.return_false
  in
  let check_all expected =
    Lwt_list.iter_s (fun did ->
        let%lwt refused = is_refused did in
        check bool (String.escaped did) expected refused ;
        Lwt.return_unit )
  in
  Lwt_main.run
    (let%lwt () =
       check_all true
         [ "did:plc:a/b"
         ; "did:plc:a%2Fb"
         ; "did:plc:a\000b"
         ; "did:plc:%61bc"
         ; "did:plc:a?b"
         ; "did:plc:abc#x"
         ; "did:plc:abc%"
         ; "did:plc:abc%3"
         ; "did:plc:\\abc" ]
     in
     check_all false
       ["did:plc:ewvi7nxzyoun6zhxrhs64oiz"; "did:web:localhost%3A8080"] )

let test_key_length () =
  let key = Kleidos.K256.(generate_keypair () |> fst |> privkey_to_multikey) in
  ignore (Kleidos.parse_multikey_str key) ;
  check bool "at most 128 characters" true
    ( match Kleidos.parse_multikey_str ("z" ^ String.make 128 '2') with
    | _ ->
        false
    | exception Failure message ->
        message = "multikey is too long" )

let test_create_account_with_did db =
  let new_did = "did:web:newcomer.invalid" in
  cache_did new_did ;
  let%lwt invite_code =
    Api.Server.CreateInviteCode.create_invite_code ~db ~did:"admin" ~use_count:9
  in
  let create ?token () =
    let req =
      Dream.request ~method_:`POST
        ~target:"/xrpc/com.atproto.server.createAccount"
        ~headers:
          ( ("Content-Type", "application/json")
          ::
          ( match token with
          | Some token ->
              [("Authorization", "Bearer " ^ token)]
          | None ->
              [] ) )
        (Yojson.Safe.to_string
           (`Assoc
              [ ("handle", `String ("newcomer." ^ Env.hostname))
              ; ("email", `String "newcomer@example.invalid")
              ; ("password", `String "test-only")
              ; ("inviteCode", `String invite_code)
              ; ("did", `String new_did) ] ) )
    in
    let%lwt response = Api.Server.CreateAccount.handler {req; db} in
    let%lwt actor = Data_store.get_actor_by_identifier new_did db in
    Lwt.return (Dream.status_to_int (Dream.status response), actor <> None)
  in
  let token ?(did = new_did) ?(lxm = "com.atproto.server.createAccount") () =
    Jwt.generate_service_jwt ~did ~aud:Env.did ~lxm ~signing_key:Env.jwt_key
  in
  let expect name expected ?token () =
    let%lwt result = create ?token () in
    check (pair int bool) name expected result ;
    Lwt.return_unit
  in
  let forged =
    let signing_key, _ = Kleidos.K256.generate_keypair () in
    Jwt.generate_service_jwt ~did:new_did ~aud:Env.did
      ~lxm:"com.atproto.server.createAccount"
      ~signing_key:(signing_key, (module Kleidos.K256 : Kleidos.CURVE))
  in
  let%lwt () = expect "no token" (401, false) () in
  let%lwt () = expect "forged token" (400, false) ~token:forged () in
  let%lwt () =
    expect "someone else's token" (400, false) ~token:(token ~did ()) ()
  in
  let%lwt () =
    expect "token for another method" (400, false)
      ~token:(token ~lxm:"com.atproto.repo.uploadBlob" ())
      ()
  in
  (* repositories always use the main database *)
  Data_store.pool := Some db ;
  Lwt.finalize
    (fun () -> expect "did owner's token" (200, true) ~token:(token ()) ())
    (fun () ->
      Data_store.pool := None ;
      Lwt.return_unit )

let test_status_scope_expands () =
  let scope = "account:status?action=manage" in
  check string "survives being stored" scope
    Oauth.Scopes.(of_string scope |> scopes_to_string)

let test_proxy_destinations db =
  let service = "did:web:service.invalid" in
  Lwt_list.iter_s
    (fun (service_endpoint, reason) ->
      cache_did service ~service_endpoint ;
      Lwt_list.iter_s
        (fun method_ ->
          let%lwt status, body =
            proxy db ~method_ ~service "app.example.getThing"
          in
          check int service_endpoint 400 status ;
          check bool
            (service_endpoint ^ ": " ^ body)
            true
            (Util.str_contains ~affix:reason body) ;
          Lwt.return_unit )
        [`GET; `POST] )
    [ ("http://127.0.0.1", "does not use https")
    ; ("http://1.1.1.1", "does not use https")
    ; ("https://127.0.0.1", "not at a public address")
    ; ("https://2130706433", "not at a public address")
    ; ("https://localhost", "not at a public address")
    ; ("https://10.0.0.1", "not at a public address")
    ; ("https://169.254.169.254", "not at a public address")
    ; ("https://[::1]", "not at a public address")
    ; ("https://[::ffff:127.0.0.1]", "not at a public address") ]

(* a server on loopback that counts the requests it gets *)
let with_loopback_server f =
  let hits = ref 0 in
  let socket = Lwt_unix.(socket PF_INET SOCK_STREAM 0) in
  let%lwt () = Lwt_unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) in
  Lwt_unix.listen socket 5 ;
  let port =
    match Lwt_unix.getsockname socket with
    | ADDR_INET (_, port) ->
        port
    | _ ->
        assert false
  in
  let stop, stopper = Lwt.wait () in
  Lwt.async (fun () ->
      Cohttp_lwt_unix.Server.create ~stop
        ~mode:(`TCP (`Socket socket))
        (Cohttp_lwt_unix.Server.make
           ~callback:(fun _ _ _ ->
             incr hits ;
             Cohttp_lwt_unix.Server.respond_string ~status:`OK ~body:"internal"
               () )
           () ) ) ;
  Lwt.finalize
    (fun () ->
      f ~hits (Uri.of_string (Printf.sprintf "http://127.0.0.1:%d/" port)) )
    (fun () ->
      Lwt.wakeup_later stopper () ;
      Lwt.return_unit )

let test_user_chosen_hosts db =
  let publisher = "did:web:publisher.invalid" in
  with_loopback_server (fun ~hits uri ->
      cache_did publisher ~service_id:"#atproto_pds"
        ~service_endpoint:(Uri.to_string uri) ;
      let req =
        Dream.request ~method_:`GET
          ~target:
            ( "/xrpc/com.atproto.repo.getRecord?collection=app.example.thing&rkey=self&repo="
            ^ publisher )
          ""
      in
      let%lwt _ = Api.Repo.GetRecord.handler {req; db} in
      check int "getRecord" 0 !hits ;
      let%lwt _ =
        Lexicon_resolver.fetch_lexicon ~did:publisher ~nsid:"app.example.thing"
      in
      check int "lexicon resolution" 0 !hits ;
      let%lwt _ =
        Lwt_result.catch (fun () ->
            Oauth.Client.fetch_client_metadata (Uri.to_string uri) )
      in
      check int "oauth client metadata" 0 !hits ;
      Lwt.return_unit )

let expect_forbidden request =
  match%lwt request () with
  | _ ->
      fail "request was allowed"
  | exception Util.Http.Forbidden_destination _ ->
      Lwt.return_unit

let test_nothing_is_sent () =
  Lwt_main.run
    (with_loopback_server (fun ~hits uri ->
         let%lwt _ = Util.Http.get uri in
         check int "server is reachable" 1 !hits ;
         let%lwt () =
           expect_forbidden (fun () -> Util.Http.get ~public_only:true uri)
         in
         let%lwt () =
           expect_forbidden (fun () ->
               Util.Http.follow_redirects
                 (fun target ->
                   if Uri.host target = Some "public.invalid" then
                     Lwt.return
                       ( Http.Response.make ~status:`Found
                           ~headers:
                             (Http.Header.of_list
                                [("location", Uri.to_string uri)] )
                           ()
                       , () )
                   else
                     let%lwt {response; _} =
                       Util.Http.get ~public_only:true target
                     in
                     Lwt.return (response, ()) )
                 (Uri.of_string "https://public.invalid/") )
         in
         check int "no forbidden request arrived" 1 !hits ;
         Lwt.return_unit ) )

let test_public_addresses () =
  let is_public addr =
    Util.Http.is_public_address (Ipaddr.of_string_exn addr)
  in
  List.iter
    (fun addr -> check bool addr true (is_public addr))
    [ "1.1.1.1"
    ; "100.63.255.255"
    ; "172.32.0.1"
    ; "223.255.255.255"
    ; "2606:4700:4700::1111"
    ; "::ffff:1.1.1.1"
    ; "64:ff9b::1.1.1.1" ] ;
  List.iter
    (fun addr -> check bool addr false (is_public addr))
    [ "0.0.0.0"
    ; "10.1.2.3"
    ; "100.64.0.1"
    ; "127.0.0.1"
    ; "169.254.169.254"
    ; "172.16.0.1"
    ; "172.31.255.255"
    ; "192.168.1.1"
    ; "198.18.0.1"
    ; "224.0.0.1"
    ; "255.255.255.255"
    ; "::"
    ; "::1"
    ; "::127.0.0.1"
    ; "::ffff:10.0.0.1"
    ; "64:ff9b::10.0.0.1"
    ; "2001:db8::1"
    ; "2002:7f00:1::"
    ; "fc00::1"
    ; "fe80::1"
    ; "ff02::1" ]

(* emailed codes *)

let get_actor db =
  Data_store.get_actor_by_identifier did db |> Lwt.map Option.get

let test_codes_have_one_purpose db =
  let purposes =
    Auth_code.
      [ Confirm_email
      ; Update_email
      ; Reset_password
      ; Sign_plc_operation
      ; Delete_account ]
  in
  let is_ok purpose code =
    Auth_code.check ~purpose ~code ~did db |> Lwt.map Result.is_ok
  in
  let is_invalid purpose code =
    Auth_code.check ~purpose ~code ~did db
    |> Lwt.map (( = ) (Error Auth_code.Invalid))
  in
  let check_lwt name expected actual =
    let%lwt actual in
    check bool name expected actual ;
    Lwt.return_unit
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun purpose ->
        let%lwt code = Auth_code.create ~purpose ~did ~ttl_ms:60_000 db in
        let%lwt () =
          Lwt_list.iter_s
            (fun other ->
              let%lwt () =
                check_lwt "accepted for its own purpose only" (other = purpose)
                  (is_ok other code)
              in
              check_lwt "pending for its own purpose only" (other = purpose)
                (Auth_code.is_pending ~purpose:other ~did db) )
            purposes
        in
        let%lwt () =
          check_lwt "as someone might type it" true
            (is_ok purpose (" " ^ String.lowercase_ascii code ^ "\n"))
        in
        let%lwt () =
          check_lwt "another code" true (is_invalid purpose "AAAAA-AAAAA")
        in
        let%lwt () = check_lwt "no code" true (is_invalid purpose "") in
        let%lwt () =
          check_lwt "another account" true
            ( Auth_code.check ~purpose ~code ~did:"did:web:other.invalid" db
            |> Lwt.map Result.is_error )
        in
        let%lwt result =
          Api.Server.ResetPassword.reset_password ~token:code
            ~password:"changed" db
        in
        check bool "resets password" (purpose = Reset_password)
          (Result.is_ok result) ;
        let%lwt () = Auth_code.clear ~purpose ~did db in
        check_lwt "cleared" true (is_invalid purpose code) )
      purposes
  in
  let create purpose = Auth_code.create ~purpose ~did ~ttl_ms:60_000 db in
  let%lwt codes =
    Lwt_list.map_s
      (fun purpose ->
        let%lwt code = create purpose in
        Lwt.return (purpose, code) )
      purposes
  in
  let%lwt newer = create Reset_password in
  let%lwt () =
    Lwt_list.iter_s
      (fun (purpose, code) ->
        check_lwt "codes are independent"
          (purpose <> Auth_code.Reset_password)
          (is_ok purpose code) )
      codes
  in
  let%lwt result =
    Api.Server.ResetPassword.reset_password
      ~token:(String.lowercase_ascii newer)
      ~password:"changed" db
  in
  check bool "newest reset code" true (Result.is_ok result) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (purpose, code) ->
        check_lwt "changing the password invalidates every code" false
          (is_ok purpose code) )
      ((Auth_code.Reset_password, newer) :: codes)
  in
  let%lwt code =
    Auth_code.create ~purpose:Reset_password ~did ~ttl_ms:(-1) db
  in
  let%lwt result =
    Api.Server.ResetPassword.reset_password ~token:code ~password:"again" db
  in
  check bool "expired" true (result = Error ExpiredToken) ;
  let%lwt code = create Confirm_email in
  let%lwt () = Data_store.delete_actor did db in
  check_lwt "deleted along with the account" false (is_ok Confirm_email code)

(* an official app asks whether it needs a code to change the address, then sends the change *)
let test_email_update_code db =
  let access, _ = Jwt.generate_jwt did in
  let json = [("Content-Type", "application/json")] in
  let request () =
    let%lwt status, body =
      call db (Bearer access) `POST "com.atproto.server.requestEmailUpdate"
        Api.Server.RequestEmailUpdate.handler
    in
    check int "request" 200 status ;
    Lwt.return
      Yojson.Safe.(
        from_string body |> Util.member "tokenRequired" |> Util.to_bool )
  in
  let update body =
    call db (Bearer access) `POST "com.atproto.server.updateEmail" ~headers:json
      ~body Api.Server.UpdateEmail.handler
    |> Lwt.map fst
  in
  let%lwt required = request () in
  check bool "unconfirmed address" false required ;
  let%lwt () = Data_store.confirm_email ~did db in
  let%lwt required = request () in
  check bool "confirmed address" true required ;
  let%lwt pending = Auth_code.is_pending ~purpose:Update_email ~did db in
  check bool "a code was sent" true pending ;
  let%lwt status = update {|{"email":"new@example.invalid"}|} in
  check int "without the code" 400 status ;
  let%lwt code =
    Auth_code.create ~purpose:Update_email ~did ~ttl_ms:60_000 db
  in
  let%lwt status =
    update
      (Printf.sprintf {|{"email":"new@example.invalid","token":"%s"}|} code)
  in
  check int "with the code" 200 status ;
  let%lwt actor = get_actor db in
  check string "changed" "new@example.invalid" actor.email ;
  Lwt.return_unit

(* actions on the account page *)

let test_not_available_to_apps db =
  let everything =
    App
      "atproto transition:generic transition:email account:email?action=manage \
       account:repo?action=manage account:status?action=manage repo:* \
       rpc:*?aud=*"
  in
  let json = [("Content-Type", "application/json")] in
  let update_email auth =
    call db auth `POST "com.atproto.server.updateEmail" ~headers:json
      ~body:{|{"email":"new@example.invalid"}|} Api.Server.UpdateEmail.handler
  in
  let request_update auth =
    call db auth `POST "com.atproto.server.requestEmailUpdate"
      Api.Server.RequestEmailUpdate.handler
  in
  let request_delete auth =
    call db auth `POST "com.atproto.server.requestAccountDelete"
      Api.Server.RequestAccountDelete.handler
  in
  let request_plc auth =
    call db auth `POST "com.atproto.identity.requestPlcOperationSignature"
      Api.Identity.RequestPlcOperationSignature.handler
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, request) ->
        let%lwt status, body = request everything in
        check int name 401 status ;
        check bool "insufficient scope" true
          (Util.str_contains ~affix:"InsufficientScope" body) ;
        let%lwt actor = get_actor db in
        check string "same email" "test@example.invalid" actor.email ;
        Lwt_list.iter_s
          (fun purpose ->
            let%lwt pending = Auth_code.is_pending ~purpose ~did db in
            check bool "no code was sent" false pending ;
            Lwt.return_unit )
          Auth_code.[Update_email; Delete_account; Sign_plc_operation] )
      [ ("updateEmail", update_email)
      ; ("requestEmailUpdate", request_update)
      ; ("requestAccountDelete", request_delete)
      ; ("requestPlcOperationSignature", request_plc) ]
  in
  let access, _ = Jwt.generate_jwt did in
  Lwt_list.iter_s
    (fun (name, request, auth) ->
      let%lwt status, _ = request auth in
      check int name 200 status ; Lwt.return_unit )
    [ ("requestPlcOperationSignature", request_plc, App "atproto identity:*")
    ; ("requestPlcOperationSignature", request_plc, Bearer access)
    ; ("requestAccountDelete", request_delete, Bearer access)
    ; ("requestEmailUpdate", request_update, Bearer access)
    ; ("updateEmail", update_email, Bearer access) ]

let test_sign_in_name db =
  let create i email =
    Data_store.create_actor db
      ~did:(Printf.sprintf "did:plc:signin%d" i)
      ~handle:(Printf.sprintf "signin%d.invalid" i)
      ~email ~password:"test-only"
      ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
      ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  let%lwt () = create 1 "one@example.invalid" in
  let%lwt () = create 2 "Two@example.invalid" in
  let%lwt () = create 3 "two@example.invalid" in
  Lwt_list.iter_s
    (fun (id, expected) ->
      let%lwt actor = Data_store.try_login ~id ~password:"test-only" db in
      check (option string) id expected
        (Option.map
           (fun (actor : Data_store.Types.actor) -> actor.handle)
           actor ) ;
      let%lwt actor = Data_store.try_login ~id ~password:"wrong" db in
      check bool (id ^ ", wrong password") true (actor = None) ;
      Lwt.return_unit )
    [ ("one@example.invalid", Some "signin1.invalid")
    ; ("One@Example.invalid", Some "signin1.invalid")
    ; ("Signin1.invalid", Some "signin1.invalid")
    ; ("did:plc:signin1", Some "signin1.invalid")
    ; ("Two@example.invalid", Some "signin2.invalid")
    ; ("two@example.invalid", Some "signin3.invalid")
    ; ("TWO@example.invalid", Some "signin3.invalid")
    ; ("three@example.invalid", None) ]

let test_service_auth_method_names db =
  let app = App "atproto transition:generic" in
  Lwt_list.iter_s
    (fun (lxm, expected) ->
      let%lwt status, _ = get_service_auth db app ("&lxm=" ^ lxm) in
      check int lxm expected status ;
      Lwt.return_unit )
    [ ("app.bsky.feed.getTimeline", 200)
    ; ("", 400)
    ; ("*", 400)
    ; ("chat.bsky.convo.listConvos", 401)
    ; ("Chat.Bsky.convo.listConvos", 401)
    ; ("app.bsky.feed.getTimeline%20", 400)
    ; ("com.atproto.server.updateemail", 400) ]

let test_migration_without_proof db =
  let signing_key, _ = Kleidos.K256.generate_keypair () in
  let new_did = "did:web:migrating.invalid" in
  cache_did new_did ;
  let%lwt result =
    Api.Account_.Migrate.create_account ~email:"migrating@example.invalid"
      ~handle:"migrating.invalid" ~password:"test-only" ~did:new_did
      ~service_auth_token:
        (Jwt.generate_service_jwt ~did:new_did ~aud:Env.did
           ~lxm:"com.atproto.server.createAccount"
           ~signing_key:(signing_key, (module Kleidos.K256 : Kleidos.CURVE)) )
      db
  in
  check bool "explained to the user" true
    ( match result with
    | Error message ->
        String.starts_with ~prefix:"Failed to verify that this account is yours"
          message
    | Ok _ ->
        false ) ;
  let%lwt actor = Data_store.get_actor_by_identifier new_did db in
  check bool "no account" true (actor = None) ;
  Lwt.return_unit

let test_forwarded_headers () =
  let forwarded headers =
    Cohttp.Response.make ~status:`OK ~headers:(Cohttp.Header.of_list headers) ()
    |> Xrpc.forwarded_headers
  in
  let headers = list (pair string string) in
  check headers "for the client"
    [ ("content-length", "5")
    ; ("content-type", "application/json")
    ; ("retry-after", "3") ]
    (forwarded
       [ ("Retry-After", "3")
       ; ("Content-Length", "5")
       ; ("Content-Type", "application/json")
       ; ("Connection", "close")
       ; ("Set-Cookie", "a=b") ] ) ;
  check headers "chunked" []
    (forwarded [("Transfer-Encoding", "chunked"); ("Content-Length", "5")]) ;
  check headers "bad length" [] (forwarded [("Content-Length", "-5")])

let test_service_proxy_uri () =
  List.iter
    (fun (endpoint, expected) ->
      check string endpoint expected
        ( Xrpc.service_proxy_uri ~endpoint ~path:"/xrpc/app.example.getThing"
            ~query:[("q", ["a b"])]
        |> Uri.to_string ) )
    [ ( "https://service.invalid"
      , "https://service.invalid/xrpc/app.example.getThing?q=a%20b" )
    ; ( "https://service.invalid:8443/ignored"
      , "https://service.invalid:8443/xrpc/app.example.getThing?q=a%20b" )
    ; ( "http://localhost:3000"
      , "http://localhost:3000/xrpc/app.example.getThing?q=a%20b" ) ]

(* hosts that misbehave *)

(* answers every connection with [respond], and resolves [closed] once the client hangs
   up. if [hangs_up] is set, the server doesn't wait for that *)
let with_raw_server ?(reads = true) ?(hangs_up = false) respond f =
  let socket = Lwt_unix.(socket PF_INET SOCK_STREAM 0) in
  let%lwt () = Lwt_unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) in
  Lwt_unix.listen socket 5 ;
  let port =
    match Lwt_unix.getsockname socket with
    | ADDR_INET (_, port) ->
        port
    | _ ->
        assert false
  in
  let closed, close = Lwt.wait () in
  let rec wait_for_close fd buffer =
    match%lwt Lwt_unix.read fd buffer 0 (Bytes.length buffer) with
    | 0 ->
        Lwt.return_unit
    | _ ->
        wait_for_close fd buffer
    | exception Unix.Unix_error _ ->
        Lwt.return_unit
  in
  let server =
    let%lwt fd, _ = Lwt_unix.accept socket in
    Lwt.finalize
      (fun () ->
        let oc = Lwt_io.of_fd ~close:Lwt.return ~mode:Output fd in
        let%lwt () =
          if reads then (
            let%lwt () =
              Lwt.pick
                [ (try%lwt respond oc with _ -> Lwt.return_unit)
                ; wait_for_close fd (Bytes.create 4096) ]
            in
            ( if hangs_up then
                try Lwt_unix.shutdown fd SHUTDOWN_SEND
                with Unix.Unix_error _ -> () ) ;
            wait_for_close fd (Bytes.create 4096) )
          else
            let%lwt () = respond oc in
            Lwt_io.flush oc
        in
        Lwt.wakeup_later close () ; Lwt.return_unit )
      (fun () -> Lwt_unix.close fd)
  in
  Lwt.finalize
    (fun () ->
      f ~closed (Uri.of_string (Printf.sprintf "http://127.0.0.1:%d/" port)) )
    (fun () -> Lwt.cancel server ; Lwt_unix.close socket)

let check_hangs_up closed =
  match%lwt Lwt_unix.with_timeout 2.0 (fun () -> closed) with
  | () ->
      Lwt.return_unit
  | exception Lwt_unix.Timeout ->
      fail "connection was left open"

let test_endless_response () =
  let rec flood oc =
    let%lwt () = Lwt_io.write oc (String.make 65536 ' ') in
    let%lwt () = Lwt_io.flush oc in
    flood oc
  in
  Lwt_main.run
    (with_raw_server
       (fun oc ->
         let%lwt () = Lwt_io.write oc "HTTP/1.1 200 OK\r\n\r\n" in
         flood oc )
       (fun ~closed uri ->
         let%lwt () =
           match%lwt Util.Http.fetch ~max_size:100_000 uri with
           | _ ->
               fail "read an endless response"
           | exception Util.Http.Response_too_large _ ->
               Lwt.return_unit
         in
         check_hangs_up closed ) )

let test_stalled_response () =
  Lwt_main.run
    (Lwt_list.iter_s
       (fun start ->
         with_raw_server
           (fun oc ->
             let%lwt () = Lwt_io.write oc start in
             let%lwt () = Lwt_io.flush oc in
             fst (Lwt.task ()) )
           (fun ~closed uri ->
             let%lwt () =
               match%lwt Util.Http.fetch ~timeout:0.2 uri with
               | _ ->
                   fail "read a response that never finished"
               | exception Lwt_unix.Timeout ->
                   Lwt.return_unit
             in
             check_hangs_up closed ) )
       [ ""
       ; "HTTP/1.1 200 OK\r\n"
       ; "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nhi" ] )

let test_fetch () =
  Lwt_main.run
    (with_raw_server
       (fun oc ->
         Lwt_io.write oc
           "HTTP/1.1 200 OK\r\n\
            Transfer-Encoding: chunked\r\n\
            \r\n\
            3\r\n\
            abc\r\n\
            2\r\n\
            de\r\n\
            0\r\n\
            \r\n" )
       (fun ~closed uri ->
         let%lwt status, body = Util.Http.fetch uri in
         check int "status" 200 (Http.Status.to_int status) ;
         check string "body" "abcde" body ;
         check_hangs_up closed ) ) ;
  check string "relative redirect" "https://service.invalid/b?c"
    (Lwt_main.run
       (Util.Http.follow_redirects
          (fun uri ->
            let status, headers =
              match Uri.path uri with
              | "/a" ->
                  (`Found, [("location", "/b?c")])
              | _ ->
                  (`OK, [])
            in
            let headers = Http.Header.of_list headers in
            Lwt.return
              (Http.Response.make ~status ~headers (), Uri.to_string uri) )
          (Uri.of_string "https://service.invalid/a") ) )

(* whether all of a body has arrived. its parts are sent one after the other *)
let test_cut_off_response () =
  let length n =
    Printf.sprintf "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" n
  in
  let chunked = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" in
  let large = String.make 100_000 'a' in
  let request ~headers uri =
    let%lwt {body; _} = Util.Http.get ~headers uri in
    Cohttp_lwt.Body.to_string body
  in
  let check_response ~hangs_up (parts, expected) =
    with_raw_server ~hangs_up
      (fun oc ->
        Lwt_list.iter_s
          (fun part ->
            let%lwt () = Lwt_io.write oc part in
            let%lwt () = Lwt_io.flush oc in
            Lwt_unix.sleep 0.02 )
          parts )
      (fun ~closed uri ->
        let name =
          String.concat "|" (List.map String.escaped parts)
          |> fun name -> String.sub name 0 (min 200 (String.length name))
        in
        let%lwt result =
          Lwt_result.catch (fun () ->
              Lwt_unix.with_timeout 2.0 (fun () ->
                  request ~headers:(Http.Header.init ()) uri ) )
        in
        ( match (result, expected) with
        | Error (Util.Http.Response_cut_off url), None ->
            check string "which one" (Uri.to_string uri) url
        | Error exn, _ ->
            failf "%s: %s" name (Printexc.to_string exn)
        | Ok body, None ->
            failf "%s: read %d bytes" name (String.length body)
        | Ok body, Some expected ->
            check string name expected body ) ;
        check_hangs_up closed )
  in
  (* the client has to hang up itself at the end of those that say where it is *)
  let says_length (parts, _) =
    List.exists
      (fun affix -> Util.str_contains (List.hd parts) ~affix)
      ["Content-Length"; "chunked"]
  in
  let check_responses responses =
    let whole = List.filter (fun (_, body) -> body <> None) responses in
    Lwt_main.run
      (Lwt.join
         ( List.map (check_response ~hangs_up:true) responses
         @ List.map
             (check_response ~hangs_up:false)
             (List.filter says_length whole) ) )
  in
  let every_byte text =
    List.map (String.make 1) (List.of_seq (String.to_seq text))
  in
  check_responses
    [ ([length 2; "hi"], Some "hi")
    ; ([length 0], Some "")
    ; ([length 2; "hi, and more"], Some "hi")
    ; ([length 100_000; large], Some large)
    ; ([length 3; "h"; "i"], None)
    ; ([length 100_001; large], None)
    ; ([length 3], None)
    ; (["HTTP/1.1 200 OK\r\n\r\n"; "hi"; large], Some ("hi" ^ large))
    ; (["HTTP/1.1 200 OK\r\n\r\n"], Some "")
    ; (["HTTP/1.0 200 OK\r\n\r\nhi"], Some "hi")
    ; ([chunked ^ "2\r\nhi\r\n0\r\n\r\n"], Some "hi")
    ; ([chunked ^ "0\r\n\r\n"], Some "")
    ; ([chunked; "186a0\r\n"; large; "\r\n0\r\n\r\n"], Some large)
    ; ( [chunked; "2\r\nhi\r\n"; "02 ;a=b\r\nho\r\n0;c\r\nX-A: b\r\n\r\n"]
      , Some "hiho" )
    ; ( chunked :: every_byte "2\r\nhi\r\nA\r\n0\r\n\r\n12345\r\n0\r\n\r\n"
      , Some "hi0\r\n\r\n12345" )
    ; (chunked :: every_byte "1\r\na\r\n0\r\nX: y\r\n\r\n", Some "a")
    ; ([chunked], None)
    ; ([chunked ^ "2"], None)
    ; ([chunked ^ "2\r\n"], None)
    ; ([chunked ^ "3\r\nhi"], None)
    ; ([chunked ^ "2\r\nhi"], None)
    ; ([chunked ^ "2\r\nhi\r"], None)
    ; ([chunked ^ "2\r\nhi\r\n"], None)
    ; ([chunked ^ "186a1\r\n"; large], None)
    ; ([chunked ^ "2\r\nhi\r\n0"], None)
    ; ([chunked ^ "2\r\nhi\r\n0\r\n"], None)
    ; ([chunked ^ "2\r\nhi\r\n0\r\nX-A: b\r\n"], None)
    ; ([chunked ^ "2\r\nhi\r\nerror\r\n"], None)
    ; ([chunked ^ "2\r\nhi\r\nHTTP/1.1 500 Error\r\n\r\n"], None)
    ; ([chunked ^ "2\r\nhi\r\n\r\n"], None)
    ; ([chunked ^ "2\r\nhi\r\n;a\r\n\r\n"], None)
    ; ([chunked ^ "2\r\nhi\r\n-2\r\nho\r\n0\r\n\r\n"], None)
    ; ([chunked ^ "2\r\nhi\r\nffffffffffffffff\r\nho"], None)
    ; ([chunked ^ "2\r\nhi, and more\r\n0\r\n\r\n"], None) ]

let test_malformed_response () =
  Lwt_main.run
    (Lwt_list.iter_s
       (fun response ->
         Lwt_list.iter_s
           (fun request ->
             with_raw_server
               (fun oc -> Lwt_io.write oc response)
               (fun ~closed uri ->
                 let%lwt result =
                   Lwt_result.catch (fun () ->
                       Lwt_unix.with_timeout 2.0 (fun () -> request uri) )
                 in
                 check bool (String.escaped response) true
                   ( match result with
                   | Error Lwt_unix.Timeout | Ok () ->
                       false
                   | Error _ ->
                       true ) ;
                 check_hangs_up closed ) )
           [ (fun uri -> Util.Http.get uri |> Lwt.map ignore)
           ; (fun uri ->
               Util.Http.post uri ~headers:(Http.Header.init ())
                 ~body:(Cohttp_lwt.Body.of_string "{}")
               |> Lwt.map ignore )
           ; (fun uri ->
               Hermes.query
                 (Hermes.make_client ~service:(Uri.to_string uri) ())
                 "app.example.getThing" (`Assoc []) Result.ok
               |> Lwt.map ignore ) ] )
       [ "ICY 200 OK\r\n\r\n"
       ; "220 smtp.example ESMTP\r\n"
       ; "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
       ; "HTTP/1.1 what\r\n\r\n"
       ; "\000\001\002\r\n\r\n"
       ; "HTTP/1.1 200 OK\r\nA: " ^ String.make 100_000 'a' ^ "\r\n\r\n" ] )

(* the server answers without reading the request's body *)
let test_early_answer () =
  Lwt_main.run
    (with_raw_server ~reads:false
       (fun oc ->
         Lwt_io.write oc
           "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 4\r\n\r\nwait" )
       (fun ~closed uri ->
         let%lwt status, body =
           Util.Http.fetch uri
             ~body:(Cohttp_lwt.Body.of_string (String.make 20_000_000 'a'))
         in
         check int "status" 429 (Http.Status.to_int status) ;
         check string "body" "wait" body ;
         check_hangs_up closed ) )

(* responses that are passed on as they arrive have no limit on their size or
   duration, but have to keep arriving *)
let test_idle_response () =
  let respond oc =
    let%lwt () =
      Lwt_io.write oc "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nhi"
    in
    let%lwt () = Lwt_io.flush oc in
    fst (Lwt.task ())
  in
  let check_hangs_up closed =
    match%lwt Lwt_unix.with_timeout 4.0 (fun () -> closed) with
    | () ->
        Lwt.return_unit
    | exception Lwt_unix.Timeout ->
        fail "connection was left open"
  in
  Lwt_main.run
    (Lwt.join
       [ with_raw_server respond (fun ~closed uri ->
             let%lwt {body; _} = Util.Http.get ~idle_timeout:1 uri in
             let%lwt () =
               match%lwt Cohttp_lwt.Body.to_string body with
               | _ ->
                   fail "read a response that never finished"
               | exception Lwt_unix.Timeout ->
                   Lwt.return_unit
             in
             check_hangs_up closed )
       ; with_raw_server respond (fun ~closed uri ->
             (* nothing reads the body *)
             let%lwt _ =
               Hermes.Http_backend.start ~unread_timeout:1
                 ~headers:(Http.Header.init ()) `GET uri
             in
             check_hangs_up closed )
       ; with_raw_server
           (fun oc ->
             let%lwt () =
               Lwt_io.write oc "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nhi"
             in
             let%lwt () = Lwt_io.flush oc in
             Lwt_io.write oc "hi" )
           (fun ~closed uri ->
             (* the reader takes longer than the server may *)
             let%lwt {body; _} = Util.Http.get ~idle_timeout:1 uri in
             let%lwt () = Lwt_unix.sleep 2.5 in
             let%lwt body = Cohttp_lwt.Body.to_string body in
             check string "slow reader" "hihi" body ;
             check_hangs_up closed ) ] )

(* looking up a name takes as long as its dns server wants, and can't be cancelled *)
let test_slow_lookup () =
  Lwt_main.run
    (with_loopback_server (fun ~hits uri ->
         let endpoint, finish_lookup = Lwt.wait () in
         let ctx =
           Cohttp_lwt_unix.Net.init
             ~resolver:
               (Resolver_lwt.init ~service:Resolver_lwt_unix.static_service
                  ~rewrites:[("", fun _ _ -> endpoint)]
                  () )
             ()
         in
         let%lwt () =
           match%lwt
             Lwt_unix.with_timeout 0.1 (fun () ->
                 Hermes.Http_backend.start ~ctx ~headers:(Http.Header.init ())
                   `GET
                   (Uri.of_string "http://slow.invalid") )
           with
           | _ ->
               fail "answered without an address"
           | exception Lwt_unix.Timeout ->
               Lwt.return_unit
         in
         Lwt.wakeup_later finish_lookup
           (`TCP (Ipaddr.of_string_exn "127.0.0.1", Option.get (Uri.port uri))) ;
         let%lwt () = Lwt_unix.sleep 0.2 in
         check int "given up requests aren't made" 0 !hits ;
         Lwt.return_unit ) )

(* a record in a repo on this server; its own address isn't public in tests *)
let test_own_records () =
  (* the database outlives the test run *)
  let id = Printf.sprintf "own-records-%d" (Util.Time.now_ms ()) in
  let own_did = "did:web:" ^ id ^ ".invalid" in
  Lwt_main.run
    (let%lwt db = Data_store.connect ~create:true () in
     let%lwt () =
       Data_store.create_actor db ~did:own_did ~handle:(id ^ ".invalid")
         ~email:(id ^ "@example.invalid") ~password:"test-only"
         ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
         ~kem_key:
           Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
     in
     Util.mkfile_p (Util.Constants.user_db_filepath own_did) ~perm:0o644 ;
     let%lwt repo = Repository.load ~create:true own_did in
     let%lwt _ = Repository.put_initial_commit repo in
     let%lwt _ =
       Repository.apply_writes repo
         [ Create
             { type'= Repository.Write_op.create
             ; collection= "app.example.thing"
             ; rkey= Some "self"
             ; value=
                 Repository.Lex.String_map.of_list
                   [ ("$type", `String "app.example.thing")
                   ; ("name", `String "local") ] } ]
         None
     in
     cache_did own_did ~service_id:"#atproto_pds"
       ~service_endpoint:Env.host_endpoint ;
     let fetch rkey =
       Remote_record.fetch_up_to ~max_size:1000 ~pds:Env.host_endpoint
         ~did:own_did ~collection:"app.example.thing" ~rkey
     in
     let%lwt value = fetch "self" in
     check string "value" "local"
       Yojson.Safe.Util.(member "name" value |> to_string) ;
     let fails name request =
       let%lwt result = Lwt_result.catch request in
       check bool name true (Result.is_error result) ;
       Lwt.return_unit
     in
     let%lwt () = fails "missing record" (fun () -> fetch "other") in
     let%lwt () = Data_store.deactivate_actor own_did db in
     fails "deactivated account" (fun () -> fetch "self") )

(* if spaces are off, clients can tell, whoever they are and whatever they send, but can
   still use another service's *)
let test_spaces db =
  let answer headers handle method_ =
    let%lwt response =
      Dream.request ~method_ ~target:"/xrpc/com.atproto.space.test" ~headers
        "not json"
      |> handle
    in
    let%lwt body = Dream.body response in
    let body = if body = "" then `Null else Yojson.Safe.from_string body in
    Lwt.return
      ( Dream.status_to_int (Dream.status response)
      , Yojson.Safe.Util.(
          body |> member "error" |> to_string_option |> Option.value ~default:"" )
      )
  in
  let jwt = fst (Jwt.generate_jwt did) in
  let signed_in = [("Authorization", "Bearer " ^ jwt)] in
  let proxied = ("atproto-proxy", "did:web:proxy.invalid#test_service") in
  cache_did "did:web:proxy.invalid" ~service_endpoint:"http://127.0.0.1:1" ;
  Lwt_list.iter_s
    (fun (method_, (handler : Xrpc.init -> Dream.response Lwt.t)) ->
      let answer headers handle = answer headers handle method_ in
      let handle req = handler {req; db} in
      if Env.spaces_enabled then (
        let%lwt status, _ = answer [] handle in
        check bool "on" true (status < 500) ;
        Lwt.return_unit )
      else
        let%lwt () =
          Lwt_list.iter_s
            (fun headers ->
              let%lwt found = answer headers handle in
              check (pair int string) "off" (501, "MethodNotImplemented") found ;
              Lwt.return_unit )
            [[]; signed_in]
        in
        let headers = proxied :: signed_in in
        let%lwt unknown = answer headers (Xrpc.service_proxy_handler db) in
        let%lwt found = answer headers handle in
        check (pair int string) "like a method that isn't here" unknown found ;
        check bool "passed on" true (fst found <> 501) ;
        Lwt.return_unit )
    Api.Space_.
      [ (`POST, CreateSpace.handler)
      ; (`POST, UpdateSpace.handler)
      ; (`POST, DeleteSpace.handler)
      ; (`GET, GetSpace.handler)
      ; (`GET, ListSpaces.handler)
      ; (`POST, CreateRecord.handler)
      ; (`POST, PutRecord.handler)
      ; (`POST, DeleteRecord.handler)
      ; (`POST, ApplyWrites.handler)
      ; (`POST, ClearRecords.handler)
      ; (`GET, GetRecord.handler)
      ; (`GET, ListRecords.handler)
      ; (`GET, GetBlob.handler)
      ; (`GET, ListBlobs.handler)
      ; (`GET, GetLatestCommit.handler)
      ; (`GET, ListRepoOps.handler)
      ; (`GET, GetRepo.handler)
      ; (`GET, GetDelegationToken.handler)
      ; (`POST, AuthorizeSpaceSync.handler)
      ; (`POST, ImportRepo.handler)
      ; (`GET, ExportSpaceMeta.handler)
      ; (`POST, ImportSpaceMeta.handler)
      ; (`GET, ListWriters.handler)
      ; (`POST, RemoveWriter.handler)
      ; (`POST, NotifyRepoUpdate.handler)
      ; (`POST, NotifyCredentialsRevoked.handler)
      ; (`POST, Api.Memberspace.PutMembers.handler)
      ; (`POST, Api.Memberspace.RemoveMembers.handler)
      ; (`GET, Api.Memberspace.ListMembers.handler) ]

let () =
  Mirage_crypto_rng_unix.use_default () ;
  run "access control"
    [ ( "service tokens"
      , [ ( "aren't account access"
          , `Quick
          , with_db test_service_token_is_not_account_access )
        ; ( "aren't available for protected methods"
          , `Quick
          , with_db test_protected_methods )
        ; ( "are only for valid method names"
          , `Quick
          , with_db test_service_auth_method_names )
        ; ( "still work for uploadBlob"
          , `Quick
          , with_db test_upload_with_service_token ) ] )
    ; ( "scopes"
      , [ ("deactivateAccount", `Quick, with_db test_deactivate_scope)
        ; ("importRepo", `Quick, with_db test_import_scope)
        ; ("uploadBlob", `Quick, with_db test_upload_scopes)
        ; ("preferences", `Quick, with_db test_preferences_scope)
        ; ("account:status expands", `Quick, test_status_scope_expands)
        ; ( "account actions aren't available to apps"
          , `Quick
          , with_db test_not_available_to_apps ) ] )
    ; ("sign in", [("with any letter case", `Quick, with_db test_sign_in_name)])
    ; ( "emailed codes"
      , [ ("have one purpose", `Quick, with_db test_codes_have_one_purpose)
        ; ("change a confirmed address", `Quick, with_db test_email_update_code)
        ] )
    ; ( "importRepo"
      , [ ( "can be tried again when the directory is down"
          , `Quick
          , with_db test_import_without_directory ) ] )
    ; ( "createAccount"
      , [ ( "needs proof of did ownership"
          , `Quick
          , with_db test_create_account_with_did )
        ; ( "explains a failed migration"
          , `Quick
          , with_db test_migration_without_proof ) ] )
    ; ( "user-chosen hosts"
      , [("aren't private", `Quick, with_db test_user_chosen_hosts)] )
    ; ( "dids from requests"
      , [ ("are checked", `Quick, test_did_file_names)
        ; ("have short keys", `Quick, test_key_length) ] )
    ; ("spaces", [("can be off", `Quick, with_db test_spaces)])
    ; ( "proxy"
      , [ ("destinations", `Quick, with_db test_proxy_destinations)
        ; ("nothing is sent", `Quick, test_nothing_is_sent)
        ; ("public addresses", `Quick, test_public_addresses)
        ; ("keeps the port", `Quick, test_service_proxy_uri)
        ; ("response headers", `Quick, test_forwarded_headers) ] )
    ; ( "outbound requests"
      , [ ("read a response", `Quick, test_fetch)
        ; ("give up on endless responses", `Quick, test_endless_response)
        ; ("give up on stalled responses", `Quick, test_stalled_response)
        ; ("give up on idle responses", `Quick, test_idle_response)
        ; ("report malformed responses", `Quick, test_malformed_response)
        ; ("report responses that are cut off", `Quick, test_cut_off_response)
        ; ("get an early answer", `Quick, test_early_answer)
        ; ("aren't made after a slow lookup", `Quick, test_slow_lookup)
        ; ("aren't made for our own records", `Quick, test_own_records) ] ) ]
