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
         in
         cache_did did ; f db )
       (fun () ->
         let%lwt () = Caqti_lwt_unix.Pool.drain db in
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

let import db auth =
  call db auth `POST "com.atproto.repo.importRepo" ~body:"not a car"
    Api.Repo.ImportRepo.handler

let upload db auth =
  call db auth `POST "com.atproto.repo.uploadBlob" ~body:"blob"
    ~headers:[("Content-Type", "text/plain")]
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
      [ ( "com.atproto.server.getSession"
        , `GET
        , Api.Server.GetSession.handler )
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
    ; "com.atproto.identity.signPlcOperation" ]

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
  Lwt.return_unit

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
      (* there's no repo to import into, so getting past the check is a 500 *)
      let%lwt status, _ = import db auth in
      check int "allowed" 500 status ;
      Lwt.return_unit )
    [App "atproto account:repo?action=manage"; Bearer access]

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
      ~body:{|{"preferences":[]}|}
      Api.Proxy.AppBskyActorPutPreferences.handler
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
  let%lwt status, _ = get ~headers:[("atproto-proxy", other)] auth in
  check int "that appview requested" 200 status ;
  Lwt.return_unit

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
  (* setting up the repo needs the server's own database, which isn't there in
     tests, so only check that the account was made *)
  let%lwt _, created = create ~token:(token ()) () in
  check bool "did owner's token" true created ;
  Lwt.return_unit

let test_status_scope_expands () =
  check (list string) "survives expansion"
    ["account:status?action=manage"]
    (Lwt_main.run
       (Oauth.Scopes.expand_scopes
          (Oauth.Scopes.of_string "account:status?action=manage") ) )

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
          check bool (service_endpoint ^ ": " ^ body) true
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
    (fun () -> Lwt.wakeup_later stopper () ; Lwt.return_unit)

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
               Util.Http.follow_redirect ~max_redirects:5 ~no_drain:true
                 ~public_only:true
                 (Uri.of_string "https://public.invalid/")
                 ( Http.Response.make ~status:`Found
                     ~headers:
                       (Http.Header.of_list [("location", Uri.to_string uri)])
                     ()
                 , Cohttp_lwt.Body.empty ) )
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
        ; ( "still work for uploadBlob"
          , `Quick
          , with_db test_upload_with_service_token ) ] )
    ; ( "scopes"
      , [ ("deactivateAccount", `Quick, with_db test_deactivate_scope)
        ; ("importRepo", `Quick, with_db test_import_scope)
        ; ("preferences", `Quick, with_db test_preferences_scope)
        ; ("account:status expands", `Quick, test_status_scope_expands) ] )
    ; ( "createAccount"
      , [ ( "needs proof of did ownership"
          , `Quick
          , with_db test_create_account_with_did ) ] )
    ; ( "user-chosen hosts"
      , [("aren't private", `Quick, with_db test_user_chosen_hosts)] )
    ; ( "proxy"
      , [ ("destinations", `Quick, with_db test_proxy_destinations)
        ; ("nothing is sent", `Quick, test_nothing_is_sent)
        ; ("public addresses", `Quick, test_public_addresses) ] ) ]
