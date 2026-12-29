(* requests that come from a browser: from this server's own pages, and from others *)

open Alcotest
open Pegasus

let did = "did:plc:pagetest"

let other_did = "did:plc:pagetestother"

let host = Env.hostname

let with_db f () =
  let path = Filename.temp_file "pegasus-pages-test" ".db" in
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     Lwt.finalize
       (fun () ->
         let%lwt () = Migrations.run_migrations Data_store db in
         let%lwt () =
           Lwt_list.iter_s
             (fun (did, name) ->
               Data_store.create_actor db ~did ~handle:(name ^ ".invalid")
                 ~email:(name ^ "@example.invalid")
                 ~password:"test-only"
                 ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
                 ~kem_key:
                   Kleidos.P256.(
                     generate_keypair () |> fst |> privkey_to_multikey ) )
             [(did, "page"); (other_did, "other")]
         in
         Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
         let%lwt _ = User_store.connect ~create:true did in
         Data_store.pool := Some db ;
         f db )
       (fun () ->
         Data_store.pool := None ;
         let%lwt () = Caqti_lwt_unix.Pool.drain db in
         List.iter
           (fun suffix ->
             try Sys.remove (path ^ suffix) with Sys_error _ -> () )
           [""; "-wal"; "-shm"] ;
         Lwt.return_unit ) )

(* the answer to someone who's signed in to the website *)
let call db ?(headers = []) ?(body = "") ?(signed_in_as = did) method_ target
    handler =
  let req = Dream.request ~method_ ~target ~headers body in
  let%lwt response =
    Dream.memory_sessions
      (fun req ->
        let%lwt () = Session.log_in_did req signed_in_as in
        handler ({req; db} : Xrpc.init) )
      req
  in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), body)

let form = ("Content-Type", "application/x-www-form-urlencoded")

let json = ("Content-Type", "application/json")

let own_page = [("Origin", "https://" ^ host); ("Sec-Fetch-Site", "same-origin")]

let subdomain =
  [("Origin", "https://blog." ^ host); ("Sec-Fetch-Site", "same-site")]

let other_page =
  [("Origin", "https://other.invalid"); ("Sec-Fetch-Site", "cross-site")]

let api =
  let open Api in
  [ (`POST, "com.atproto.repo.applyWrites", Repo.ApplyWrites.handler)
  ; (`POST, "com.atproto.repo.createRecord", Repo.CreateRecord.handler)
  ; (`POST, "com.atproto.repo.putRecord", Repo.PutRecord.handler)
  ; (`POST, "com.atproto.repo.deleteRecord", Repo.DeleteRecord.handler)
  ; (`POST, "com.atproto.repo.uploadBlob", Repo.UploadBlob.handler)
  ; (`GET, "com.atproto.repo.listMissingBlobs", Repo.ListMissingBlobs.handler)
  ; ( `GET
    , "com.atproto.identity.getRecommendedDidCredentials"
    , Identity.GetRecommendedDidCredentials.handler )
  ; ( `POST
    , "com.atproto.identity.requestPlcOperationSignature"
    , Identity.RequestPlcOperationSignature.handler )
  ; ( `POST
    , "com.atproto.identity.signPlcOperation"
    , Identity.SignPlcOperation.handler )
  ; ( `POST
    , "com.atproto.identity.submitPlcOperation"
    , Identity.SubmitPlcOperation.handler )
  ; (`POST, "com.atproto.identity.updateHandle", Identity.UpdateHandle.handler)
  ; (`GET, "com.atproto.server.getSession", Server.GetSession.handler)
  ; (`GET, "com.atproto.server.getServiceAuth", Server.GetServiceAuth.handler)
  ; ( `GET
    , "com.atproto.server.checkAccountStatus"
    , Server.CheckAccountStatus.handler )
  ; (`POST, "com.atproto.server.confirmEmail", Server.ConfirmEmail.handler)
  ; (`POST, "com.atproto.server.updateEmail", Server.UpdateEmail.handler)
  ; ( `POST
    , "com.atproto.server.requestEmailUpdate"
    , Server.RequestEmailUpdate.handler )
  ; ( `POST
    , "com.atproto.server.requestEmailConfirmation"
    , Server.RequestEmailConfirmation.handler )
  ; ( `POST
    , "com.atproto.server.requestAccountDelete"
    , Server.RequestAccountDelete.handler )
  ; ( `POST
    , "com.atproto.server.deactivateAccount"
    , Server.DeactivateAccount.handler )
  ; (`POST, "com.atproto.server.activateAccount", Server.ActivateAccount.handler)
  ; ( `GET
    , "app.bsky.actor.getPreferences"
    , Proxy.AppBskyActorGetPreferences.handler )
  ; ( `POST
    , "app.bsky.actor.putPreferences"
    , Proxy.AppBskyActorPutPreferences.handler )
  ; (`GET, "app.bsky.feed.getFeed", Proxy.AppBskyFeedGetFeed.handler)
  ; ( `GET
    , "app.example.anything"
    , fun {req; db} -> Xrpc.service_proxy_handler db req )
  ; ( `POST
    , "app.example.anything"
    , fun {req; db} -> Xrpc.service_proxy_handler db req ) ]

(* these take a token *)
let test_api_needs_a_token db =
  Lwt_list.iter_s
    (fun (method_, nsid, handler) ->
      Lwt_list.iter_s
        (fun headers ->
          let body =
            Dream.to_form_urlencoded
              [ ("repo", did)
              ; ("collection", "com.example.record")
              ; ("record", "{}") ]
          in
          let%lwt status, body =
            call db method_ ("/xrpc/" ^ nsid) handler ~body
              ~headers:
                ( [form; ("atproto-proxy", "did:web:service.invalid#service")]
                @ headers )
          in
          check int (nsid ^ " " ^ body) 401 status ;
          Lwt.return_unit )
        [[]; own_page; subdomain; other_page] )
    api

(* the account page has a button for this *)
let test_import db =
  let import ?(headers = []) ?signed_in_as () =
    call db `POST "/xrpc/com.atproto.repo.importRepo" ~body:"not a car" ~headers
      ?signed_in_as Api.Repo.ImportRepo.handler
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, headers) ->
        let%lwt status, body = import ~headers () in
        (* it isn't a car, so getting past the check is a 400 *)
        check int name 400 status ;
        check bool body true (Util.str_contains ~affix:"car stream" body) ;
        Lwt.return_unit )
      [ ("own page", own_page)
      ; ("only an origin", [("Origin", "https://" ^ host)])
      ; ( "another name for this server"
        , [("Origin", "http://localhost:8008"); ("Host", "localhost:8008")] )
      ; ("not from a page", []) ]
  in
  Lwt_list.iter_s
    (fun (name, headers) ->
      let%lwt status, body = import ~headers () in
      check int name 401 status ;
      check bool body true (Util.str_contains ~affix:"InvalidToken" body) ;
      Lwt.return_unit )
    [ ("subdomain", subdomain)
    ; ("another website", other_page)
    ; ("only an origin", [("Origin", "https://blog." ^ host)])
    ; ("hidden origin", [("Origin", "null")])
    ; ("another kind of token", ("Authorization", "x") :: own_page) ]

(* what's wrong with it is in the response *)
let test_invalid_import db =
  let import car =
    call db `POST "/xrpc/com.atproto.repo.importRepo" ~body:car
      ~headers:own_page Api.Repo.ImportRepo.handler
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (commit, expected) ->
        let block = Bytes.of_string commit in
        let cid = Cid.create Dcbor block in
        let%lwt car = Car.blocks_to_car cid (Lwt_seq.return (cid, block)) in
        let%lwt status, body = import (Bytes.to_string car) in
        check int body 400 status ;
        check bool body true (Util.str_contains ~affix:expected body) ;
        Lwt.return_unit )
      [ ("\xa0", "invalid commit")
      ; (String.make 5_001 '\x81' ^ "\x01", "nested more than 5000 levels")
      ; ("\x81", "no more bytes") ]
  in
  Lwt.return_unit

(* the session isn't used if there's a token too *)
let test_import_with_token db =
  let import token =
    call db `POST "/xrpc/com.atproto.repo.importRepo" ~body:"not a car"
      ~headers:(("Authorization", "Bearer " ^ token) :: own_page)
      Api.Repo.ImportRepo.handler
  in
  let%lwt status, body = import "x" in
  check int body 400 status ;
  check bool body false (Util.str_contains ~affix:"car stream" body) ;
  let access, _ = Jwt.generate_jwt did in
  let%lwt status, body = import access in
  check int body 400 status ;
  check bool body true (Util.str_contains ~affix:"car stream" body) ;
  Lwt.return_unit

(* these come with everything except for what apps use *)
let test_page_headers () =
  let headers ?(headers = []) ?(status = `OK) ?(method_ = `GET) ?(from = [])
      target =
    Lwt_main.run
      (let%lwt response =
         Dream.pipeline
           [Xrpc.page_headers_middleware; Xrpc.own_pages_middleware]
           (fun _ -> Dream.respond ~status ~headers "")
           (Dream.request ~method_ ~target ~headers:from "")
       in
       Lwt.return
         ( Dream.headers response "X-Frame-Options"
         , Dream.headers response "Content-Security-Policy" ) )
  in
  let result = pair (list string) (list string) in
  let expected = (["DENY"], ["frame-ancestors 'none'"]) in
  List.iter
    (fun target -> check result target expected (headers target))
    [ "/"
    ; "/account"
    ; "/account/security?x=/xrpc/"
    ; "/oauth/authorize?client_id=x"
    ; "/admin/users"
    ; "//xrpc/"
    ; "/xrpc"
    ; "/missing" ] ;
  check result "error" expected (headers ~status:`Not_Found "/account/x") ;
  check result "form" expected (headers ~method_:`POST "/account/login") ;
  check result "form from another page" expected
    (headers ~method_:`POST ~from:other_page "/account/login") ;
  check result "what a page has already set"
    (["DENY"], ["default-src 'none'"; "frame-ancestors 'none'"])
    (headers "/admin/blobs/view"
       ~headers:
         [ ("X-Frame-Options", "SAMEORIGIN")
         ; ("Content-Security-Policy", "default-src 'none'") ] ) ;
  check result "for apps" ([], ["sandbox"])
    (headers "/xrpc/com.atproto.sync.getBlob"
       ~headers:[("Content-Security-Policy", "sandbox")] )

let own = "https://" ^ host

let origins =
  [ (true, "no headers", [])
  ; (true, "own page", own_page)
  ; (true, "typed address", [("Sec-Fetch-Site", "none")])
  ; (true, "own page without an origin", [("Sec-Fetch-Site", "same-origin")])
  ; ( true
    , "own form with a hidden origin"
    , [("Sec-Fetch-Site", "same-origin"); ("Origin", "null")] )
  ; (true, "older browser", [("Origin", own)])
  ; ( true
    , "older browser, proxy that changes the host"
    , [("Origin", own); ("Host", "127.0.0.1:8008")] )
  ; ( true
    , "other name"
    , [("Origin", "http://localhost:8008"); ("Host", "localhost:8008")] )
  ; ( true
    , "uppercase"
    , [("Origin", "https://pds.invalid"); ("Host", "PDS.invalid")] )
  ; ( true
    , "other name behind a proxy"
    , [("Origin", "https://pds.invalid"); ("Host", "pds.invalid")] )
  ; (false, "subdomain", subdomain)
  ; (false, "another website", other_page)
  ; ( false
    , "another website without an origin"
    , [("Sec-Fetch-Site", "cross-site")] )
  ; (false, "unknown", [("Sec-Fetch-Site", "something-new"); ("Origin", own)])
  ; (false, "older browser, subdomain", [("Origin", "https://blog." ^ host)])
  ; (false, "older browser, http", [("Origin", "http://" ^ host)])
  ; (false, "older browser, other port", [("Origin", own ^ ":8443")])
  ; (false, "older browser, similar name", [("Origin", own ^ ".other.invalid")])
  ; (false, "older browser, hidden origin", [("Origin", "null")]) ]

let test_own_pages () =
  let status method_ target headers =
    Lwt_main.run
      (let req = Dream.request ~method_ ~target ~headers "" in
       let%lwt response =
         Xrpc.own_pages_middleware (fun _ -> Dream.empty `OK) req
       in
       Lwt.return (Dream.status_to_int (Dream.status response)) )
  in
  List.iter
    (fun (is_own, name, headers) ->
      List.iter
        (fun (method_, target) ->
          check int
            (Printf.sprintf "%s: %s %s" name
               (Dream.method_to_string method_)
               target )
            (if is_own then 200 else 403)
            (status method_ target headers) )
        [ (`POST, "/account")
        ; (`POST, "/account/login")
        ; (`POST, "/account/switch")
        ; (`POST, "/account/passkeys/register/verify")
        ; (`POST, "/account/passkeys/login/verify?redirect_url=/xrpc/")
        ; (`DELETE, "/account/passkeys/1")
        ; (`PUT, "/account")
        ; (`POST, "/oauth/authorize")
        ; (`POST, "/oauth/authorize?x=/oauth/token")
        ; (`POST, "/oauth/token/x")
        ; (`POST, "/xrpc")
        ; (`POST, "/")
        ; (`POST, "/admin/users") ] ;
      List.iter
        (fun (method_, target) ->
          check int
            (Printf.sprintf "%s: %s %s" name
               (Dream.method_to_string method_)
               target )
            200
            (status method_ target headers) )
        [ (`GET, "/account")
        ; (`GET, "/oauth/authorize?request_uri=x")
        ; (`HEAD, "/account")
        ; (`OPTIONS, "/oauth/token")
        ; (`POST, "/oauth/token")
        ; (`POST, "/oauth/par")
        ; (`POST, "/oauth/par?x=y")
        ; (`POST, "/xrpc/com.atproto.repo.createRecord")
        ; (`POST, "/xrpc/app.example.anything?x=y") ] )
    origins

(* passkeys *)

let b64url s = Base64.(encode_string ~pad:false ~alphabet:uri_safe_alphabet) s

let sha256 s = Digestif.SHA256.(digest_string s |> to_raw_string)

let client_data type_ challenge =
  Yojson.Safe.to_string
    (`Assoc
       [ ("type", `String type_)
       ; ("challenge", `String (b64url (Base64.decode_exn challenge)))
       ; ("origin", `String Env.host_endpoint)
       ; ("crossOrigin", `Bool false) ] )

let credential_id = "credential"

let credential response =
  Yojson.Safe.to_string
    (`Assoc
       [ ("id", `String (b64url credential_id))
       ; ("type", `String "public-key")
       ; ( "response"
         , `Assoc (List.map (fun (k, v) -> (k, `String (b64url v))) response) )
       ] )

(* what a browser returns when a passkey is made, for a challenge *)
let make_passkey public_key challenge =
  let point = Mirage_crypto_ec.P256.Dsa.pub_to_octets public_key in
  let auth_data =
    String.concat ""
      [ sha256 host
      ; "\x45\x00\x00\x00\x00"
      ; String.make 16 '\x00'
      ; "\x00\x0a"
      ; credential_id
      ; "\xa5\x01\x02\x03\x26\x20\x01\x21\x58\x20"
      ; String.sub point 1 32
      ; "\x22\x58\x20"
      ; String.sub point 33 32 ]
  in
  credential
    [ ( "attestationObject"
      , String.concat ""
          [ "\xa3\x63fmt\x64none\x67attStmt\xa0\x68authData\x58"
          ; String.make 1 (Char.chr (String.length auth_data))
          ; auth_data ] )
    ; ("clientDataJSON", client_data "webauthn.create" challenge) ]

(* what it returns when it's used *)
let use_passkey private_key challenge =
  let auth_data = sha256 host ^ "\x05\x00\x00\x00\x01" in
  let client_data = client_data "webauthn.get" challenge in
  let signature =
    let r, s =
      Mirage_crypto_ec.P256.Dsa.sign ~key:private_key
        (sha256 (auth_data ^ sha256 client_data))
    in
    (* without zeros at the start, except for one if it would be negative *)
    let rec integer s =
      if s.[0] = '\x00' && Char.code s.[1] < 0x80 then
        integer (String.sub s 1 (String.length s - 1))
      else
        let s = if Char.code s.[0] >= 0x80 then "\x00" ^ s else s in
        Printf.sprintf "\x02%c%s" (Char.chr (String.length s)) s
    in
    let content = integer r ^ integer s in
    Printf.sprintf "\x30%c%s" (Char.chr (String.length content)) content
  in
  credential
    [ ("authenticatorData", auth_data)
    ; ("userHandle", did)
    ; ("clientDataJSON", client_data)
    ; ("signature", signature) ]

let get_challenge options =
  Yojson.Safe.(from_string options |> Util.member "challenge" |> Util.to_string)

let request ~challenge ~response =
  Yojson.Safe.to_string
    (`Assoc
       [ ("challenge", `String challenge)
       ; ("response", `String response)
       ; ("name", `String "Test") ] )

let test_passkeys db =
  let private_key, public_key = Mirage_crypto_ec.P256.Dsa.generate () in
  let start_register ?(signed_in_as = did) () =
    let%lwt status, options =
      call db `GET ~signed_in_as
        ("/account/passkeys/register/options?did=" ^ signed_in_as)
        Api.Account_.Passkeys.register_options_handler
    in
    check int "options" 200 status ;
    Lwt.return (get_challenge options)
  in
  let register ?(signed_in_as = did) ~challenge response =
    call db `POST ~signed_in_as
      ("/account/passkeys/register/verify?did=" ^ signed_in_as)
      ~headers:[json]
      ~body:(request ~challenge ~response)
      Api.Account_.Passkeys.register_verify_handler
  in
  let start_login () =
    let%lwt status, options =
      call db `GET "/account/passkeys/login/options"
        Api.Account_.Passkeys.login_options_handler
    in
    check int "options" 200 status ;
    Lwt.return (get_challenge options)
  in
  let log_in ~challenge response =
    call db `POST "/account/passkeys/login/verify" ~headers:[json]
      ~body:(request ~challenge ~response)
      Api.Account_.Passkeys.login_verify_handler
  in
  let count did =
    Passkey.get_credentials_for_user ~did db |> Lwt.map List.length
  in
  (* another account *)
  let%lwt challenge = start_register ~signed_in_as:other_did () in
  let%lwt status, body =
    register ~challenge (make_passkey public_key challenge)
  in
  check int body 400 status ;
  (* another challenge *)
  let%lwt earlier = start_register () in
  let%lwt challenge = start_register () in
  let%lwt status, body =
    register ~challenge (make_passkey public_key earlier)
  in
  check int body 400 status ;
  (* one for signing in *)
  let%lwt challenge = start_login () in
  let%lwt status, body =
    register ~challenge (make_passkey public_key challenge)
  in
  check int body 400 status ;
  (* one that has expired, and the same if it hadn't *)
  let register_after ms =
    let challenge = Base64.encode_string (sha256 (string_of_int ms)) in
    let now = Util.Time.now_ms () in
    let%lwt () =
      Util.Sqlite.use_pool db
      @@ Passkey.Queries.insert_challenge ~challenge ~did:(Some other_did)
           ~challenge_type:"register"
           ~expires_at:(now + Passkey.challenge_expiry_ms - ms)
           ~created_at:(now - ms)
    in
    Lwt.map fst
      (register ~signed_in_as:other_did ~challenge
         (make_passkey public_key challenge) )
  in
  let%lwt status = register_after (Passkey.challenge_expiry_ms + 1) in
  check int "expired" 400 status ;
  let%lwt status = register_after (Passkey.challenge_expiry_ms - 60_000) in
  check int "not yet" 200 status ;
  let%lwt passkeys = Passkey.get_credentials_for_user ~did:other_did db in
  check int "only that one" 1 (List.length passkeys) ;
  let%lwt _ =
    Passkey.delete_credential ~id:(List.hd passkeys).id ~did:other_did db
  in
  let%lwt none = count did in
  check int "no passkeys" 0 none ;
  let%lwt challenge = start_register () in
  let response = make_passkey public_key challenge in
  let%lwt status, body = register ~challenge response in
  check int body 200 status ;
  let%lwt status, body = register ~challenge response in
  check int ("a second time: " ^ body) 400 status ;
  let%lwt one = count did in
  check int "one passkey" 1 one ;
  (* signing in with it *)
  let%lwt earlier = start_login () in
  let%lwt challenge = start_login () in
  let%lwt status, body = log_in ~challenge (use_passkey private_key earlier) in
  check int ("another challenge: " ^ body) 401 status ;
  let%lwt challenge = start_register () in
  let%lwt status, body =
    log_in ~challenge (use_passkey private_key challenge)
  in
  check int ("one for registering: " ^ body) 401 status ;
  let%lwt challenge = start_login () in
  let response = use_passkey private_key challenge in
  let%lwt status, body = log_in ~challenge response in
  check int body 200 status ;
  let%lwt status, body = log_in ~challenge response in
  check int ("a second time: " ^ body) 401 status ;
  let%lwt challenge = start_login () in
  let%lwt status, body = log_in ~challenge response in
  check int ("for the next one: " ^ body) 401 status ;
  Lwt.return_unit

(* json that's nested deeply *)

let levels n = String.make n '[' ^ String.make n ']'

let test_nested_json db =
  let access, _ = Jwt.generate_jwt did in
  let post nsid body handler =
    let start = Unix.gettimeofday () in
    let%lwt status, response =
      call db `POST ("/xrpc/" ^ nsid) ~body
        ~headers:[json; ("Authorization", "Bearer " ^ access)]
        handler
    in
    check bool "answered quickly" true (Unix.gettimeofday () -. start < 1.) ;
    Lwt.return (status, response)
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun depth ->
        let%lwt status, response =
          post "com.atproto.repo.createRecord"
            (Printf.sprintf
               {|{"repo":"%s","collection":"com.example.a","record":{"a":%s}}|}
               did (levels depth) )
            Api.Repo.CreateRecord.handler
        in
        check int response 400 status ;
        check bool response true
          (Util.str_contains ~affix:"nested too deeply" response) ;
        let%lwt status, response =
          post "app.bsky.actor.putPreferences"
            (Printf.sprintf {|{"preferences":[%s]}|} (levels depth))
            Api.Proxy.AppBskyActorPutPreferences.handler
        in
        check int response 400 status ;
        Lwt.return_unit )
      [300; 2_000_000]
  in
  let%lwt status, response =
    post "app.bsky.actor.putPreferences" {|{"preferences":|}
      Api.Proxy.AppBskyActorPutPreferences.handler
  in
  check int ("not json: " ^ response) 400 status ;
  let%lwt status, response =
    post "app.bsky.actor.putPreferences"
      (Printf.sprintf {|{"preferences":[%s]}|} (levels 200))
      Api.Proxy.AppBskyActorPutPreferences.handler
  in
  check int ("deep enough: " ^ response) 200 status ;
  Lwt.return_unit

let () =
  Dream.initialize_log ~enable:false () ;
  List.iter
    (fun name ->
      Rate_limiter.Shared.register ~name ~duration_ms:Util.Time.day
        ~points:1_000 )
    ["repo-write-hour"; "repo-write-day"] ;
  Mirage_crypto_rng_unix.use_default () ;
  run "page requests"
    [ ( "signed in"
      , [ test_case "api needs a token" `Quick (with_db test_api_needs_a_token)
        ; test_case "import" `Quick (with_db test_import)
        ; test_case "import with a token" `Quick
            (with_db test_import_with_token)
        ; test_case "invalid import" `Quick (with_db test_invalid_import) ] )
    ; ( "own pages"
      , [ test_case "requests" `Quick test_own_pages
        ; test_case "headers" `Quick test_page_headers ] )
    ; ("passkeys", [test_case "challenges" `Quick (with_db test_passkeys)])
    ; ("json", [test_case "nested deeply" `Quick (with_db test_nested_json)]) ]
