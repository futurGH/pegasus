open Alcotest
open Pegasus
open Yojson.Safe.Util

let did = "did:plc:oauthsessiontest"

let client_id = "https://client.invalid/metadata.json"

let jwk =
  let key, _ = Env.jwt_pubkey in
  let raw = Kleidos.K256.normalize_pubkey_to_raw key in
  Oauth.Dpop.
    { crv= "secp256k1"
    ; kty= "EC"
    ; x= Jwt.b64_encode (Bytes.sub_string raw 0 32)
    ; y= Jwt.b64_encode (Bytes.sub_string raw 32 32) }

let jkt = Oauth.Dpop.compute_jwk_thumbprint jwk

let dpop ~method_ ~target ?token () =
  let header =
    `Assoc
      [ ("typ", `String "dpop+jwt")
      ; ("alg", `String "ES256K")
      ; ("jwk", Oauth.Dpop.ec_jwk_to_yojson jwk) ]
  in
  let claims =
    [ ("jti", `String (Oauth.Token.next_token_id "proof-"))
    ; ("htm", `String method_)
    ; ("htu", `String (Env.host_endpoint ^ target))
    ; ("iat", `Int (Util.Time.now_s ()))
    ; ("nonce", `String (Oauth.Dpop.next_nonce ())) ]
    @
    match token with
    | None ->
        []
    | Some token ->
        [ ( "ath"
          , `String
              Digestif.SHA256.(
                digest_string token |> to_raw_string |> Jwt.b64_encode ) ) ]
  in
  let input =
    Jwt.b64_encode (Yojson.Safe.to_string header)
    ^ "."
    ^ Jwt.b64_encode (Yojson.Safe.to_string (`Assoc claims))
  in
  input ^ "."
  ^ Jwt.b64_encode
      (Bytes.to_string
         (Kleidos.sign ~privkey:Env.jwt_key ~msg:(Bytes.of_string input)) )

(* of the database that a test uses *)
let db_path = ref ""

let with_db f () =
  let path = Filename.temp_file "pegasus-oauth-test" ".db" in
  db_path := path ;
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     Lwt.finalize
       (fun () ->
         let%lwt () = Migrations.run_migrations Data_store db in
         let%lwt () =
           Data_store.create_actor db ~did ~handle:"oauth-test.invalid"
             ~email:"test@example.invalid" ~password:"test-only"
             ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
             ~kem_key:
               Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
         in
         f db )
       (fun () ->
         let%lwt () = Util.Sqlite.close db in
         List.iter
           (fun suffix ->
             try Sys.remove (path ^ suffix) with Sys_error _ -> () )
           [""; "-wal"; "-shm"] ;
         Lwt.return_unit ) )

let post_token db fields =
  let target = "/oauth/token" in
  let req =
    Dream.request ~method_:`POST ~target
      ~headers:
        [ ("Content-Type", "application/json")
        ; ("DPoP", dpop ~method_:"POST" ~target ()) ]
      (Yojson.Safe.to_string
         (`Assoc (("client_id", `String client_id) :: fields)) )
  in
  let%lwt response = Api.Oauth_.Token.post_handler {req; db} in
  let%lwt body = Dream.body response in
  Lwt.return
    (Dream.status_to_int (Dream.status response), Yojson.Safe.from_string body)

(* a code for an app that they allowed in *)
let authorize ?(code = "code") db scope =
  let now = Util.Time.now_ms () in
  let request_data =
    `Assoc
      [ ("client_id", `String client_id)
      ; ("response_type", `String "code")
      ; ("redirect_uri", `String "https://client.invalid/callback")
      ; ("scope", `String scope)
      ; ("state", `String "test")
      ; ( "code_challenge"
        , `String
            Digestif.SHA256.(
              digest_string "verifier" |> to_raw_string |> Jwt.b64_encode ) )
      ; ("code_challenge_method", `String "S256") ]
    |> Yojson.Safe.to_string
  in
  let%lwt () =
    Oauth.Queries.insert_par_request db
      { request_id= "request-" ^ code
      ; client_id
      ; request_data
      ; dpop_jkt= Some jkt
      ; client_auth= None
      ; expires_at= now + 60000
      ; created_at= now }
  in
  Oauth.Queries.insert_auth_code db
    { code
    ; request_id= "request-" ^ code
    ; authorized_by= Some did
    ; authorized_at= Some now
    ; authorized_ip= None
    ; authorized_user_agent= None
    ; scope= Some scope
    ; shown_to= Some did
    ; expires_at= now + 60000
    ; used= false }

let exchange ?(code = "code") db =
  post_token db
    [ ("grant_type", `String "authorization_code")
    ; ("code", `String code)
    ; ("redirect_uri", `String "https://client.invalid/callback")
    ; ("code_verifier", `String "verifier") ]

let issue ?code db scope =
  let%lwt () = authorize ?code db scope in
  let%lwt status, response = exchange ?code db in
  check int "authorization code exchange" 200 status ;
  Lwt.return response

(* the status, and the name of the error *)
let access_error db ?(collection = "app.example.allowed") token =
  let target = "/xrpc/com.atproto.repo.createRecord" in
  let req =
    Dream.request ~method_:`POST ~target
      ~headers:
        [ ("Authorization", "DPoP " ^ token)
        ; ("DPoP", dpop ~method_:"POST" ~target ~token ()) ]
      ""
  in
  let%lwt response =
    Xrpc.handler ~auth:OAuth
      (fun ctx ->
        Auth.assert_repo_scope ctx.auth ~collection ~action:Create ;
        Dream.json "{}" )
      {req; db}
  in
  let%lwt body = Dream.body response in
  let error = Yojson.Safe.from_string body |> member "error" in
  (* this is what apps look at *)
  if error = `String "invalid_token" then
    check (option string) "header" (Some {|DPoP error="invalid_token"|})
      (Dream.header response "WWW-Authenticate") ;
  Lwt.return
    (Dream.status_to_int (Dream.status response), to_string_option error)

(* which app a request with a token is from *)
let app_of db token =
  let target = "/xrpc/com.atproto.repo.uploadBlob" in
  let req =
    Dream.request ~method_:`POST ~target
      ~headers:
        [ ("Authorization", "DPoP " ^ token)
        ; ("DPoP", dpop ~method_:"POST" ~target ~token ()) ]
      ""
  in
  let%lwt response =
    Xrpc.handler ~auth:OAuth
      (fun ctx ->
        Option.value (Auth.Verifiers.find_app ctx.req ctx.auth) ~default:"none"
        |> Dream.respond )
      {req; db}
  in
  Dream.body response

let access db ?collection token =
  access_error db ?collection token |> Lwt.map fst

let refresh db token =
  post_token db
    [("grant_type", `String "refresh_token"); ("refresh_token", `String token)]

let rewrite ?(typ = "at+jwt") token replacements =
  let _, claims = Result.get_ok (Jwt.decode_jwt token) in
  let fields =
    to_assoc claims
    |> List.filter (fun (key, _) -> not (List.mem_assoc key replacements))
  in
  Jwt.sign_jwt ~typ ~signing_key:Env.jwt_key
    (`Assoc
       (List.filter (fun (_, value) -> value <> `Null) replacements @ fields) )

let test_large_grants db =
  let scope =
    "atproto repo:app.example.allowed?action=create "
    ^ String.concat " "
        (List.init 400 (fun i ->
             Printf.sprintf "repo:app.example.collection%d?action=create" i ) )
  in
  let%lwt response = issue db scope in
  let access_token = response |> member "access_token" |> to_string in
  let refresh_token = response |> member "refresh_token" |> to_string in
  check bool "large grant" true
    (String.length (response |> member "scope" |> to_string) > 16000) ;
  check bool "token fits ordinary HTTP headers" true
    (String.length access_token < 1024) ;
  let%lwt status = access db access_token in
  check int "granted operation" 200 status ;
  let%lwt status =
    access db ~collection:"app.example.collection399" access_token
  in
  check int "permissions at the end of a large grant" 200 status ;
  let%lwt status = access db ~collection:"app.example.denied" access_token in
  check int "ungranted operation" 401 status ;
  let%lwt status, refreshed = refresh db refresh_token in
  check int "refresh succeeds" 200 status ;
  let new_access = refreshed |> member "access_token" |> to_string in
  check string "permissions survive refresh"
    (response |> member "scope" |> to_string)
    (refreshed |> member "scope" |> to_string) ;
  let%lwt old_status = access db access_token in
  let%lwt new_status = access db new_access in
  check (pair int int) "both access tokens survive rotation" (200, 200)
    (old_status, new_status) ;
  let%lwt reused_status, _ = refresh db refresh_token in
  check int "old refresh token is single use" 400 reused_status ;
  let%lwt () = Oauth.Queries.delete_oauth_tokens_by_client db ~did ~client_id in
  let%lwt status = access db new_access in
  check int "revocation takes effect" 401 status ;
  Lwt.return_unit

(* apps sign out only if the error is invalid_grant *)
let test_ended_sessions db =
  let check_refused name token =
    let%lwt status, body = refresh db token in
    check (pair int string) name (400, "invalid_grant")
      (status, body |> member "error" |> to_string) ;
    Lwt.return_unit
  in
  let%lwt response = issue db "atproto" in
  let token = response |> member "refresh_token" |> to_string in
  let rewrite = rewrite token ~typ:"refresh+jwt" in
  let%lwt () =
    check_refused "expired" (rewrite [("exp", `Int (Util.Time.now_s () - 1))])
  in
  let%lwt () = check_refused "not a token" "not a token" in
  let%lwt () = check_refused "unknown" (rewrite [("jti", `String "other")]) in
  let set_expires_at at =
    Util.Sqlite.use_pool db (fun conn ->
        Migrations.execute_raw conn
          (Printf.sprintf "UPDATE oauth_tokens SET session_expires_at = %d" at) )
  in
  let%lwt () = set_expires_at 0 in
  let%lwt () = check_refused "expired session" token in
  let%lwt () = set_expires_at (Util.Time.now_ms () + Util.Time.hour) in
  let%lwt () = Oauth.Queries.delete_oauth_tokens_by_client db ~did ~client_id in
  let%lwt () = check_refused "revoked" token in
  (* but not for a mistake in the request *)
  let%lwt status, body =
    post_token db [("grant_type", `String "refresh_token")]
  in
  check (pair int string) "no token" (400, "InvalidRequest")
    (status, body |> member "error" |> to_string) ;
  Lwt.return_unit

(* if the clock was wrong when the account was created, tokens can look older than it.
   that's fine for the ones with a session in the database *)
let test_clock_change db =
  let execute sql =
    Util.Sqlite.use_pool db (fun conn -> Migrations.execute_raw conn sql)
  in
  let scope = "atproto repo:app.example.allowed?action=create" in
  let%lwt response = issue db scope in
  let get name = response |> member name |> to_string in
  let earlier = [("iat", `Int (Util.Time.now_s () - 10))] in
  let refresh_token =
    rewrite (get "refresh_token") earlier ~typ:"refresh+jwt"
  in
  let%lwt () =
    execute
      (Printf.sprintf "UPDATE oauth_tokens SET refresh_token = '%s'"
         refresh_token )
  in
  let check_access name token =
    let%lwt status = access db token in
    check int name 200 status ; Lwt.return_unit
  in
  let%lwt () =
    check_access "access token" (rewrite (get "access_token") earlier)
  in
  (* without what changing this later does *)
  let%lwt () = execute "DROP TRIGGER end_sessions" in
  let%lwt () =
    execute
      (Printf.sprintf "UPDATE actors SET created_at = %d"
         (Util.Time.now_ms () + Util.Time.hour) )
  in
  let%lwt () = check_access "wrong clock" (get "access_token") in
  let%lwt status, response = refresh db refresh_token in
  check int "refresh token" 200 status ;
  check_access "refreshed" (response |> member "access_token" |> to_string)

(* everyone is signed out at every point of a request. in the end, nobody is signed in *)
let test_sign_out_meanwhile db =
  let count = ref 0 in
  (* returns what's left to do after the change *)
  let try_ name ~prepare =
    let%lwt requests =
      Meanwhile.start_all !db_path ~prepare:(fun _ ->
          incr count ;
          prepare (Printf.sprintf "code%d" !count) )
    in
    check bool (name ^ " was stopped") true (List.length requests > 3) ;
    let finish ({uses; is_answered; go_on} : _ Meanwhile.stopped) =
      let name = Printf.sprintf "%s, %d" name uses in
      let%lwt status, response = go_on () in
      if is_answered then check int (name ^ " works") 200 status ;
      let%lwt () =
        if status = 200 then (
          let get key = response |> member key |> to_string in
          let%lwt status = access db (get "access_token") in
          check int (name ^ ": access") 401 status ;
          let%lwt status, body = refresh db (get "refresh_token") in
          check (pair int string) (name ^ ": refresh") (400, "invalid_grant")
            (status, body |> member "error" |> to_string) ;
          Lwt.return_unit )
        else (
          check int (name ^ ": refused") 400 status ;
          Lwt.return_unit )
      in
      let%lwt sessions = Oauth.Queries.get_oauth_tokens_by_did db did in
      check int (name ^ ": nothing is left") 0 (List.length sessions) ;
      Lwt.return_unit
    in
    Lwt.return (fun () -> Lwt_list.iter_s finish requests)
  in
  let%lwt finish_codes =
    try_ "code" ~prepare:(fun code ->
        let%lwt () = authorize ~code db "atproto" in
        Lwt.return (fun db -> exchange ~code db) )
  in
  let%lwt finish_refreshing =
    try_ "refreshing" ~prepare:(fun code ->
        let%lwt response = issue ~code db "atproto" in
        let token = response |> member "refresh_token" |> to_string in
        Lwt.return (fun db -> refresh db token) )
  in
  let%lwt since = Meanwhile.wait_for_second () in
  let%lwt () =
    Util.Sqlite.use_pool db (fun conn ->
        Migrations.execute_raw conn
          (Printf.sprintf "UPDATE actors SET signed_out_at = %d" since) )
  in
  let%lwt () = finish_codes () in
  finish_refreshing ()

let test_compatibility_and_binding db =
  let%lwt response =
    issue db "atproto repo:app.example.allowed?action=create"
  in
  let token = response |> member "access_token" |> to_string in
  (* access-token format used before session references *)
  let legacy =
    rewrite token [("sid", `Null); ("scope", response |> member "scope")]
  in
  let%lwt status = access db legacy in
  check int "legacy token still works" 200 status ;
  let%lwt app = app_of db token in
  check string "app" client_id app ;
  let%lwt app = app_of db legacy in
  check string "app of a legacy token" "" app ;
  let%lwt status, refreshed =
    refresh db (response |> member "refresh_token" |> to_string)
  in
  check int "existing session refreshes" 200 status ;
  let%lwt status =
    access db (refreshed |> member "access_token" |> to_string)
  in
  check int "refreshed token works" 200 status ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, replacements) ->
        let%lwt found = access_error db (rewrite token replacements) in
        check (pair int (option string)) name (401, Some "invalid_token") found ;
        Lwt.return_unit )
      [ ( "session cannot authorize a different user"
        , [("sub", `String "did:plc:other")] )
      ; ( "session must match the proof key"
        , [("cnf", `Assoc [("jkt", `String "other-key")])] )
      ; ( "missing session cannot fall back to embedded scopes"
        , [("sid", `String "missing"); ("scope", response |> member "scope")] )
      ; ("expired access token", [("exp", `Int (Util.Time.now_s () - 1))]) ]
  in
  let%lwt () =
    Util.Sqlite.use_pool db (fun conn ->
        Migrations.execute_raw conn
          "UPDATE oauth_tokens SET dpop_jkt = 'different-session-key'" )
  in
  let%lwt status = access db token in
  check int "session key must match the token and proof" 401 status ;
  let%lwt () =
    Util.Sqlite.use_pool db (fun conn ->
        Migrations.execute_raw conn
          ( "UPDATE oauth_tokens SET session_expires_at = 0, dpop_jkt = '" ^ jkt
          ^ "'" ) )
  in
  let%lwt status = access db token in
  check int "expired session" 401 status ;
  Lwt.return_unit

let test_deleted_account db =
  let create_again () =
    Data_store.create_actor db ~did ~handle:"oauth-test.invalid"
      ~email:"test@example.invalid" ~password:"test-only"
      ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
      ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  let scope = "atproto repo:app.example.allowed?action=create" in
  let%lwt response = issue db scope in
  let get name = response |> member name |> to_string in
  let token, refresh_token = (get "access_token", get "refresh_token") in
  (* the times in tokens are in seconds *)
  let earlier = ("iat", `Int (Util.Time.now_s () - 1)) in
  let legacy =
    rewrite token [earlier; ("sid", `Null); ("scope", `String scope)]
  in
  let check_refused name =
    let%lwt () =
      Lwt_list.iter_s
        (fun (kind, token) ->
          let%lwt status, error = access_error db token in
          check
            (pair int (option string))
            (name ^ ": " ^ kind)
            (401, Some "invalid_token")
            (status, error) ;
          Lwt.return_unit )
        [("access token", token); ("legacy access token", legacy)]
    in
    let%lwt status, body = refresh db refresh_token in
    check (pair int string) (name ^ ": refresh token") (400, "invalid_grant")
      (status, body |> member "error" |> to_string) ;
    Lwt.return_unit
  in
  let%lwt session = Oauth.Queries.get_oauth_token_by_refresh db refresh_token in
  let%lwt () = Data_store.delete_actor did db in
  let%lwt () = check_refused "deleted" in
  (* a request that was still going on *)
  let%lwt () = Oauth.Queries.insert_oauth_token db (Option.get session) in
  let%lwt () = check_refused "deleted, but not its session" in
  let%lwt () = create_again () in
  let%lwt status = access db token in
  check int "created again: access token" 401 status ;
  let%lwt status = access db legacy in
  check int "created again: legacy access token" 401 status ;
  let%lwt status, body =
    refresh db (rewrite refresh_token [earlier] ~typ:"refresh+jwt")
  in
  check (pair int string) "created again: refresh token" (400, "invalid_grant")
    (status, body |> member "error" |> to_string) ;
  let%lwt response = issue ~code:"another" db scope in
  let%lwt status = access db (response |> member "access_token" |> to_string) in
  check int "new session" 200 status ;
  let%lwt status, _ =
    refresh db (response |> member "refresh_token" |> to_string)
  in
  check int "new session refreshes" 200 status ;
  Lwt.return_unit

let () =
  Mirage_crypto_rng_unix.use_default () ;
  (* an app that doesn't have a key *)
  Ttl_cache.String_cache.set Oauth.Client_auth.methods client_id
    Oauth.Client_auth.No_key ;
  run "oauth sessions"
    [ ( "behavior"
      , [ ( "large grants, refresh, revocation"
          , `Quick
          , with_db test_large_grants )
        ; ( "compatibility and session binding"
          , `Quick
          , with_db test_compatibility_and_binding )
        ; ("deleted account", `Quick, with_db test_deleted_account)
        ; ("ended sessions", `Quick, with_db test_ended_sessions)
        ; ("signed out at every step", `Quick, with_db test_sign_out_meanwhile)
        ; ("clock", `Quick, with_db test_clock_change) ] ) ]
