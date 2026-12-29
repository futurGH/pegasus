(* how apps are recognized by the keys that they publish, when someone signs in with one and
   for as long as they stay signed in *)

open Alcotest
open Pegasus
open Lwt.Infix
open Space_requests
module Client_auth = Oauth.Client_auth
module Client_keys = Oauth.Client_keys

let count_requests () = List.length !requests

(* as if half a minute had passed, so that something newer can be looked up *)
let wait_a_little () =
  List.iter Ttl_cache.String_cache.clear
    [Client_auth.lookups.settled; Client_keys.lookups.settled]

(* as if ten minutes had passed *)
let look_again () =
  wait_a_little () ;
  Ttl_cache.String_cache.clear Client_auth.methods ;
  Ttl_cache.String_cache.clear Client_keys.cache

let with_db f =
  with_db (fun db ->
      Hashtbl.reset answers ;
      requests := [] ;
      look_again () ;
      let%lwt origin = serve () in
      f db origin )

(* keys *)

let p256 key : Kleidos.key = (key, (module Kleidos.P256))

let jwk ?kid (key : Kleidos.key) =
  let raw, (module Curve) = Kleidos.derive_pubkey key in
  let raw = Curve.normalize_pubkey_to_raw raw in
  let coordinate i = `String (Jwt.b64_encode (Bytes.sub_string raw i 32)) in
  `Assoc
    ( [ ("kty", `String "EC")
      ; ("crv", `String (if Curve.name = "P256" then "P-256" else "secp256k1"))
      ; ("x", coordinate 0)
      ; ("y", coordinate 32) ]
    @ Option.fold kid ~none:[] ~some:(fun kid -> [("kid", `String kid)]) )

let with_keys keys =
  [ ("token_endpoint_auth_method", `String "private_key_jwt")
  ; ("jwks", `Assoc [("keys", `List keys)]) ]

let without_keys = [("token_endpoint_auth_method", `String "none")]

let callback = "https://app.example.com/"

let publish ?(path = "/app.json") origin fields =
  let id = origin ^ path in
  Hashtbl.replace answers path
    (respond_json
       (`Assoc
          ( [ ("client_id", `String id)
            ; ("redirect_uris", strings [callback])
            ; ("scope", `String "atproto") ]
          @ fields ) ) ) ;
  id

(* requests *)

(* sets some of the fields, and leaves out the ones that are null *)
let change changes fields =
  List.filter (fun (name, _) -> not (List.mem_assoc name changes)) fields
  @ changes
  |> List.filter (fun (_, value) -> value <> `Null)

let sign_parts key header claims =
  let encode fields = Jwt.b64_encode (Json.to_string (`Assoc fields)) in
  let input = encode header ^ "." ^ encode claims in
  let signature = Kleidos.sign ~privkey:key ~msg:(Bytes.of_string input) in
  input ^ "." ^ Jwt.b64_encode (Bytes.to_string signature)

let alg_of key = Jwt.alg_of_key (Kleidos.derive_pubkey key)

let device_key = p256 (new_key ())

let dpop ~key target =
  sign_parts key
    [ ("typ", `String "dpop+jwt")
    ; ("alg", `String (alg_of key))
    ; ("jwk", jwk key) ]
    [ ("jti", `String (Oauth.Token.next_token_id "proof-"))
    ; ("htm", `String "POST")
    ; ("htu", `String (Env.host_endpoint ^ target))
    ; ("iat", `Int (Util.Time.now_s ()))
    ; ("nonce", `String (Oauth.Dpop.next_nonce ())) ]

let post db target fields =
  let handler =
    if target = "/oauth/par" then Api.Oauth_.Par.post_handler
    else Api.Oauth_.Token.post_handler
  in
  let req =
    Dream.request ~method_:`POST ~target
      ~headers:
        [ ("Content-Type", "application/x-www-form-urlencoded")
        ; ("DPoP", dpop ~key:device_key target) ]
      (Dream.to_form_urlencoded fields)
  in
  let%lwt response = handler {req; db} in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), parse body)

let assertion ?(header = []) ?(claims = []) ?(kid = "1") ~key client_id =
  let now = Util.Time.now_s () in
  sign_parts key
    (change header [("alg", `String (alg_of key)); ("kid", `String kid)])
    (change claims
       [ ("iss", `String client_id)
       ; ("sub", `String client_id)
       ; ("aud", `String Env.host_endpoint)
       ; ("iat", `Int now)
       ; ("exp", `Int (now + 60))
       ; ("jti", `String (Oauth.Token.next_token_id "")) ] )

let proven token =
  [ ("client_assertion_type", Client_auth.assertion_type)
  ; ("client_assertion", token) ]

let verifier = String.make 43 'v'

let ask ?(proof = []) db client_id =
  post db "/oauth/par"
    ( [ ("client_id", client_id)
      ; ("response_type", "code")
      ; ("redirect_uri", callback)
      ; ("scope", "atproto")
      ; ("state", "state")
      ; ( "code_challenge"
        , Digestif.SHA256.(
            digest_string verifier |> to_raw_string |> Jwt.b64_encode ) )
      ; ("code_challenge_method", "S256") ]
    @ proof )

(* what happens once someone has approved the request on the website *)
let approve db (status, body) =
  check int "request" 201 status ;
  let prefix = String.length Oauth.Constants.request_uri_prefix in
  let uri = text "request_uri" body in
  let code = Oauth.Token.next_token_id "cod-" in
  Oauth.Queries.insert_auth_code db
    { code
    ; request_id= String.sub uri prefix (String.length uri - prefix)
    ; authorized_by= Some did
    ; authorized_at= Some (Util.Time.now_ms ())
    ; authorized_ip= None
    ; authorized_user_agent= None
    ; scope= Some "atproto"
    ; shown_to= Some did
    ; expires_at= Util.Time.now_ms () + Util.Time.minute
    ; used= false }
  >|= fun () -> code

let exchange ?(proof = []) db client_id code =
  post db "/oauth/token"
    ( [ ("grant_type", "authorization_code")
      ; ("code", code)
      ; ("redirect_uri", callback)
      ; ("client_id", client_id)
      ; ("code_verifier", verifier) ]
    @ proof )

let refresh ?(proof = []) db client_id token =
  post db "/oauth/token"
    ( [ ("grant_type", "refresh_token")
      ; ("refresh_token", token)
      ; ("client_id", client_id) ]
    @ proof )

let result = pair int string

let invalid_client = (400, "invalid_client")

let invalid_grant = (400, "invalid_grant")

let invalid_metadata = (400, "invalid_client_metadata")

let unavailable = (502, "temporarily_unavailable")

let check_result what expected (status, body) =
  let error = if status < 300 then "" else text "error" body in
  check result what expected (status, error) ;
  if status >= 300 then
    check bool (what ^ ", has a message") true
      (String.length (text "message" body) > 5) ;
  if List.mem expected [invalid_client; invalid_metadata; unavailable] then
    check string (what ^ ", for libraries") (text "message" body)
      (text "error_description" body)

let token_of what (status, body) =
  check int what 200 status ; text "refresh_token" body

(* a function that proves who the app is, each time anew *)
let prover ?kid ~key client_id () = proven (assertion ?kid ~key client_id)

let sign_in ?(prove = fun () -> []) db client_id =
  let%lwt code = ask db client_id ~proof:(prove ()) >>= approve db in
  exchange db client_id code ~proof:(prove ()) >|= token_of "signed in"

let query db sql =
  Util.Sqlite.use_pool db (fun (module C : Caqti_lwt.CONNECTION) ->
      let open Caqti_request.Infix in
      C.collect_list
        ((Caqti_type.unit ->* Caqti_type.(option string)) ~oneshot:true sql)
        () )

(* tests *)

let ok = (201, "")

(* each signature has a second form that's just as valid. this gives both *)
let signature_forms ~order token =
  let order = Z.of_string order in
  let[@warning "-8"] [header; claims; signature] =
    String.split_on_char '.' token
  in
  let raw = Jwt.b64_decode signature in
  let s =
    String.fold_left
      (fun acc c -> Z.((acc * ~$256) + ~$(Char.code c)))
      Z.zero (String.sub raw 32 32)
  in
  let encode s =
    String.init 32 (fun i ->
        Char.chr
          Z.(to_int (logand (shift_right s (Int.mul 8 (Int.sub 31 i))) ~$255)) )
  in
  List.map
    (fun s ->
      String.concat "."
        [header; claims; Jwt.b64_encode (String.sub raw 0 32 ^ encode s)] )
    [s; Z.sub order s]

let test_assertions db origin =
  let key = p256 (new_key ()) and other = p256 (new_key ()) in
  let koblitz = k256 reader_key in
  let keys = [jwk key ~kid:"1"; jwk koblitz ~kid:"k"] in
  let app = publish origin (with_keys keys) in
  let another =
    publish origin ~path:"/another.json" (with_keys [jwk other ~kid:"1"])
  in
  let expect ?(client_id = app) expected (what, proof) =
    ask db client_id ~proof >|= check_result what expected
  in
  let signed ?header ?claims what =
    (what, proven (assertion ?header ?claims ~key app))
  in
  let claim name value = signed ~claims:[(name, value)] name in
  let header name value = signed ~header:[(name, value)] name in
  let now = Util.Time.now_s () in
  let audiences list = `List (List.map (fun aud -> `String aud) list) in
  let%lwt () =
    Lwt_list.iter_s (expect ok)
      [ signed "as usual"
      ; claim "aud" (audiences ["https://other.invalid"; Env.host_endpoint])
      ; claim "iat" (`Float (float_of_int now +. 0.5))
      ; claim "iat" (`Int (now - 58))
      ; claim "exp" `Null
      ; claim "exp" (`Int (now + (365 * 86400)))
      ; claim "nbf" (`Int now)
      ; header "typ" (`String "JWT")
      ; header "typ" (`String "client-authentication+jwt")
      ; ("k-256", proven (assertion ~kid:"k" ~key:koblitz app)) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, order, token) ->
        signature_forms ~order token
        |> List.mapi (fun i token ->
            (Printf.sprintf "%s signature %d" what i, proven token) )
        |> Lwt_list.iteri_s (fun i request ->
            (* they're the same token *)
            expect (if i = 0 then ok else invalid_client) request ) )
      [ ( "p-256"
        , "0xFFFFFFFF00000000FFFFFFFFFFFFFFFFBCE6FAADA7179E84F3B9CAC2FC632551"
        , assertion ~key app )
      ; ( "k-256"
        , "0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141"
        , assertion ~kid:"k" ~key:koblitz app ) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, order, kid, key) ->
        let[@warning "-8"] [_; high_s] =
          signature_forms ~order (assertion ~kid ~key app)
        in
        expect ok (what, proven high_s) )
      [ ( "p-256 with a high s"
        , "0xFFFFFFFF00000000FFFFFFFFFFFFFFFFBCE6FAADA7179E84F3B9CAC2FC632551"
        , "1"
        , key )
      ; ( "k-256 with a high s"
        , "0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141"
        , "k"
        , koblitz ) ]
  in
  let changed =
    match String.split_on_char '.' (assertion ~key app) with
    | [header; _; signature] ->
        let claims =
          List.nth (String.split_on_char '.' (assertion ~key app)) 1
        in
        String.concat "." [header; claims; signature]
    | _ ->
        fail "not a token"
  in
  let good = assertion ~key app in
  let%lwt () =
    Lwt_list.iter_s (expect invalid_client)
      ( [ ("nothing", [])
        ; ( "only a type"
          , [("client_assertion_type", Client_auth.assertion_type)] )
        ; ("no type", [("client_assertion", good)])
        ; ( "another type"
          , [ ( "client_assertion_type"
              , "urn:ietf:params:oauth:client-assertion-type:saml2-bearer" )
            ; ("client_assertion", good) ] )
        ; ("empty", proven "")
        ; ("not a token", proven "a.b.c")
        ; ("two parts", proven "a.b")
        ; ("unsigned", proven (Filename.remove_extension good ^ "."))
        ; ("changed", proven changed)
        ; ("signed with another key", proven (assertion ~key:other app))
        ; ("another app's", proven (assertion ~key:other another))
        ; ( "signed with the other kind of key"
          , proven (assertion ~kid:"1" ~key:koblitz app) )
        ; ("unknown kid", proven (assertion ~kid:"2" ~key app))
        ; ("wrong alg", proven (assertion ~kid:"k" ~key app)) ]
      @ List.map
          (fun value -> claim "iss" value)
          [`Null; `String another; `List [`String app]]
      @ List.map
          (fun value -> claim "sub" value)
          [`Null; `String another; `String did]
      @ List.map
          (fun value -> claim "aud" value)
          [ `Null
          ; `String "https://other.invalid"
          ; `String (Env.host_endpoint ^ "/")
          ; `String (Env.host_endpoint ^ "/oauth/token")
          ; `String Env.did
          ; `List []
          ; audiences ["https://other.invalid"]
          ; `List [audiences [Env.host_endpoint]] ]
      @ List.map
          (fun value -> claim "iat" value)
          [ `Null
          ; `Int (now - 70)
          ; `Int (now + 30)
          ; `Int max_int
          ; `Int min_int
          ; `Float 1e300
          ; `Intlit "99999999999999999999999"
          ; `String (string_of_int now) ]
      @ List.map
          (fun value -> claim "exp" value)
          [`Int (now - 10); `Int 0; `String "never"; `Bool true]
      @ List.map
          (fun value -> claim "nbf" value)
          [`Int (now + 30); `String "now"]
      @ List.map (fun value -> claim "jti" value) [`Null; `String ""; `Int 1]
      @ List.map
          (fun value -> header "kid" value)
          [`Null; `String ""; `Int 1; `List [`String "1"]]
      @ List.map
          (fun value -> header "alg" value)
          [ `Null
          ; `String "none"
          ; `String "HS256"
          ; `String "ES384"
          ; `String "ES256K" ]
      @ [header "crit" (strings ["exp"]); header "crit" (`List [])]
      @ List.map (fun typ -> header "typ" (`String typ)) Jwt.other_token_types
      )
  in
  (* once *)
  let%lwt () = expect ok ("first", proven good) in
  let%lwt () = expect invalid_client ("again", proven good) in
  let same_jti = [("jti", `String "a")] in
  let%lwt () = expect ok (signed "an id" ~claims:same_jti) in
  let%lwt () = expect invalid_client (signed "the same" ~claims:same_jti) in
  let%lwt () =
    expect ok ~client_id:another
      ( "the same from another app"
      , proven (assertion ~key:other another ~claims:same_jti) )
  in
  let token = proven (assertion ~key app) in
  Lwt_list.map_p (fun _ -> ask db app ~proof:token) (List.init 10 ignore)
  >|= List.filter (fun (status, _) -> status = 201)
  >|= List.length >|= check int "ten at once" 1

(* what apps publish *)
let test_clients db origin =
  let key = p256 (new_key ()) in
  let expect ?(is_proven = false) what fields expected =
    let app = publish origin fields in
    look_again () ;
    let proof = if is_proven then proven (assertion ~key app) else [] in
    let%lwt ((_, body) as response) = ask db app ~proof in
    check_result what expected response ;
    if fst expected >= 400 then
      check bool (what ^ ", isn't long") true
        (String.length (text "message" body) < 1000) ;
    Lwt.return_unit
  in
  let auth_method name = [("token_endpoint_auth_method", `String name)] in
  let keys = with_keys [jwk key ~kid:"1"] in
  let%lwt () = expect "without a key" without_keys ok in
  let%lwt () =
    expect "doesn't need to prove it" ~is_proven:true without_keys ok
  in
  let%lwt () = expect "with a key" ~is_proven:true keys ok in
  let%lwt () = expect "with a key, not proven" keys invalid_client in
  let%lwt () = expect "no keys" ~is_proven:true (with_keys []) invalid_client in
  let%lwt () =
    expect "only another key" ~is_proven:true
      (with_keys [jwk (p256 (new_key ())) ~kid:"1"])
      invalid_client
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, fields) ->
        expect what ~is_proven:true
          (fields @ List.remove_assoc "token_endpoint_auth_method" keys)
          (400, "invalid_client_metadata") )
      [ ("not said", [])
      ; ("a password", auth_method "client_secret_basic")
      ; ("in capitals", auth_method "PRIVATE_KEY_JWT")
      ; ("empty", auth_method "") ]
  in
  (* at another address *)
  let elsewhere =
    auth_method "private_key_jwt"
    @ [("jwks_uri", `String (origin ^ "/keys.json"))]
  in
  let%lwt () =
    expect "keys can't be loaded" ~is_proven:true elsewhere unavailable
  in
  Hashtbl.replace answers "/keys.json"
    (respond_json (`Assoc [("keys", `List [jwk key ~kid:"1"])])) ;
  let%lwt () = expect "keys elsewhere" ~is_proven:true elsewhere ok in
  (* what the app has to change, so trying again doesn't help *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, keys) ->
        expect what ~is_proven:true
          (auth_method "private_key_jwt" @ keys)
          invalid_metadata )
      [ ("no jwks", [])
      ; ("jwks is a list", [("jwks", `List [jwk key ~kid:"1"])])
      ; ("jwks without a list", [("jwks", `Assoc [("keys", `Assoc [])])])
      ; ("jwks is empty", [("jwks", `Assoc [])])
      ; ( "too many keys"
        , [ ( "jwks"
            , `Assoc
                [("keys", `List (List.init 101 (fun _ -> jwk key ~kid:"1")))] )
          ] )
      ; ( "too large"
        , [ ( "jwks"
            , `Assoc
                [ ( "keys"
                  , `List [jwk key ~kid:"1"; `String (String.make 70_000 'a')]
                  ) ] ) ] )
      ; ("jwks_uri isn't https", [("jwks_uri", `String "ftp://a.invalid/")])
      ; ("jwks_uri isn't one", [("jwks_uri", `String (String.make 9000 'a'))])
      ; ("jwks_uri is a number", [("jwks_uri", `Int 1)]) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, answer, expected) ->
        Hashtbl.replace answers "/keys.json" answer ;
        expect ("keys: " ^ what) ~is_proven:true elsewhere expected )
      [ ("a list", respond "[]", invalid_metadata)
      ; ("not json", respond "<html>", invalid_metadata)
      ; ("text", respond "a" ~content_type:"text/html", unavailable)
      ; ("an error", respond "{}" ~status:`Service_Unavailable, unavailable) ]
  in
  let%lwt () =
    expect "lots of other metadata" ~is_proven:true
      (("policy_uri", `String (String.make 200_000 'a')) :: keys)
      ok
  in
  (* the metadata itself *)
  let app = origin ^ "/app.json" in
  let good = Hashtbl.find answers "/app.json" in
  Hashtbl.replace answers "/good.json" good ;
  let text_of answer = answer (Dream.request "") >>= Dream.body in
  let%lwt json = text_of good in
  Lwt_list.iter_s
    (fun (what, answer) ->
      Hashtbl.replace answers "/app.json" answer ;
      look_again () ;
      ask db app ~proof:(proven (assertion ~key app))
      >|= check_result what invalid_metadata )
    [ ("leads elsewhere", redirect_to (origin ^ "/good.json"))
    ; ("text", respond json ~content_type:"text/plain")
    ; ("no type", fun _ -> Dream.respond json)
    ; ("missing", fun _ -> Dream.empty `Not_Found)
    ; ("not json", respond "<html>") ]

(* what apps publish can be anything, so it can't look like something else in the log *)
let test_log db origin =
  let logged = ref [] in
  let report src _ ~over continue message =
    message (fun ?header:_ ?tags:_ format ->
        Format.kasprintf
          (fun text ->
            if Logs.Src.name src = "pegasus" then logged := text :: !logged ;
            over () ;
            continue () )
          format )
  in
  let reporter = Logs.reporter () and level = Logs.level () in
  Logs.set_reporter {report} ;
  Logs.set_level (Some Logs.Debug) ;
  let restore () =
    Logs.set_reporter reporter ; Logs.set_level level ; Lwt.return_unit
  in
  let key = p256 (new_key ()) in
  let odd = "a\n29.12.26 ERROR \027[31m" in
  let check_answer what (status, body) =
    let message = text "message" body in
    check int what 400 status ;
    check bool (what ^ ", message") true
      ( String.length message < 1000
      && String.for_all (fun c -> c >= ' ' && c <= '~') message )
  in
  let publish_odd odd =
    let%lwt () =
      Lwt_list.iter_s
        (fun (what, fields) ->
          let app = publish origin fields in
          look_again () ;
          ask db app ~proof:(proven (assertion ~key app)) >|= check_answer what )
        [ ( "jwks_uri"
          , [ ("token_endpoint_auth_method", `String "private_key_jwt")
            ; ("jwks_uri", `String odd) ] )
        ; ("grant type", ("grant_types", strings [odd]) :: without_keys)
        ; ("auth method", [("token_endpoint_auth_method", `String odd)]) ]
    in
    let app = origin ^ "/odd.json" in
    Hashtbl.replace answers "/odd.json"
      (respond_json
         (`Assoc
            [ ("client_id", `String app)
            ; ("redirect_uris", strings [callback; "https:" ^ odd; odd])
            ; ("scope", `String "atproto") ] ) ) ;
    ask db app >|= check_answer "redirect_uri"
  in
  Lwt.finalize
    (fun () -> Lwt_list.iter_s publish_odd [odd; odd ^ String.make 50_000 'a'])
    restore
  >|= fun () ->
  check bool "something is logged" true (!logged <> []) ;
  check (list string) "each is one short line" []
    (List.filter
       (fun text -> String.contains text '\n' || String.length text > 1000)
       !logged )

let test_sessions db origin =
  let key = p256 (new_key ()) and next = p256 (new_key ()) in
  let old_key = jwk key ~kid:"1" and next_key = jwk next ~kid:"2" in
  let publish_keys keys =
    look_again () ;
    publish origin (with_keys keys)
  in
  let app = publish_keys [old_key] in
  let prove = prover ~key app and prove_next = prover ~kid:"2" ~key:next app in
  (* a code *)
  let%lwt request = ask db app ~proof:(prove ()) in
  let%lwt stored = query db "SELECT request_data FROM oauth_requests" in
  check bool "assertions aren't kept" false
    (List.exists
       (fun data ->
         Util.str_contains ~affix:"eyJ" (Option.value data ~default:"") )
       stored ) ;
  let%lwt code = approve db request in
  let public = publish origin ~path:"/public.json" without_keys in
  let expect_code ?(code = code) ?(client_id = app) what expected proof =
    exchange db client_id code ~proof >|= check_result what expected
  in
  let%lwt () = expect_code "not proven" invalid_client [] in
  let%lwt () =
    expect_code "with another key" invalid_client
      (proven (assertion ~key:next app))
  in
  let%lwt () =
    expect_code ~client_id:public "as another app" invalid_grant []
  in
  let%lwt () = expect_code "proven" (200, "") (prove ()) in
  let%lwt () = expect_code "again" invalid_grant (prove ()) in
  let%lwt () =
    let%lwt code = ask db public >>= approve db in
    expect_code ~code "another app's code" invalid_grant (prove ())
  in
  let _ = publish_keys [old_key; next_key] in
  let%lwt () =
    let%lwt code = ask db app ~proof:(prove ()) >>= approve db in
    expect_code ~code "went on with another key" invalid_grant (prove_next ())
  in
  (* refreshing *)
  let expect ?(app = app) what expected token proof =
    let%lwt response = refresh db app token ~proof in
    check_result what expected response ;
    if fst expected = 200 then Lwt.return (token_of what response)
    else Lwt.return token
  in
  let good = (200, "") in
  let%lwt token = sign_in db app ~prove in
  let%lwt token = expect "not proven" invalid_client token [] in
  let%lwt token =
    expect "wrong key" invalid_client token (proven (assertion ~key:next app))
  in
  let%lwt token = expect "proven" good token (prove ()) in
  (* the key goes away, and comes back *)
  let _ = publish_keys [next_key] in
  let%lwt token = expect "key removed" invalid_client token (prove ()) in
  let _ = publish_keys [old_key; next_key] in
  let%lwt token = expect "key is back" good token (prove ()) in
  let%lwt sessions = query db "SELECT session_id FROM oauth_tokens" in
  let%lwt token = expect "another key" invalid_grant token (prove_next ()) in
  let%lwt _ = expect "it has ended" invalid_grant token (prove ()) in
  let%lwt left = query db "SELECT session_id FROM oauth_tokens" in
  check int "only this one" (List.length sessions - 1) (List.length left) ;
  let%lwt () =
    let%lwt token = sign_in db app ~prove in
    let _ = publish_keys [jwk key ~kid:"3"] in
    expect "another name" invalid_grant token
      (proven (assertion ~kid:"3" ~key app))
    >|= ignore
  in
  let _ = publish_keys [old_key] in
  let%lwt () =
    let%lwt token = sign_in db app ~prove in
    let _ = publish origin (with_keys [jwk next ~kid:"1"]) in
    wait_a_little () ;
    expect "another key with this name" invalid_grant token
      (proven (assertion ~key:next app))
    >|= ignore
  in
  (* at once *)
  let _ = publish_keys [old_key] in
  let%lwt token = sign_in db app ~prove in
  look_again () ;
  let%lwt results =
    Lwt_list.map_p
      (fun _ -> refresh db app token ~proof:(prove ()))
      (List.init 10 ignore)
  in
  let refreshed, refused =
    List.partition (fun (status, _) -> status = 200) results
  in
  check int "only one is refreshed" 1 (List.length refreshed) ;
  List.iter (check_result "the others" invalid_grant) refused ;
  let%lwt token =
    expect "goes on" good (token_of "" (List.hd refreshed)) (prove ())
  in
  (* it ends while that's going on *)
  look_again () ;
  let answer = Hashtbl.find answers "/app.json" in
  Hashtbl.replace answers "/app.json" (fun req ->
      let%lwt () =
        Oauth.Queries.delete_oauth_tokens_by_client db ~did ~client_id:app
      in
      answer req ) ;
  let%lwt _ = expect "revoked meanwhile" invalid_grant token (prove ()) in
  Lwt.return_unit

(* sessions that are older than the app's key, or that an older version of this started *)
let test_changes db origin =
  let key = p256 (new_key ()) in
  let without () = publish origin without_keys in
  let with_key () = publish origin (with_keys [jwk key ~kid:"1"]) in
  let app = without () in
  let prove = prover ~key app in
  let kept () =
    query db "SELECT client_auth FROM oauth_tokens"
    >|= List.map (Option.value ~default:"")
  in
  let forget () =
    query db "UPDATE oauth_tokens SET client_auth = NULL RETURNING did"
    >|= ignore
  in
  let expect ?(proof = []) what expected token =
    look_again () ;
    let%lwt response = refresh db app token ~proof in
    check_result what expected response ;
    if fst expected = 200 then Lwt.return (token_of what response)
    else Lwt.return token
  in
  let good = (200, "") in
  let%lwt token = sign_in db app in
  let%lwt () = kept () >|= check (list string) "without a key" ["none"] in
  let%lwt token = expect "stays without" good token in
  (* it gets one *)
  let _ = with_key () in
  let%lwt token = expect "has to use it" invalid_grant token in
  let%lwt token = expect "uses it" good token ~proof:(prove ()) in
  let%lwt () =
    kept () >|= List.map String.length >|= check (list int) "stays with it" [43]
  in
  let%lwt token = expect "forgot it" invalid_client token in
  (* its keys can't be used for a while *)
  let _ =
    publish origin [("token_endpoint_auth_method", `String "private_key_jwt")]
  in
  let%lwt token =
    expect "keys are missing" invalid_metadata token ~proof:(prove ())
  in
  (* and stops using it *)
  let _ = without () in
  let%lwt _ = expect "stopped using keys" invalid_grant token in
  let%lwt () = kept () >|= check (list string) "has ended" [] in
  let%lwt () =
    let _ = with_key () in
    let%lwt token = sign_in db app ~prove in
    let _ = without () in
    let%lwt _ =
      expect "still sends an assertion" invalid_grant token ~proof:(prove ())
    in
    let%lwt () = kept () >|= check (list string) "has ended too" [] in
    (* its keys are asked for again before anything else is *)
    look_again () ;
    let _ = with_key () in
    let%lwt token = sign_in db app ~prove in
    let _ = without () in
    wait_a_little () ;
    Ttl_cache.String_cache.clear Client_keys.cache ;
    refresh db app token ~proof:(prove ())
    >|= check_result "noticed by its keys" invalid_grant
  in
  (* from an older version *)
  look_again () ;
  let _ = with_key () in
  let%lwt token = sign_in db app ~prove in
  let%lwt before = kept () in
  let%lwt () = forget () in
  let%lwt token = expect "older, not proven" invalid_grant token in
  let%lwt token = expect "older, proven" good token ~proof:(prove ()) in
  let%lwt () = kept () >|= check (list string) "kept from now on" before in
  let%lwt _ = expect "goes on" good token ~proof:(prove ()) in
  let%lwt _ = query db "DELETE FROM oauth_tokens RETURNING did" in
  let _ = without () in
  let%lwt token = sign_in db app in
  let%lwt () = forget () in
  let%lwt token = expect "older, without a key" good token in
  let%lwt () = kept () >|= check (list string) "kept too" ["none"] in
  (* the older version didn't notice that it got one *)
  let%lwt () = forget () in
  let _ = with_key () in
  let%lwt token = expect "older than the key" invalid_grant token in
  let _ = without () in
  let%lwt token = expect "goes on without" good token in
  (* it's known to have a key, but doesn't anymore *)
  let _ = with_key () in
  let%lwt () = ask db app ~proof:(prove ()) >|= check_result "has one" ok in
  let _ = without () in
  wait_a_little () ;
  refresh db app token >|= check_result "has none again" good

(* nobody gets signed out because an app's website is down, and not everyone can make this
   server send requests *)
let test_lookups db origin =
  let key = p256 (new_key ()) in
  let public = publish origin ~path:"/public.json" without_keys in
  let app = publish origin (with_keys [jwk key ~kid:"1"]) in
  let prove = prover ~key app in
  let%lwt public_token = sign_in db public in
  let%lwt token = sign_in db app ~prove in
  let count = count_requests () in
  let%lwt public_token = refresh db public public_token >|= token_of "one" in
  let%lwt token =
    refresh db app token ~proof:(prove ()) >|= token_of "the other"
  in
  check int "nothing is looked up again" count (count_requests ()) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, request) ->
        look_again () ;
        request () >|= fun (status, _) -> check int what 400 status )
      [ ("unknown code", fun () -> exchange db app "code")
      ; ("unknown token", fun () -> refresh db app "token")
      ; ("another app's token", fun () -> refresh db public token) ]
  in
  check int "nothing at all" count (count_requests ()) ;
  Hashtbl.reset answers ;
  look_again () ;
  let%lwt public_token = refresh db public public_token >|= token_of "down" in
  let%lwt () =
    refresh db app token ~proof:(prove ())
    >|= check_result "keys aren't known" unavailable
  in
  let%lwt _ =
    query db "UPDATE oauth_tokens SET client_auth = NULL RETURNING did"
  in
  let%lwt () =
    refresh db public public_token
    >|= check_result "nothing is known" unavailable
  in
  let _ = publish origin (with_keys [jwk key ~kid:"1"]) in
  let _ = publish origin ~path:"/public.json" without_keys in
  let%lwt () =
    refresh db public public_token >|= check_result "not right away" unavailable
  in
  look_again () ;
  let%lwt _ = refresh db public public_token >|= token_of "back" in
  let%lwt token =
    refresh db app token ~proof:(prove ()) >|= token_of "back, with a key"
  in
  (* their websites are slow. apps don't wait forever for a new token *)
  let%lwt public_token = sign_in db public in
  look_again () ;
  List.iter
    (fun path ->
      let answer = Hashtbl.find answers path in
      Hashtbl.replace answers path (fun req ->
          let%lwt () = Lwt_unix.sleep 0.5 in
          answer req ) )
    ["/public.json"; "/app.json"] ;
  Client_auth.patience := 0.1 ;
  let started = Unix.gettimeofday () in
  let%lwt () =
    Lwt.join
      [ refresh db public public_token >|= token_of "slow" >|= ignore
      ; refresh db app token ~proof:(prove ())
        >|= check_result "slow, with a key" unavailable ]
  in
  check bool "at once" true (Unix.gettimeofday () -. started < 0.4) ;
  let count = count_requests () in
  let%lwt () = Lwt_unix.sleep 0.6 in
  let%lwt _ =
    refresh db app token ~proof:(prove ()) >|= token_of "it has answered"
  in
  check int "it's only asked once" count (count_requests ()) ;
  (* someone who signs in waits for longer *)
  look_again () ;
  let%lwt () = ask db app ~proof:(prove ()) >|= check_result "signs in" ok in
  Client_auth.patience := 2.5 ;
  Lwt.return_unit

let () =
  Mirage_crypto_rng_unix.use_default () ;
  let test name f = (name, `Quick, with_db f) in
  run "client auth"
    [ ( "keys"
      , [ test "assertions" test_assertions
        ; test "clients" test_clients
        ; test "log" test_log
        ; test "sessions" test_sessions
        ; test "changes" test_changes
        ; test "lookups" test_lookups ] ) ]
