(* apps that take part in deciding who can read a space: the ones that prove who they are,
   and the ones that manage a space. unlike in most tests, they're on this machine *)

open Alcotest
open Pegasus
open Lwt.Infix
open Space_requests
module Client_keys = Oauth.Client_keys
let count_requests path =
  List.length (List.filter (fun req -> path_of req = path) !requests)

let with_db f =
  with_db (fun db ->
      Hashtbl.reset answers ;
      requests := [] ;
      Ttl_cache.String_cache.clear Client_keys.cache ;
      Ttl_cache.String_cache.clear Client_keys.lookups.settled ;
      publish_key reader_did (k256 reader_key) ;
      publish_key did Env.jwt_key ;
      let%lwt origin = serve () in
      f db origin )

(* asks for a credential, for [reader_did] unless [who] says something else *)
let ask ?(who = Some reader_did) ?attestation db space =
  let token =
    Option.map
      (fun iss ->
        if iss = did then delegation ~iss ~signing_key:Env.jwt_key space
        else delegation space )
      who
  in
  let fields =
    Option.to_list attestation
    |> List.map (fun token -> ("clientAttestation", `String token))
  in
  let%lwt status, body =
    call ~auth:Anonymous db "authorizeSpaceSync"
      (authorization ?token space fields)
  in
  if status = 200 then Lwt.return (200, "")
  else (
    check bool "has a message" true (String.length (text "message" body) > 5) ;
    Lwt.return (status, text "error" body) )

let result = pair int string

let ok = (200, "")

let expect ?who ?attestation db space what expected =
  ask ?who ?attestation db space >|= check result what expected

(* proof of which app is asking *)

let bad_attestation = (400, "InvalidClientAttestation")

let not_authorized = (400, "AppNotAuthorized")

let p256 key : Kleidos.key = (key, (module Kleidos.P256))

let jwk ?(fields = []) ?kid (key : Kleidos.key) =
  let raw, (module Curve) = Kleidos.derive_pubkey key in
  let raw = Curve.normalize_pubkey_to_raw raw in
  let coordinate i = `String (Jwt.b64_encode (Bytes.sub_string raw i 32)) in
  let crv = if Curve.name = "P256" then "P-256" else "secp256k1" in
  let own =
    [ ("kty", `String "EC")
    ; ("crv", `String crv)
    ; ("x", coordinate 0)
    ; ("y", coordinate 32) ]
    @ Option.fold kid ~none:[] ~some:(fun kid -> [("kid", `String kid)])
  in
  `Assoc
    ( fields
    @ List.filter (fun (name, _) -> not (List.mem_assoc name fields)) own )

let jwks keys = `Assoc [("keys", `List keys)]

let metadata client_id fields =
  `Assoc
    ( [ ("client_id", `String client_id)
      ; ("redirect_uris", strings ["https://app.example.com/"])
      ; ("scope", `String "atproto") ]
    @ fields )

let publish_app client_id fields =
  Hashtbl.replace answers
    (Uri.path (Uri.of_string client_id))
    (respond_json (metadata client_id fields))

let attest ?(kid = Some "1") ?(typ = "atproto-client-attestation+jwt") ?sub ?aud
    ?(life = 60) ~key client_id =
  let now = Util.Time.now_s () in
  Jwt.sign_jwt ~typ ?kid ~signing_key:key
    (`Assoc
       [ ("iss", `String client_id)
       ; ("sub", `String (Option.value sub ~default:client_id))
       ; ("aud", `String (Option.value aud ~default:(did ^ "#atproto_pds")))
       ; ("iat", `Int (now + min 0 life))
       ; ("exp", `Int (now + life))
       ; ("jti", `String (Oauth.Token.next_token_id "")) ] )

let test_attestations db origin =
  let app = origin ^ "/app.json" and other_app = origin ^ "/other.json" in
  let key = p256 (new_key ()) and other_key = k256 reader_key in
  publish_app app [("jwks", jwks [jwk key ~kid:"1"])] ;
  publish_app other_app [("jwks", jwks [jwk other_key ~kid:"1"])] ;
  let%lwt space =
    create_with_policy db (full_policy ~allowed_apps:["a:b"; app] ())
  in
  let%lwt () = put_members db space [(reader_did, true, false)] in
  let expect ?who ?attestation ?(space = space) what expected =
    expect ?who ?attestation db space what expected
  in
  let%lwt () = expect "no app" not_authorized in
  let%lwt () = expect "an app" ok ~attestation:(attest app ~key) in
  let%lwt () = expect "another" ok ~attestation:(attest app ~key) in
  check int "looked up once" 1 (count_requests "/app.json") ;
  let%lwt () =
    expect "one that isn't allowed" not_authorized
      ~attestation:(attest other_app ~key:other_key)
  in
  (* the owner's account is always allowed, but not every app *)
  let%lwt () = expect ~who:(Some did) "the owner" not_authorized in
  let%lwt () =
    expect ~who:(Some did) "the owner's app" ok ~attestation:(attest app ~key)
  in
  (* who can't read it doesn't find out about apps *)
  let%lwt () = expect ~who:None "nobody" not_found in
  let%lwt () =
    expect ~who:None "nobody's app" not_found ~attestation:(attest app ~key)
  in
  (* once *)
  let attestation = attest app ~key in
  let%lwt () = expect "first" ok ~attestation in
  let%lwt () = expect "again" bad_attestation ~attestation in
  let bad =
    [ ("empty", "")
    ; ("garbage", "a.b.c")
    ; ("another app's key", attest app ~key:other_key)
    ; ("another key", attest app ~key:(p256 (new_key ())))
    ; ("an unknown key", attest app ~key ~kid:(Some "2"))
    ; ( "for another authority"
      , attest app ~key ~aud:(other_did ^ "#atproto_pds") )
    ; ("for no service", attest app ~key ~aud:did)
    ; ("about another app", attest other_app ~key:other_key ~sub:app)
    ; ("expired", attest app ~key ~life:(-60))
    ; ("for too long", attest app ~key ~life:7200)
    ; ("another type", attest app ~key ~typ:"JWT")
    ; ("a delegation token", delegation space)
    ; ("an app that isn't there", attest (origin ^ "/missing.json") ~key) ]
    @ List.map
        (fun client_id -> ("an app called " ^ client_id, attest client_id ~key))
        [ "app"
        ; "/app.json"
        ; "http://"
        ; "http://["
        ; "http://127.0.0.1:x/app.json"
        ; "file:///etc/passwd"
        ; "ftp://127.0.0.1/app.json"
        ; "http://app.invalid/app.json"
        ; reader_did
        ; app ^ "#a"
        ; app ^ "?a"
        ; "http://user@" ^ String.sub app 7 (String.length app - 7) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, attestation) -> expect what bad_attestation ~attestation)
      bad
  in
  (* some can't be a client id at all, so those aren't even looked up *)
  let is_known client_id =
    Option.is_some
      (Ttl_cache.String_cache.get Client_keys.lookups.settled client_id)
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (client_id, looked_up) ->
        let%lwt () =
          expect "another" bad_attestation ~attestation:(attest client_id ~key)
        in
        check bool
          ( "looked up: "
          ^ String.sub client_id 0 (Int.min 50 (String.length client_id)) )
          looked_up (is_known client_id) ;
        Lwt.return_unit )
      (let with_length n =
         origin ^ "/" ^ String.make (n - String.length origin - 1) 'a'
       in
       [ (with_length 2048, true)
       ; (with_length 2049, false)
       ; (String.make 10_000 'a', false)
       ; ("", false)
       ; ("app.json", false)
       ; (reader_did, false)
       ; ("https:", false)
       ; ("https://", false)
       ; ("https:///app.json", false)
       ; ("https:app.json", false)
       ; ("ftp://127.0.0.1/app", false)
       ; (origin ^ "/a\nb", false)
       ; (origin ^ "/a b", false) ] )
  in
  (* a client attestation isn't a delegation token either *)
  let%lwt () =
    refuse_authorization db
      (authorization ~token:(attest app ~key) space [])
      bad_token
  in
  (* it's checked the same way whether or not it matters *)
  let%lwt mine = create_space db "personal" in
  let missing = uri "missing" in
  let%lwt () =
    Lwt_list.iter_s
      (fun space ->
        let%lwt () =
          expect ~space "a bad one" bad_attestation
            ~attestation:(attest app ~key ~kid:(Some "2"))
        in
        expect ~space "a good one" not_found ~attestation:(attest app ~key) )
      [mine; missing]
  in
  (* all apps, or none *)
  let%lwt () = update db space (full_policy ()) in
  let%lwt () = expect "any app" ok in
  let%lwt () =
    expect "any app that says who it is" ok ~attestation:(attest app ~key)
  in
  let%lwt () = update db space (full_policy ~allowed_apps:[] ()) in
  let%lwt () = expect "none" not_authorized ~attestation:(attest app ~key) in
  let%lwt () =
    update db space (full_policy ~public_read:true ~allowed_apps:[app] ())
  in
  let%lwt () = expect ~who:None "public, no app" not_authorized in
  expect ~who:None "public" ok ~attestation:(attest app ~key)

(* managing apps *)

let manager = "did:web:manager.invalid"

let check_access = "/xrpc/com.atproto.managedspace.checkAccess"

let publish_manager_at ?(did = manager) ?(id = "#forum") endpoint =
  `Assoc
    [ ("id", `String did)
    ; ( "service"
      , `List
          [ `Assoc
              [ ("id", `String "#other")
              ; ("type", `String "Other")
              ; ("serviceEndpoint", `String "http://127.0.0.1:1") ]
          ; `Assoc
              [ ("id", `String id)
              ; ("type", `String "Forum")
              ; ("serviceEndpoint", endpoint) ] ] ) ]
  |> Id_resolver.Did.Document.of_yojson |> Result.get_ok
  |> Ttl_cache.String_cache.set Id_resolver.Did.cache did

let publish_manager ?did ?id endpoint =
  publish_manager_at ?did ?id (`String endpoint)

let answer ?(status = `OK) read write =
  Hashtbl.replace answers check_access
    (respond ~status
       (Json.to_string (`Assoc [("read", `Bool read); ("write", `Bool write)])) )

let test_managing_app db origin =
  publish_manager origin ;
  let%lwt space = create_with_policy db (managed_policy []) in
  let expect ?who ?attestation what expected =
    expect ?who ?attestation db space what expected
  in
  let asked () = count_requests check_access in
  answer true false ;
  let%lwt () = expect "allowed" ok in
  check int "asked" 1 (asked ()) ;
  let req = List.hd !requests in
  check
    (list (pair string string))
    "what it's asked"
    [("repo", reader_did); ("space", space)]
    (List.sort compare (Dream.all_queries req)) ;
  let token =
    match Dream.header req "Authorization" with
    | Some header when String.starts_with ~prefix:"Bearer " header ->
        String.sub header 7 (String.length header - 7)
    | _ ->
        fail "no token"
  in
  let _, claims =
    Result.get_ok
      (Jwt.verify_jwt token ~pubkey:(Kleidos.derive_pubkey Env.jwt_key))
  in
  check (list string) "who's asking"
    [did; manager ^ "#forum"; "com.atproto.managedspace.checkAccess"]
    (List.map (fun name -> text name claims) ["iss"; "aud"; "lxm"]) ;
  let expires_in =
    Json.Util.(to_int (Json.Util.member "exp" claims)) - Util.Time.now_s ()
  in
  check bool "not for long" true (expires_in > 0 && expires_in <= 300) ;
  (* every time *)
  answer false true ;
  let%lwt () = expect "refused" not_found in
  let%lwt () = expect ~who:None "refused without an account" not_found in
  check
    (list (pair string string))
    "no account"
    [("space", space)]
    (Dream.all_queries (List.hd !requests)) ;
  let%lwt body =
    call ~auth:Anonymous db "authorizeSpaceSync" (authorization space [])
  in
  let%lwt missing =
    call ~auth:Anonymous db "authorizeSpaceSync"
      (authorization (uri "missing") [])
  in
  check bool "the same as if it didn't exist" true (body = missing) ;
  let before = asked () in
  let%lwt () = expect ~who:(Some did) "the owner" ok in
  check int "doesn't have to ask" before (asked ()) ;
  answer true true ;
  let%lwt () = expect ~who:None "allowed without an account" ok in
  (* it gets to know the app, if that's certain *)
  let app = origin ^ "/app.json" and key = p256 (new_key ()) in
  publish_app app [("jwks", jwks [jwk key ~kid:"1"])] ;
  let%lwt () = expect "with an app" ok ~attestation:(attest app ~key) in
  check
    (list (pair string string))
    "the app too"
    [("clientId", app); ("repo", reader_did); ("space", space)]
    (List.sort compare (Dream.all_queries (List.hd !requests))) ;
  let before = asked () in
  let%lwt () =
    expect "with a bad attestation" bad_attestation
      ~attestation:(attest app ~key ~kid:(Some "2"))
  in
  let%lwt () = ask db (uri "missing") >|= check result "missing" not_found in
  check int "nothing to ask" before (asked ()) ;
  Lwt.return_unit

let test name f = test_case name `Quick (with_db f)

let () =
  run "space apps"
    [ ( "attestations"
      , [ test "which app" test_attestations
        ] )
    ; ( "managing apps"
      , [ test "asking" test_managing_app
        ] ) ]
