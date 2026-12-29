(* apps that take part in deciding who can read a space: the ones that prove who they are,
   and the ones that manage a space. unlike in most tests, they're on this machine *)

open Alcotest
open Pegasus
open Lwt.Infix
open Space_requests
module Client_keys = Oauth.Client_keys
module Lookups = Pegasus.Lookups

(* the server that they're on *)

let answers : (string, Dream.request -> Dream.response Lwt.t) Hashtbl.t =
  Hashtbl.create 10

let requests : Dream.request list ref = ref []

let path_of req = fst (Dream.split_target (Dream.target req))

let serve () =
  let socket = Unix.socket PF_INET SOCK_STREAM 0 in
  Unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) ;
  let port =
    match Unix.getsockname socket with ADDR_INET (_, port) -> port | _ -> 0
  in
  Unix.close socket ;
  Lwt.async (fun () ->
      Util.Http.serve ~interface:"127.0.0.1" ~port (fun req ->
          requests := req :: !requests ;
          match Hashtbl.find_opt answers (path_of req) with
          | Some answer ->
              answer req
          | None ->
              Dream.empty `Not_Found ) ) ;
  let origin = Printf.sprintf "http://127.0.0.1:%d" port in
  let rec wait () =
    try%lwt Lwt.map ignore (Util.Http.fetch (Uri.of_string origin))
    with _ ->
      let%lwt () = Lwt_unix.sleep 0.01 in
      wait ()
  in
  let%lwt () = wait () in
  Lwt.return origin

let respond ?(status = `OK) ?(content_type = "application/json") body _ =
  Dream.respond ~status ~headers:[("Content-Type", content_type)] body

let respond_json json = respond (Json.to_string json)

let redirect_to url _ =
  Dream.respond ~status:`Found ~headers:[("Location", url)] ""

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

(* what apps publish *)
let test_client_keys db origin =
  let app = origin ^ "/app.json" in
  let key = p256 (new_key ()) and other = p256 (new_key ()) in
  let koblitz = k256 reader_key in
  let%lwt space =
    create_with_policy db (full_policy ~public_read:true ~allowed_apps:[app] ())
  in
  let expect ?(signing_key = key) ?(kid = Some "1") what expected =
    Lookups.forget Client_keys.lookups app ;
    expect ~who:None db space what expected
      ~attestation:(attest app ~key:signing_key ~kid)
  in
  let keys_are ?signing_key ?kid what keys expected =
    publish_app app [("jwks", jwks keys)] ;
    expect ?signing_key ?kid what expected
  in
  let good = jwk key ~kid:"1" in
  let%lwt () = keys_are "one" [good] ok in
  let%lwt () =
    keys_are "k-256" [jwk koblitz ~kid:"1"] ok ~signing_key:koblitz
  in
  let%lwt () =
    keys_are "several" [jwk other ~kid:"2"; good; jwk koblitz ~kid:"3"] ok
  in
  let%lwt () = keys_are "nothing" [] bad_attestation in
  let%lwt () = keys_are "one twice" [good; good] bad_attestation in
  let%lwt () =
    keys_are "two with one name" [good; jwk other ~kid:"1"] bad_attestation
  in
  let%lwt () =
    keys_are "others" [jwk other ~kid:"1"; jwk key ~kid:"2"] bad_attestation
  in
  (* without a name, there can only be one *)
  let%lwt () = keys_are "unnamed" [jwk key] ok ~kid:None in
  let%lwt () = keys_are "named" [good] ok ~kid:None in
  let%lwt () = keys_are "asked for by name" [jwk key] bad_attestation in
  let%lwt () =
    keys_are "which one" [good; jwk other ~kid:"2"] bad_attestation ~kid:None
  in
  (* or one for each algorithm, since the token says which one it's for *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (kid, listed) ->
        let keys = [jwk key ?kid:listed; jwk koblitz ?kid:listed] in
        let%lwt () = keys_are "the first" keys ok ~kid in
        let%lwt () = keys_are "the second" keys ok ~kid ~signing_key:koblitz in
        let%lwt () =
          keys_are "a third" keys bad_attestation ~kid ~signing_key:other
        in
        keys_are "one more" (jwk other ?kid:listed :: keys) bad_attestation ~kid )
      [(None, None); (None, Some "1"); (Some "1", Some "1")]
  in
  (* there can't be any number of them *)
  let many ?(kid = string_of_int) n =
    List.init (n - 1) (fun i -> jwk other ~kid:(kid (i + 2))) @ [good]
  in
  let%lwt () = keys_are "a hundred" (many 100) ok in
  let%lwt () = keys_are "one too many" (many 101) bad_attestation in
  let%lwt () =
    keys_are "even if they can't be used"
      (good :: List.init 100 (fun _ -> `Null))
      bad_attestation
  in
  let with_fields fields = jwk key ~kid:"1" ~fields in
  let%lwt () =
    Lwt_list.iter_s
      (fun fields ->
        let key = with_fields fields in
        (* next to one that can't be meant *)
        keys_are (Json.to_string key) [key; jwk other ~kid:"2"] ok )
      [ [("alg", `String "ES256"); ("use", `String "sig")]
      ; [("key_ops", strings ["verify"])]
      ; [("alg", `Null); ("use", `Null); ("key_ops", `Null); ("revoked", `Null)]
      ; [("ext", `Bool true); ("x5c", strings ["a"])] ]
  in
  let zeros = `String (Jwt.b64_encode (String.make 32 '\000')) in
  let%lwt () =
    Lwt_list.iter_s
      (fun fields ->
        let key = with_fields fields in
        keys_are (Json.to_string key) [key] bad_attestation )
      ( List.map
          (fun name -> [(name, `String "AA")])
          ["d"; "p"; "q"; "dp"; "dq"; "qi"; "oth"; "k"; "priv"]
      @ [ [("d", `Null)]
        ; [("alg", `String "ES256K")]
        ; [("alg", `String "ES384")]
        ; [("alg", `Int 1)]
        ; [("use", `String "enc")]
        ; [("use", `List [])]
        ; [("key_ops", strings ["sign"])]
        ; [("key_ops", strings [])]
        ; [("key_ops", `String "verify")]
        ; [("revoked", `Assoc [("revoked_at", `Int 1)])]
        ; [("kid", `Int 1)]
        ; [("kid", strings ["1"])]
        ; [("kty", `String "RSA")]
        ; [("kty", `Null)]
        ; [("crv", `String "P-384")]
        ; [("crv", `String "secp256k1")]
        ; [("x", `String "AA")]
        ; [("x", `String "!")]
        ; [("x", `Null)] (* not on the curve *)
        ; [("y", zeros)]
        ; [("x", zeros); ("y", zeros)] ] )
  in
  let%lwt () = keys_are "not objects" [`Null; `String "a"; `List []; good] ok in
  (* somewhere else *)
  let elsewhere ?(fields = []) () =
    publish_app app (("jwks_uri", `String (origin ^ "/jwks.json")) :: fields)
  in
  let set path answer = Hashtbl.replace answers path answer in
  elsewhere () ;
  let%lwt () = expect "not there" bad_attestation in
  let keys = Json.to_string (jwks [good]) in
  (* the headers count too *)
  let padded more =
    keys ^ String.make ((64 * 1024) + more - String.length keys) ' '
  in
  let sources =
    [ ("as it should be", respond keys, ok)
    ; ( "with a charset"
      , respond keys ~content_type:"Application/JSON ; charset=utf-8"
      , ok )
    ; ("not found", respond keys ~status:`Not_Found, bad_attestation)
    ; ("created", respond keys ~status:`Created, bad_attestation)
    ; ("redirect", redirect_to (origin ^ "/good.json"), bad_attestation)
    ; ("text", respond keys ~content_type:"text/plain", bad_attestation)
    ; ("no type", respond keys ~content_type:"", bad_attestation)
    ; ("empty", respond "", bad_attestation)
    ; ("not json", respond "<html>", bad_attestation)
    ; ("not an object", respond "[]", bad_attestation)
    ; ("no keys", respond "{}", bad_attestation)
    ; ("other keys", respond {|{"keys":{}}|}, bad_attestation)
    ; ( "deep"
      , respond (String.make 200_000 '[' ^ String.make 200_000 ']')
      , bad_attestation )
    ; ("almost too large", respond (padded (-1024)), ok)
    ; ("too large", respond (padded 1), bad_attestation) ]
  in
  set "/good.json" (respond keys) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, answer, expected) ->
        set "/jwks.json" answer ;
        expect ("keys: " ^ what) expected )
      sources
  in
  check int "a redirect isn't followed" 0 (count_requests "/good.json") ;
  set "/jwks.json" (respond keys) ;
  elsewhere () ~fields:[("jwks", jwks [])] ;
  let%lwt () = expect "its own list comes first" bad_attestation in
  elsewhere () ~fields:[("jwks", `Null)] ;
  let%lwt () = expect "which isn't one" ok in
  (* the metadata *)
  let of_app ?(client_id = app) () =
    Json.to_string (metadata client_id [("jwks", jwks [good])])
  in
  set "/good.json" (respond (of_app ())) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, answer, expected) ->
        set "/app.json" answer ;
        expect ("metadata: " ^ what) expected )
      [ ("as it should be", respond (of_app ()), ok)
      ; ( "another app's"
        , respond (of_app ~client_id:(app ^ "?") ())
        , bad_attestation )
      ; ("nobody's", respond (Json.to_string (jwks [good])), bad_attestation)
      ; ("text", respond (of_app ()) ~content_type:"text/html", bad_attestation)
      ; ("redirect", redirect_to (origin ^ "/good.json"), bad_attestation)
      ; ( "an error"
        , respond (of_app ()) ~status:`Internal_Server_Error
        , bad_attestation )
      ; ("not an object", respond "1", bad_attestation)
      ; ( "too large"
        , respond (of_app () ^ String.make (64 * 1024) ' ')
        , bad_attestation )
      ; ( "without keys"
        , respond (Json.to_string (metadata app []))
        , bad_attestation ) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun uri ->
        publish_app app [("jwks_uri", `String uri)] ;
        expect
          ("keys at " ^ String.sub uri 0 (Int.min 50 (String.length uri)))
          bad_attestation )
      [ ""
      ; "/jwks.json"
      ; "https://"
      ; "ftp://127.0.0.1/jwks.json"
      ; "file:///etc/passwd"
      ; origin ^ "/jwks.json?" ^ String.make 2048 'a' ]
  in
  check int "the last one wasn't asked for" 0
    (List.length
       (List.filter
          (fun req -> String.length (Dream.target req) > 2000)
          !requests ) ) ;
  check int "none was followed" 0 (count_requests "/good.json") ;
  (* slow *)
  set "/app.json" (fun req ->
      let%lwt () = Lwt_unix.sleep 2. in
      respond (of_app ()) req ) ;
  Client_keys.timeout := 0.2 ;
  let%lwt () = expect "slow" bad_attestation in
  Client_keys.timeout := 10. ;
  check int "nothing is left" 0 (Hashtbl.length Client_keys.lookups.running) ;
  Lwt.return_unit

(* a new key works at once, but nobody can make this server ask for it all the time *)
let test_changed_keys db origin =
  let app = origin ^ "/app.json" in
  let key = p256 (new_key ()) and next = p256 (new_key ()) in
  let%lwt space = create_with_policy db (full_policy ~public_read:true ()) in
  let count () = count_requests "/app.json" in
  let expect ?(key = key) ?(kid = "1") what expected lookups =
    let%lwt () =
      expect ~who:None db space what expected
        ~attestation:(attest app ~key ~kid:(Some kid))
    in
    check int (what ^ ": lookups") lookups (count ()) ;
    Lwt.return_unit
  in
  publish_app app [("jwks", jwks [jwk key ~kid:"1"])] ;
  let%lwt () = expect "first" ok 1 in
  publish_app app [("jwks", jwks [jwk key ~kid:"1"; jwk next ~kid:"2"])] ;
  let%lwt () = expect "still known" ok 1 in
  (* these are what was there a moment ago *)
  let%lwt () = expect "someone else's" ~key:next bad_attestation 1 in
  let%lwt () = expect "just looked up" ~key:next ~kid:"2" bad_attestation 1 in
  Ttl_cache.String_cache.clear Client_keys.lookups.settled ;
  let%lwt () = expect "added" ~key:next ~kid:"2" ok 2 in
  let%lwt () = expect "the old one" ok 2 in
  publish_app app [("jwks", jwks [jwk next ~kid:"1"])] ;
  let%lwt () = expect "too soon" ~key:next bad_attestation 2 in
  let%lwt () =
    Lwt_list.iter_p
      (fun _ -> expect "garbage" ~kid:"3" bad_attestation 2)
      (List.init 20 ignore)
  in
  Ttl_cache.String_cache.clear Client_keys.lookups.settled ;
  let%lwt () = expect "replaced" ~key:next ok 3 in
  let%lwt () = expect "the old one is gone" bad_attestation 3 in
  (* at once *)
  Lookups.forget Client_keys.lookups app ;
  let%lwt () =
    Lwt_list.iter_p
      (fun _ -> expect "many" ~key:next ok 4)
      (List.init 20 ignore)
  in
  (* it isn't asked again right away if that didn't work *)
  Lookups.forget Client_keys.lookups app ;
  Hashtbl.remove answers "/app.json" ;
  let%lwt () = expect "down" ~key:next bad_attestation 5 in
  let%lwt () = expect "still down" ~key:next bad_attestation 5 in
  publish_app app [("jwks", jwks [jwk next ~kid:"1"])] ;
  let%lwt () = expect "not known yet" ~key:next bad_attestation 5 in
  Ttl_cache.String_cache.clear Client_keys.lookups.settled ;
  let%lwt () = expect "back" ~key:next ok 6 in
  (* one request for something forged, not two *)
  Lookups.forget Client_keys.lookups app ;
  let%lwt () = expect "forged" bad_attestation 7 in
  (* what's as large as it can be is kept, and an answer that's refused isn't asked for
     again *)
  let kid i = String.make 550 (Char.chr (Char.code 'a' + (i mod 26))) in
  Lwt_list.iteri_s
    (fun i (what, answer, expected) ->
      Lookups.forget Client_keys.lookups app ;
      Hashtbl.replace answers "/app.json" answer ;
      let%lwt () = expect what ~key:next expected (8 + i) in
      expect (what ^ ", again") ~key:next expected (8 + i) )
    [ ( "many large ones"
      , (fun req ->
          let json =
            Json.to_string
              (metadata app
                 [ ( "jwks"
                   , jwks
                       ( jwk next ~kid:"1"
                       :: List.init 90 (fun i -> jwk key ~kid:(kid i)) ) ) ] )
          in
          check bool "almost too large" true
            (String.length json > 60_000 && String.length json <= 65_536) ;
          respond json req )
      , ok )
    ; ( "too many"
      , respond_json
          (metadata app
             [("jwks", jwks (List.init 101 (fun _ -> jwk next ~kid:"1")))] )
      , bad_attestation )
    ; ("too large", respond (String.make 70_000 ' '), bad_attestation)
    ; ("not json", respond "a", bad_attestation) ]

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

let forget_failures () =
  Ttl_cache.String_cache.clear Id_resolver.Did.lookups.settled

let answer ?(status = `OK) read write =
  Hashtbl.replace answers check_access
    (respond ~status
       (Json.to_string (`Assoc [("read", `Bool read); ("write", `Bool write)])) )

let unavailable = (502, "UpstreamFailure")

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

(* an app that doesn't answer hasn't refused anyone *)
let test_managing_app_failures db origin =
  publish_manager origin ;
  let%lwt space = create_with_policy db (managed_policy []) in
  let expect ?who what expected = expect ?who db space what expected in
  let good = {|{"read":true,"write":true}|} in
  Hashtbl.replace answers "/good" (respond good) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, answer) ->
        Hashtbl.replace answers check_access answer ;
        forget_failures () ;
        let%lwt () = expect what unavailable in
        expect ~who:(Some did) (what ^ ", for the owner") ok )
      [ ("an error", respond good ~status:`Internal_Server_Error)
      ; ("not allowed", respond good ~status:`Unauthorized)
      ; ("not found", respond good ~status:`Not_Found)
      ; ("redirect", redirect_to (origin ^ "/good"))
      ; ("empty", respond "")
      ; ("not json", respond "true")
      ; ("html", respond "<html>")
      ; ("served as text", respond good ~content_type:"text/plain")
      ; ("no type", fun _ -> Dream.respond good)
      ; ("null", respond "null")
      ; ("a list", respond "[true,true]")
      ; ("only read", respond {|{"read":true}|})
      ; ("only write", respond {|{"write":true}|})
      ; ("text", respond {|{"read":"true","write":"true"}|})
      ; ("numbers", respond {|{"read":1,"write":1}|})
      ; ("nulls", respond {|{"read":null,"write":null}|})
      ; ("large", respond (good ^ String.make (100 * 1024) ' '))
      ; ("deep", respond (String.make 30_000 '[')) ]
  in
  check int "a redirect isn't followed" 0 (count_requests "/good") ;
  (* slow *)
  Hashtbl.replace answers check_access (fun req ->
      let%lwt () = Lwt_unix.sleep 2. in
      respond good req ) ;
  Space.Managing_app.timeout := 0.2 ;
  let%lwt () = expect "slow" unavailable in
  Space.Managing_app.timeout := 20. ;
  (* not found *)
  Hashtbl.replace answers check_access (respond good) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, endpoint, expected) ->
        publish_manager endpoint ; forget_failures () ; expect what expected )
      [ ("a path", origin ^ "/a/b?c#d", ok)
      ; ("nothing", "", unavailable)
      ; ("another scheme", "ftp://127.0.0.1", unavailable)
      ; ("no scheme", "127.0.0.1", unavailable)
      ; ("nobody listens", "http://127.0.0.1:1", unavailable) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (endpoint, expected) ->
        publish_manager_at endpoint ;
        forget_failures () ;
        expect (Json.to_string endpoint) expected )
      [ (`List [], unavailable)
      ; (`Assoc [], unavailable)
      ; (`List [`Assoc []], unavailable)
      ; (`List [`Int 1], unavailable)
      ; (`Assoc [("a", `Int 1)], unavailable)
      ; (`Assoc [("a", `String "")], unavailable)
      ; (`List [`String origin], ok)
      ; (`Assoc [("a", `String origin)], ok) ]
  in
  publish_manager origin ~id:"#other" ;
  let%lwt () = expect "another service" unavailable in
  publish_manager origin ~id:(manager ^ "#forum") ;
  let%lwt () = expect "with the whole id" ok in
  publish_manager origin ~id:"did:web:other.invalid#forum" ;
  let%lwt () = expect "someone else's id" unavailable in
  Id_resolver.Did.forget manager ;
  let%lwt () = expect "nowhere" unavailable in
  (* it has moved *)
  publish_manager origin ;
  let moves = ref 0 in
  Hashtbl.replace answers check_access (fun req ->
      incr moves ;
      if !moves = 1 then (
        (* as if this was the did document from now on *)
        let host = Option.get (Dream.header req "Host") in
        let port = List.nth (String.split_on_char ':' host) 1 in
        publish_manager ("http://localhost:" ^ port) ;
        Ttl_cache.String_cache.set Id_resolver.Did.lookups.settled manager None ;
        Dream.empty `Not_Found )
      else respond good req ) ;
  forget_failures () ;
  let%lwt () = expect "moved" ok in
  check int "asked again" 2 !moves ;
  Lwt.return_unit

(* the answer can take a while *)
let test_changes_meanwhile db origin =
  publish_manager origin ;
  publish_manager origin ~did:"did:web:new.invalid" ;
  let managed = managed_policy [] in
  let%lwt space = create_with_policy db managed in
  Lwt_list.iter_s
    (fun (what, (read, change), expected) ->
      let%lwt () = update db space managed in
      let is_first = ref true in
      Hashtbl.replace answers check_access (fun req ->
          let%lwt () =
            if !is_first then (
              is_first := false ;
              change () )
            else Lwt.return_unit
          in
          respond (Printf.sprintf {|{"read":%b,"write":true}|} read) req ) ;
      expect db space what expected )
    [ ("nothing", (true, Lwt.return), ok)
    ; ( "settings that don't matter"
      , ( true
        , fun () ->
            update db space (managed_policy [("publishPolicy", `Bool true)]) )
      , ok )
    ; ("personal", (true, fun () -> update db space personal), not_found)
    ; ( "public"
      , (false, fun () -> update db space (full_policy ~public_read:true ()))
      , ok )
    ; ( "a list without them"
      , (true, fun () -> update db space (full_policy ()))
      , not_found )
    ; ( "a list with them"
      , ( false
        , fun () ->
            let%lwt () = update db space (full_policy ()) in
            put_members db space [(reader_did, true, false)] )
      , ok )
    ; ( "only some apps"
      , ( true
        , fun () ->
            update db space
              (full_policy ~public_read:true ~allowed_apps:["a:b"] ()) )
      , not_authorized )
    ; ( "another app"
      , ( true
        , fun () ->
            update db space (managed_policy ~app:"did:web:new.invalid#forum" [])
        )
      , unavailable )
    ; ( "deleted"
      , ( true
        , fun () ->
            succeed db "deleteSpace" [("space", `String space)] >|= ignore )
      , (400, "SpaceDeleted") ) ]

let test name f = test_case name `Quick (with_db f)

let () =
  run "space apps"
    [ ( "attestations"
      , [ test "which app" test_attestations
        ; test "keys" test_client_keys
        ; test "changed keys" test_changed_keys ] )
    ; ( "managing apps"
      , [ test "asking" test_managing_app
        ; test "no answer" test_managing_app_failures
        ; test "changes meanwhile" test_changes_meanwhile ] ) ]
