open Alcotest
open Lwt.Infix
open Pegasus
module Mac = Space.Mac
module Token = Space.Token

let of_hex s =
  Bytes.init
    (String.length s / 2)
    (fun i -> Char.chr (int_of_string ("0x" ^ String.sub s (i * 2) 2)))

let run_lwt = Lwt_main.run

let p256 privkey : Kleidos.key = (privkey, (module Kleidos.P256))

let k256 privkey : Kleidos.key = (privkey, (module Kleidos.K256))

(* fixtures below were made with these keys by @atproto/space *)
let kem_key =
  of_hex "62c3868357a464f8461d03aa0182c7cebcde841036aea7230ddc7339f1088346"

let app_key = Bytes.make 32 '\x11'

let app_did_key = "did:key:zDnaeQa8zprPhHA7Yuxcgc2Uh6XNQgaKjmFZE4EaA9fk5svmJ"

let space = "at:space/did:example:forum/com.atmoboards.forum/general"

let authority = "did:example:forum"

(* macs *)

let cid =
  Cid.as_cid "bafyreidfayvfuwqa7qlnopdjiqrxzs6blmoeu4rujcjtnci5beludirz2a"

let commit : Mac.commit =
  { ver= 1
  ; repo= "did:example:alice"
  ; space
  ; rev= "3mwcj3b6uak2f"
  ; data= Bytes.make 32 '\xab' }

let params ?(covered = {|"atproto-space-commit";sf|})
    ?(tag = "atproto-space-commit") () =
  Printf.sprintf {|(%s);keyid="%s";tag="%s"|} covered app_did_key tag

let secret_for (request : Mac.request) =
  Kleidos.Kem.decapsulate ~privkey:kem_key ~key_share:request.key_share
  |> Result.get_ok

let get_request profile value =
  match Mac.parse_request profile (Some value) with
  | Ok (Some request) ->
      request
  | Ok None ->
      fail "no mac requested"
  | Error e ->
      fail e

let headers = list (pair string string)

let test_mac_reference () =
  let input = params () in
  let request = get_request Commit ("mac=" ^ input) in
  check headers "commit"
    [ ( "atproto-space-commit"
      , {|ver=1, repo="did:example:alice", space="at:space/did:example:forum/com.atmoboards.forum/general", rev="3mwcj3b6uak2f", data=:q6urq6urq6urq6urq6urq6urq6urq6urq6urq6urq6s=:|}
      )
    ; ("signature-input", "mac=" ^ input)
    ; ("signature", "mac=:+jO6cpYCdBh4gMCF0AgrnI2tccfMtb9yMJK160JPdpQ=:")
    ; ("vary", "Accept-Signature") ]
    (Mac.commit_headers ~secret:(secret_for request) request commit) ;
  let input =
    params ~covered:{|"atproto-space-record";sf|} ~tag:"atproto-space-record" ()
  in
  let request = get_request Record ("mac=" ^ input) in
  check headers "record"
    [ ( "atproto-space-record"
      , {|uri="at:space/did:example:forum/com.atmoboards.forum/general/did:example:alice/com.atmoboards.thread/3mwcj3b6uak2f", cid="bafyreidfayvfuwqa7qlnopdjiqrxzs6blmoeu4rujcjtnci5beludirz2a"|}
      )
    ; ("signature-input", "mac=" ^ input)
    ; ("signature", "mac=:ajGkvGnOl3wNfrKnBzWiQmQ45TlsBFEOXzPCcEHTM+4=:")
    ; ("vary", "Accept-Signature") ]
    (Mac.record_headers ~secret:(secret_for request) request
       ~uri:(space ^ "/did:example:alice/com.atmoboards.thread/3mwcj3b6uak2f")
       ~cid )

let test_mac_requests () =
  let accepts name value =
    let request = get_request Commit value in
    check string name app_did_key request.key_share
  in
  accepts "any label" ("x=" ^ params ()) ;
  accepts "the algorithm" ("mac=" ^ params () ^ {|;alg="hmac-sha256"|}) ;
  accepts "others with it" ({|sig=("date");created=1, mac=|} ^ params ()) ;
  let ignored name value =
    check bool name true (Mac.parse_request Commit value = Ok None)
  in
  ignored "no header" None ;
  ignored "empty header" (Some "") ;
  ignored "another tag" (Some ("mac=" ^ params ~tag:"atproto-space-record" ())) ;
  ignored "tag as a token" (Some {|mac=("atproto-space-commit";sf);tag=atproto|}) ;
  let rejects name value =
    check bool name true
      (Result.is_error (Mac.parse_request Commit (Some value)))
  in
  rejects "malformed" "mac=(" ;
  rejects "two requests" (Printf.sprintf "a=%s, b=%s" (params ()) (params ())) ;
  rejects "no sf flag" ("mac=" ^ params ~covered:{|"atproto-space-commit"|} ()) ;
  rejects "sf turned off"
    ("mac=" ^ params ~covered:{|"atproto-space-commit";sf=?0|} ()) ;
  rejects "nothing covered" ("mac=" ^ params ~covered:"" ()) ;
  rejects "another header covered"
    ("mac=" ^ params ~covered:{|"atproto-space-record";sf|} ()) ;
  rejects "more covered"
    ("mac=" ^ params ~covered:{|"atproto-space-commit";sf "date"|} ()) ;
  rejects "another algorithm" ("mac=" ^ params () ^ {|;alg="hmac-sha512"|}) ;
  rejects "algorithm as a token" ("mac=" ^ params () ^ ";alg=hmac-sha256") ;
  rejects "other parameters" ("mac=" ^ params () ^ ";created=1") ;
  let with_key key =
    Printf.sprintf
      {|mac=("atproto-space-commit";sf);%stag="atproto-space-commit"|} key
  in
  rejects "no key" (with_key "") ;
  rejects "key that isn't a string" (with_key "keyid=1;") ;
  rejects "invalid key" (with_key {|keyid="did:key:zDnaExample";|}) ;
  rejects "k256 key"
    (with_key
       {|keyid="did:key:zQ3shS9i8ufXsDMmNUWAzJDryVeJeQjh2cQNVA6Sc3r9W8wnv";|} )

(* requests signed with a space credential *)

let signed_request =
  [ ("Authorization", ["Atproto-Space-Credential abc.def.ghi"])
  ; ("Atproto-Space-Audience", ["did:example:alice"])
  ; ( "Signature-Input"
    , [ {|sig=("authorization" "atproto-space-audience");tag="atproto-space-credential"|}
      ] )
  ; ( "Signature"
    , [ "sig=:qtc2ixCh6TG9SLCP9xl8t0c1cSBTs6xRV03dBdCiVpV10HaqToFraDyC2QGd24IG8lYefk15lrZt1dXS/Tr58Q==:"
      ] ) ]

let verify_request ?(key = app_did_key) request =
  Http_sig.verify_credential ~key ~headers:(fun name ->
      Option.value ~default:[] (List.assoc_opt name request) )

let replace name values request =
  (name, values) :: List.remove_assoc name request

(* a request signed over whatever parameters are given *)
let sign_request ?(key = app_key)
    ?(authorization = "Atproto-Space-Credential a")
    ?(audience = "did:example:alice") params =
  let base =
    Printf.sprintf
      "\"authorization\": %s\n\
       \"atproto-space-audience\": %s\n\
       \"@signature-params\": %s"
      authorization audience params
  in
  let signature =
    Kleidos.P256.sign ~privkey:key ~msg:(Bytes.of_string base)
    |> Bytes.to_string |> Base64.encode_string
  in
  [ ("Authorization", [authorization])
  ; ("Atproto-Space-Audience", [audience])
  ; ("Signature-Input", ["sig=" ^ params])
  ; ("Signature", ["sig=:" ^ signature ^ ":"]) ]

let credential_params =
  {|("authorization" "atproto-space-audience");tag="atproto-space-credential"|}

let test_signed_requests () =
  let accepts name request =
    check (result string string) name (Ok "did:example:alice")
      (verify_request request)
  in
  let rejects ?key name request =
    check bool name true (Result.is_error (verify_request ?key request))
  in
  accepts "from the reference" signed_request ;
  accepts "signed here" (sign_request credential_params) ;
  accepts "with parameters that aren't checked"
    (sign_request (credential_params ^ {|;created=1;nonce="a"|})) ;
  accepts "with the right key and algorithm"
    (sign_request
       (Printf.sprintf {|%s;keyid="%s";alg="ecdsa-p256-sha256"|}
          credential_params app_did_key ) ) ;
  accepts "relabeled, among other signatures"
    ( signed_request
    |> replace "Signature-Input"
         [{|other=("date");tag="x"|}; "new=" ^ credential_params]
    |> replace "Signature"
         [ "other=:YQ==:"
         ; ( "new="
           ^
           let s = List.hd (List.assoc "Signature" signed_request) in
           String.sub s 4 (String.length s - 4) ) ] ) ;
  List.iter
    (fun (name, _) ->
      rejects ("without " ^ name) (List.remove_assoc name signed_request) ;
      rejects ("with an empty " ^ name) (replace name [""] signed_request) ;
      rejects
        ("with a repeated " ^ name)
        ( replace name
            (List.concat_map (fun v -> [v; v]) (List.assoc name signed_request))
            signed_request
        |> fun request ->
        if name = "Signature-Input" || name = "Signature" then
          (* the same label twice is still one signature, so relabel it *)
          replace "Signature-Input"
            ["a=" ^ credential_params; "b=" ^ credential_params]
            signed_request
        else request ) )
    signed_request ;
  rejects "with another credential"
    (replace "Authorization"
       ["Atproto-Space-Credential abc.def.xyz"]
       signed_request ) ;
  rejects "with the scheme's case changed"
    (replace "Authorization"
       ["atproto-space-credential abc.def.ghi"]
       signed_request ) ;
  rejects "with another audience"
    (replace "Atproto-Space-Audience" ["did:example:bob"] signed_request) ;
  rejects "with another key"
    ~key:Kleidos.P256.(pubkey_to_did_key (derive_pubkey ~privkey:kem_key))
    signed_request ;
  rejects "with a k256 key"
    ~key:"did:key:zQ3shS9i8ufXsDMmNUWAzJDryVeJeQjh2cQNVA6Sc3r9W8wnv"
    signed_request ;
  List.iter
    (fun (name, params) -> rejects name (sign_request params))
    [ ( "with another tag"
      , {|("authorization" "atproto-space-audience");tag="atproto-space"|} )
    ; ("without a tag", {|("authorization" "atproto-space-audience")|})
    ; ( "covering only the credential"
      , {|("authorization");tag="atproto-space-credential"|} )
    ; ( "covering them in another order"
      , {|("atproto-space-audience" "authorization");tag="atproto-space-credential"|}
      )
    ; ( "with component parameters"
      , {|("authorization";sf "atproto-space-audience");tag="atproto-space-credential"|}
      )
    ; ("with another algorithm", credential_params ^ {|;alg="hmac-sha256"|})
    ; ("with another keyid", credential_params ^ {|;keyid="did:key:zDnaX"|}) ] ;
  List.iter
    (fun (name, signature) ->
      rejects name (replace "Signature" [signature] signed_request) )
    [ ("empty signature", "sig=::")
    ; ("short signature", "sig=:YWJj:")
    ; ( "zero signature"
      , "sig=:" ^ Base64.encode_string (String.make 64 '\000') ^ ":" )
    ; ("signature as a string", {|sig="abc"|})
    ; ( "signature with parameters"
      , List.hd (List.assoc "Signature" signed_request) ^ ";a" )
    ; ("signature under another label", "gis=:YWJj:") ]

(* tokens *)

let signing_key = k256 (Bytes.make 32 '\x22')

let multikey key =
  let did_key = Kleidos.(pubkey_to_did_key (derive_pubkey key)) in
  String.sub did_key 8 (String.length did_key - 8)

let verify ?audience ?subject ?(key = signing_key) kind token =
  run_lwt
    (Token.verify kind ?audience ?subject token
       ~get_signing_key:(fun ~skip_cache:_ _ -> Lwt.return_ok (multikey key) )
    )

let audience = Token.authority_audience authority

let delegation () =
  Token.create_delegation ~did:"did:example:alice" ~space ~authority
    ~signing_key

let credential () =
  Token.create_credential ~authority ~space ~key:app_did_key ~signing_key ()

let now () = Util.Time.now_s ()

let sign ?(typ = "atproto-space-credential+jwt") ?(kid = "#atproto") claims =
  Jwt.sign_jwt ~typ ~kid ~signing_key (`Assoc claims)

let set key value claims = (key, value) :: List.remove_assoc key claims

let credential_claims () : (string * Yojson.Safe.t) list =
  [ ("iss", `String authority)
  ; ("sub", `String space)
  ; ("cnf", `Assoc [("kid", `String app_did_key)])
  ; ("iat", `Int (now ()))
  ; ("exp", `Int (now () + 60))
  ; ("jti", `String "abc") ]

let attestation_claims () : (string * Yojson.Safe.t) list =
  [ ("iss", `String "https://app.example/client.json")
  ; ("sub", `String "https://app.example/client.json")
  ; ("aud", `String audience)
  ; ("iat", `Int (now ()))
  ; ("exp", `Int (now () + 60))
  ; ("jti", `String "abc") ]

let is_error name result = check bool name true (Result.is_error result)

let test_tokens () =
  ( match verify Delegation ~audience ~subject:space (delegation ()) with
  | Ok claims ->
      check string "delegation iss" "did:example:alice" claims.iss ;
      check string "delegation sub" space claims.sub ;
      check (option string) "delegation aud"
        (Some "did:example:forum#atproto_pds") claims.aud ;
      check int "delegation lifetime" 60 (claims.exp - Option.get claims.iat)
  | Error e ->
      fail (Token.error_message e) ) ;
  ( match verify Credential ~subject:space (credential ()) with
  | Ok claims ->
      check string "credential iss" authority claims.iss ;
      check (option string) "credential key" (Some app_did_key) claims.key ;
      check (option string) "credential has no aud" None claims.aud ;
      check int "credential lifetime" 600 (claims.exp - Option.get claims.iat)
  | Error e ->
      fail (Token.error_message e) ) ;
  check bool "ids aren't reused" false
    ( match
        (verify Credential (credential ()), verify Credential (credential ()))
      with
    | Ok a, Ok b ->
        a.jti = b.jti
    | _ ->
        true ) ;
  check bool "wrong audience" true
    ( verify Delegation ~audience:"did:example:x#atproto_pds" (delegation ())
    = Error Wrong_audience ) ;
  check bool "wrong subject" true
    ( verify Credential ~subject:(space ^ "2") (credential ())
    = Error Wrong_subject ) ;
  check bool "wrong key" true
    (verify Credential ~key:(p256 app_key) (credential ()) = Error Bad_signature) ;
  List.iter
    (fun (name, f) ->
      match f () with
      | exception Invalid_argument _ ->
          ()
      | (_ : string) ->
          failf "created a credential with %s" name )
    [ ( "no lifetime"
      , Token.create_credential ~expires_in:0 ~authority ~space ~key:app_did_key
          ~signing_key )
    ; ( "too long a lifetime"
      , Token.create_credential ~expires_in:3601 ~authority ~space
          ~key:app_did_key ~signing_key )
    ; ( "an invalid key"
      , Token.create_credential ~expires_in:60 ~authority ~space
          ~key:"did:plc:abc" ~signing_key ) ]

let test_token_kinds () =
  let tokens =
    [ (Token.Delegation, delegation ())
    ; (Credential, credential ())
    ; ( Client_attestation
      , sign ~typ:"atproto-client-attestation+jwt" (attestation_claims ()) ) ]
  in
  List.iter
    (fun (kind, token) ->
      List.iter
        (fun (other, _) ->
          check bool
            (Token.typ kind ^ " as " ^ Token.typ other)
            (kind = other)
            (Result.is_ok (verify other token)) )
        tokens )
    tokens ;
  (* a token with every claim that any of them needs *)
  let claims =
    credential_claims ()
    |> set "aud" (`String audience)
    |> set "iss" (`String space)
  in
  List.iter
    (fun typ ->
      List.iter
        (fun kind ->
          check bool
            (Printf.sprintf "typ %S as %s" typ (Token.typ kind))
            (typ = Token.typ kind)
            (Result.is_ok (verify kind (sign ~typ claims))) )
        [Token.Delegation; Credential; Client_attestation] )
    [ ""
    ; "JWT"
    ; "at+jwt"
    ; "ATPROTO-SPACE-CREDENTIAL+JWT"
    ; "atproto-space-delegation+jwt"
    ; "atproto-space-credential+jwt"
    ; "atproto-client-attestation+jwt" ]

let test_token_claims () =
  let credential name expected claims =
    check bool
      ("credential with " ^ name)
      expected
      (Result.is_ok (verify Credential (sign claims)))
  in
  let claims = credential_claims () in
  let now = now () in
  credential "everything" true claims ;
  List.iter
    (fun key ->
      credential ("no " ^ key) false (List.remove_assoc key claims) ;
      credential ("null " ^ key) false (set key `Null claims) ;
      credential ("a list for " ^ key) false (set key (`List []) claims) ;
      credential ("an empty " ^ key) false (set key (`String "") claims) )
    ["iss"; "sub"; "cnf"; "iat"; "exp"; "jti"] ;
  let lifetime iat exp =
    claims |> set "iat" (`Int iat) |> set "exp" (`Int exp)
  in
  credential "the longest lifetime" true (lifetime now (now + 3600)) ;
  credential "too long a lifetime" false (lifetime now (now + 3601)) ;
  credential "no lifetime" false (lifetime now now) ;
  credential "a negative lifetime" false (lifetime (now + 5) (now + 1)) ;
  credential "a slightly fast clock" true (lifetime (now + 3) (now + 60)) ;
  credential "a time before 1970" false (lifetime (-10) (now + 60)) ;
  credential "a future start" false (lifetime (now + 60) (now + 120)) ;
  credential "a lifetime that overflows" false (lifetime min_int max_int) ;
  credential "just expired" true (lifetime (now - 60) (now - 2)) ;
  credential "expired" false (lifetime (now - 60) (now - 6)) ;
  credential "a fractional time" true
    (set "iat" (`Float (float_of_int now +. 0.5)) claims) ;
  credential "a huge time" false (set "exp" (`Float 1e300) claims) ;
  credential "a time that isn't a number" false
    (set "exp" (`String "9999999999") claims) ;
  let bound key = set "cnf" (`Assoc [("kid", `String key)]) claims in
  credential "a did that isn't a key" false (bound "did:plc:abc") ;
  credential "a k256 key" false (bound ("did:key:" ^ multikey signing_key)) ;
  is_error "attestation for another client"
    (verify Client_attestation
       (sign ~typ:"atproto-client-attestation+jwt"
          (set "sub" (`String "https://other.example") (attestation_claims ())) ) ) ;
  is_error "attestation without an audience"
    (verify Client_attestation
       (sign ~typ:"atproto-client-attestation+jwt"
          (List.remove_assoc "aud" (attestation_claims ())) ) ) ;
  is_error "attestation with an empty audience"
    (verify Client_attestation
       (sign ~typ:"atproto-client-attestation+jwt"
          (set "aud" (`String "") (attestation_claims ())) ) ) ;
  is_error "another kid" (verify Credential (sign ~kid:"#atproto_label" claims)) ;
  check bool "attestations can use any kid" true
    ( Token.parse Client_attestation
        (sign ~typ:"atproto-client-attestation+jwt" ~kid:"key-1"
           (attestation_claims ()) )
    |> Result.map snd = Ok (Some "key-1") )

let encode json = Jwt.b64_encode (Yojson.Safe.to_string json)

let test_token_forgery () =
  let token = credential () in
  let header, payload, signature =
    match String.split_on_char '.' token with
    | [h; p; s] ->
        (h, p, s)
    | _ ->
        fail "malformed token"
  in
  let with_header fields =
    String.concat "."
      [ encode
          (`Assoc
             ( fields
             @ [ ("typ", `String "atproto-space-credential+jwt")
               ; ("kid", `String "#atproto") ] ) )
      ; payload
      ; signature ]
  in
  let raw = Bytes.of_string (Jwt.b64_decode signature) in
  let high_s =
    let n =
      Z.of_string
        "0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141"
    in
    let of_bits b =
      Bytes.fold_left
        (fun acc c -> Z.((acc * ~$256) + ~$(Char.code c)))
        Z.zero b
    in
    let s = Z.sub n (of_bits (Bytes.sub raw 32 32)) in
    Bytes.sub_string raw 0 32
    ^ String.init 32 (fun i ->
        Char.chr
          Z.(to_int (logand (shift_right s (Int.mul 8 (Int.sub 31 i))) ~$255)) )
  in
  List.iter
    (fun (name, token) -> is_error name (verify Credential token))
    [ ("empty", "")
    ; ("dots", "..")
    ; ("no signature", header ^ "." ^ payload)
    ; ("empty signature", header ^ "." ^ payload ^ ".")
    ; ("extra part", token ^ ".a")
    ; ("short signature", header ^ "." ^ payload ^ "." ^ Jwt.b64_encode "abc")
    ; ( "zero signature"
      , header ^ "." ^ payload ^ "." ^ Jwt.b64_encode (String.make 64 '\000') )
    ; ("invalid base64", header ^ "." ^ payload ^ ".!!!")
    ; ("high s", header ^ "." ^ payload ^ "." ^ Jwt.b64_encode high_s)
    ; ( "header isn't an object"
      , encode (`List []) ^ "." ^ payload ^ "." ^ signature )
    ; ( "payload isn't an object"
      , header ^ "." ^ encode (`String "a") ^ "." ^ signature )
    ; ( "changed payload"
      , header ^ "."
        ^ encode
            (`Assoc (set "sub" (`String "at:space/x") (credential_claims ())))
        ^ "." ^ signature )
    ; ("no alg", with_header [])
    ; ("alg none", with_header [("alg", `String "none")])
    ; ("another alg", with_header [("alg", `String "ES256")])
    ; ("hmac alg", with_header [("alg", `String "HS256")]) ] ;
  (* the alg has to go with the key, even when the signature is right *)
  let mismatched =
    let input =
      encode
        (`Assoc
           [ ("alg", `String "ES256")
           ; ("typ", `String "atproto-space-credential+jwt")
           ; ("kid", `String "#atproto") ] )
      ^ "."
      ^ encode (`Assoc (credential_claims ()))
    in
    input ^ "."
    ^ ( Kleidos.sign ~privkey:signing_key ~msg:(Bytes.of_string input)
      |> Bytes.to_string |> Jwt.b64_encode )
  in
  is_error "mislabeled alg" (verify Credential mismatched)

let test_key_rotation () =
  let calls = ref [] in
  let verify cached fresh =
    calls := [] ;
    run_lwt
      (Token.verify Credential (credential ())
         ~get_signing_key:(fun ~skip_cache iss ->
           calls := skip_cache :: !calls ;
           check string "asks for the issuer's key" authority iss ;
           Lwt.return (if skip_cache then fresh else cached) ) )
  in
  let right = Ok (multikey signing_key) in
  let wrong = Ok (multikey (p256 app_key)) in
  check bool "cached key" true (Result.is_ok (verify right wrong)) ;
  check (list bool) "doesn't refresh" [false] !calls ;
  check bool "rotated key" true (Result.is_ok (verify wrong right)) ;
  check (list bool) "refreshes once" [true; false] !calls ;
  check bool "still wrong" true (verify wrong wrong = Error Bad_signature) ;
  check bool "can't refresh" true
    (verify wrong (Error "x") = Error Bad_signature) ;
  check bool "malformed key" true
    (verify (Ok "nonsense") (Ok "") = Error Bad_signature) ;
  check bool "private key" true
    ( verify (Ok (Kleidos.privkey_to_multikey signing_key)) wrong
    = Error Bad_signature ) ;
  check bool "no key" true
    (verify (Error "x") right = Error (No_signing_key "x"))

(* none of these can be used as a service token *)
let test_service_tokens () =
  let nsid = "com.atproto.space.notifyRepoUpdate" in
  let verify typ =
    let token =
      Jwt.sign_jwt ~typ ~signing_key
        (`Assoc
           [ ("iss", `String "did:example:alice")
           ; ("aud", `String Env.did)
           ; ("lxm", `String nsid)
           ; ("exp", `Int (now () + 60)) ] )
    in
    run_lwt
      ( Jwt.verify_service_jwt ~nsid token ~verify_sig:(fun _ _ ->
            Lwt.return_ok () )
      >|= function
      | Error (InvalidToken "jwt is not a service token") ->
          false
      | _ ->
          true )
  in
  List.iter
    (fun typ -> check bool typ false (verify typ))
    [ "at+jwt"
    ; "refresh+jwt"
    ; "dpop+jwt"
    ; "AT+JWT"
    ; Token.typ Delegation
    ; Token.typ Credential
    ; Token.typ Client_attestation ]

let () =
  run "space_auth"
    [ ( "mac"
      , [ ("reference headers", `Quick, test_mac_reference)
        ; ("requests", `Quick, test_mac_requests) ] )
    ; ("http signatures", [("requests", `Quick, test_signed_requests)])
    ; ( "tokens"
      , [ ("round trip", `Quick, test_tokens)
        ; ("kinds", `Quick, test_token_kinds)
        ; ("claims", `Quick, test_token_claims)
        ; ("forgery", `Quick, test_token_forgery)
        ; ("key rotation", `Quick, test_key_rotation)
        ; ("service tokens", `Quick, test_service_tokens) ] ) ]
