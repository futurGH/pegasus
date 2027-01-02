open Alcotest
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

let accept_signature values = function "Accept-Signature" -> values | _ -> []

let get_request profile value =
  match Mac.require_request profile ~headers:(accept_signature [value]) with
  | Ok request ->
      request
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
  let ignored name values =
    let headers = accept_signature values in
    check bool name true (Mac.parse_request Commit ~headers = Ok None) ;
    check bool
      (name ^ ", when it's required")
      true
      (Result.is_error (Mac.require_request Commit ~headers))
  in
  ignored "no header" [] ;
  ignored "empty header" [""] ;
  ignored "another tag" ["mac=" ^ params ~tag:"atproto-space-record" ()] ;
  ignored "tag as a token" [{|mac=("atproto-space-commit";sf);tag=atproto|}] ;
  let rejects_all name values =
    let headers = accept_signature values in
    check bool name true (Result.is_error (Mac.parse_request Commit ~headers)) ;
    check bool
      (name ^ ", when it's required")
      true
      (Result.is_error (Mac.require_request Commit ~headers))
  in
  let rejects name value = rejects_all name [value] in
  (* a header can be sent more than once *)
  let other = "other=" ^ params ~tag:"atproto-space-record" () in
  let ours = "mac=" ^ params () in
  List.iter
    (fun (name, values) ->
      match Mac.require_request Commit ~headers:(accept_signature values) with
      | Ok request ->
          check string name "mac" request.label
      | Error e ->
          failf "%s: %s" name e )
    [("on the second line", [other; ours]); ("on the first line", [ours; other])] ;
  rejects_all "two requests on two lines" [ours; "b=" ^ params ()] ;
  rejects_all "a malformed second line" [ours; "mac=("] ;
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

let headers_of request name =
  Option.value ~default:[] (List.assoc_opt name request)

let verify_request ?(key = app_did_key) request =
  Http_sig.verify_credential_use ~key ~audience:"did:example:alice"
    ~headers:(headers_of request)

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
    check (result unit string) name (Ok ()) (verify_request request)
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
  rejects "for another audience"
    (sign_request ~audience:"did:example:bob" credential_params) ;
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

let account_key = p256 (Bytes.make 32 '\x33')

let multikey key =
  let did_key = Kleidos.(pubkey_to_did_key (derive_pubkey key)) in
  String.sub did_key 8 (String.length did_key - 8)

let alice = "did:example:alice"

let audience = "did:example:forum#atproto_pds"

let client_id = "https://app.example/client.json"

let unused _ ~until:_ = Lwt.return_true

let not_revoked _ = Lwt.return_false

(* alice's repo read with a credential, signed by the app *)
let request ?key ?(audience = alice) token =
  sign_request ?key
    ~authorization:("Atproto-Space-Credential " ^ token)
    ~audience credential_params

let verify_credential ?(key = signing_key) ?(space = space) ?(audience = alice)
    ?(is_revoked = not_revoked) ?request:given token =
  let request = Option.value given ~default:(request token) in
  run_lwt
    (Token.verify_credential ~space ~audience ~is_revoked
       ~headers:(headers_of request) ~get_signing_key:(fun ~skip_cache:_ _ ->
         Lwt.return_ok (multikey key) ) )

let verify_delegation ?(key = account_key) ?(space = space) ?(use_jti = unused)
    token =
  run_lwt
    (Token.verify_delegation ~space ~use_jti token
       ~get_signing_key:(fun ~skip_cache:_ _ -> Lwt.return_ok (multikey key) )
    )

let verify_attestation ?(key = p256 app_key) ?(space = space)
    ?(use_jti = unused) token =
  run_lwt
    (Token.verify_client_attestation ~space ~use_jti token
       ~get_signing_key:(fun ~skip_cache:_ ~kid:_ ~alg:_ _ ->
         Lwt.return_ok (multikey key) ) )

(* whether a token is accepted as each kind, whoever signed it *)
let is_accepted (kind : Token.kind) token =
  let signed_by key =
    match kind with
    | Credential ->
        Result.is_ok (verify_credential ~key token)
    | Delegation ->
        Result.is_ok (verify_delegation ~key token)
    | Client_attestation ->
        Result.is_ok (verify_attestation ~key token)
  in
  List.exists signed_by [signing_key; account_key; p256 app_key]

let delegation () =
  Token.create_delegation ~did:alice ~space ~signing_key:account_key
  |> Result.get_ok

let credential ?(signing_key = signing_key) () =
  Token.create_credential ~space ~key:app_did_key ~signing_key ()
  |> Result.get_ok

let now () = Util.Time.now_s ()

let sign ?(kind = Token.Credential) ?typ ?(kid = "#atproto") claims =
  let typ = Option.value typ ~default:(Token.typ kind) in
  let signing_key =
    match kind with
    | Credential ->
        signing_key
    | Delegation ->
        account_key
    | Client_attestation ->
        p256 app_key
  in
  Jwt.sign_jwt ~typ ~kid ~signing_key (`Assoc claims)

let set key value claims = (key, value) :: List.remove_assoc key claims

let claims_for (kind : Token.kind) : (string * Yojson.Safe.t) list =
  let times =
    [("iat", `Int (now ())); ("exp", `Int (now () + 60)); ("jti", `String "abc")]
  in
  match kind with
  | Credential ->
      [ ("iss", `String authority)
      ; ("sub", `String space)
      ; ("cnf", `Assoc [("kid", `String app_did_key)]) ]
      @ times
  | Delegation ->
      [("iss", `String alice); ("sub", `String space); ("aud", `String audience)]
      @ times
  | Client_attestation ->
      [ ("iss", `String client_id)
      ; ("sub", `String client_id)
      ; ("aud", `String audience) ]
      @ times

let malformed_spaces =
  [ ""
  ; authority
  ; "at:space/" ^ authority
  ; "at:space/did:example:forum//"
  ; "at:space/did:example:forum/com.atmoboards.forum/"
  ; "at:space/did:example:forum//general"
  ; "at:space/did:example:forum/com.atmoboards/general"
  ; "at:space/did:example:forum/com.atmoboards.forum/a b"
  ; "at:space/did:example:forum/com.atmoboards.forum/.."
  ; "at:space/forum.example/com.atmoboards.forum/general"
  ; "at:space//com.atmoboards.forum/general"
  ; "at://did:example:forum/com.atmoboards.forum/general"
  ; "AT:space/did:example:forum/com.atmoboards.forum/general"
  ; space ^ "/"
  ; space ^ "\n"
  ; space ^ "?a"
  ; space ^ "/did:example:alice/com.example.post/abc" ]

let error =
  testable
    (fun ppf e -> Fmt.string ppf (Token.error_message e))
    (fun a b -> a = b)

let result_t ok = result ok error

let is_error name result = check bool name true (Result.is_error result)

let test_tokens () =
  let payload token =
    match Jwt.decode_jwt token with
    | Ok (_, `Assoc claims) ->
        claims
    | _ ->
        fail "malformed token"
  in
  let is_missing key claims = not (List.mem_assoc key claims) in
  let lifetime claims =
    Yojson.Safe.Util.(
      to_int (List.assoc "exp" claims) - to_int (List.assoc "iat" claims) )
  in
  let without_times claims =
    List.filter (fun (k, _) -> not (List.mem k ["iat"; "exp"; "jti"])) claims
    |> List.sort compare
  in
  let same_claims name kind token =
    check string name
      (Yojson.Safe.to_string (`Assoc (without_times (claims_for kind))))
      (Yojson.Safe.to_string (`Assoc (without_times (payload token))))
  in
  let token = delegation () in
  same_claims "delegation claims" Delegation token ;
  check int "delegation lifetime" 60 (lifetime (payload token)) ;
  check (result_t string) "delegation" (Ok alice) (verify_delegation token) ;
  let token = credential () in
  same_claims "credential claims" Credential token ;
  check int "credential lifetime" 600 (lifetime (payload token)) ;
  check bool "credential has no aud" true (is_missing "aud" (payload token)) ;
  check (result_t unit) "credential" (Ok ()) (verify_credential token) ;
  check (result_t string) "attestation" (Ok client_id)
    (verify_attestation
       (sign ~kind:Client_attestation (claims_for Client_attestation)) ) ;
  check bool "ids aren't reused" false
    ( List.assoc "jti" (payload (credential ()))
    = List.assoc "jti" (payload (credential ())) ) ;
  let refused name result =
    check bool ("refuses " ^ name) true (Result.is_error result)
  in
  let create = Token.create_credential ~signing_key in
  refused "no lifetime" (create ~expires_in:0 ~space ~key:app_did_key ()) ;
  refused "too long a lifetime"
    (create ~expires_in:3601 ~space ~key:app_did_key ()) ;
  refused "an invalid key" (create ~space ~key:"did:plc:abc" ()) ;
  List.iter
    (fun space ->
      refused
        (Printf.sprintf "a credential for %S" space)
        (create ~space ~key:app_did_key ()) ;
      refused
        (Printf.sprintf "a delegation for %S" space)
        (Token.create_delegation ~did:alice ~space ~signing_key) )
    malformed_spaces

let test_token_reuse () =
  let used = Hashtbl.create 4 in
  let use_jti key ~until =
    if Hashtbl.mem used key then Lwt.return_false
    else (
      Hashtbl.replace used key until ;
      Lwt.return_true )
  in
  let exp = now () + 60 in
  let claims kind = set "exp" (`Int exp) (claims_for kind) in
  let token = sign ~kind:Delegation (claims Delegation) in
  (* none of these count as using the token *)
  is_error "wrong key" (verify_delegation ~key:signing_key ~use_jti token) ;
  is_error "wrong space" (verify_delegation ~space:(space ^ "2") ~use_jti token) ;
  check int "nothing used" 0 (Hashtbl.length used) ;
  check (result_t string) "first use" (Ok alice)
    (verify_delegation ~use_jti token) ;
  check (result_t string) "second use" (Error Token.Already_used)
    (verify_delegation ~use_jti token) ;
  (* it's still accepted for a few seconds after it expires *)
  check (list int) "remembered for as long as it's accepted"
    [exp + Token.clock_skew_s]
    (List.of_seq (Hashtbl.to_seq_values used)) ;
  let verify_with ?(kind = Token.Delegation) key value =
    let token = sign ~kind (set key (`String value) (claims kind)) in
    match kind with
    | Client_attestation ->
        verify_attestation ~use_jti token
    | _ ->
        verify_delegation ~use_jti token
  in
  check (result_t string) "same id signed again" (Error Token.Already_used)
    (verify_with "jti" "abc") ;
  check (result_t string) "another id" (Ok alice) (verify_with "jti" "abd") ;
  check (result_t string) "same id from another account" (Ok "did:example:bob")
    (verify_with "iss" "did:example:bob") ;
  check (result_t string) "same id in an attestation" (Ok client_id)
    (verify_with ~kind:Client_attestation "jti" "abc") ;
  check (result_t string) "attestation used again" (Error Token.Already_used)
    (verify_with ~kind:Client_attestation "jti" "abc") ;
  check (result_t string) "long id" (Ok alice)
    (verify_with "jti" (String.make 100_000 'a')) ;
  Hashtbl.iter
    (fun key _ -> check int "keys are all the same size" 64 (String.length key))
    used ;
  let token = sign (claims_for Credential) in
  let is_revoked id = Lwt.return (id = "abc") in
  check (result_t unit) "revoked" (Error Token.Revoked)
    (verify_credential ~is_revoked token) ;
  check (result_t unit) "another revoked" (Ok ())
    (verify_credential token ~is_revoked:(fun id -> Lwt.return (id = "abd")))

let encode json = Jwt.b64_encode (Yojson.Safe.to_string json)

let split token =
  match String.split_on_char '.' token with
  | [h; p; s] ->
      (h, p, s)
  | _ ->
      fail "malformed token"

(* each signature has a second form that's just as valid. this gives the one that
   isn't used by atproto, whichever it was given *)
let with_high_s order token =
  let header, payload, signature = split token in
  let raw = Bytes.of_string (Jwt.b64_decode signature) in
  let s =
    Bytes.fold_left
      (fun acc c -> Z.((acc * ~$256) + ~$(Char.code c)))
      Z.zero (Bytes.sub raw 32 32)
  in
  let s = Z.max s (Z.sub order s) in
  let high_s =
    Bytes.sub_string raw 0 32
    ^ String.init 32 (fun i ->
        Char.chr
          Z.(to_int (logand (shift_right s (Int.mul 8 (Int.sub 31 i))) ~$255)) )
  in
  String.concat "." [header; payload; Jwt.b64_encode high_s]

let p256_order =
  Z.of_string
    "0xFFFFFFFF00000000FFFFFFFFFFFFFFFFBCE6FAADA7179E84F3B9CAC2FC632551"

let k256_order =
  Z.of_string
    "0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141"

(* accounts sign with a low s, but apps may use a library that doesn't *)
let test_signature_forms () =
  let p256_token kind = sign ~kind (claims_for kind) in
  let attestation = p256_token Client_attestation in
  check bool "attestation" true (is_accepted Client_attestation attestation) ;
  check bool "attestation with a high s" true
    (is_accepted Client_attestation (with_high_s p256_order attestation)) ;
  let k256_attestation =
    let typ = Token.typ Client_attestation in
    Jwt.sign_jwt ~typ ~kid:"1" ~signing_key
      (`Assoc (claims_for Client_attestation))
  in
  check bool "k256 attestation" true
    (is_accepted Client_attestation k256_attestation) ;
  check bool "k256 attestation with a high s" true
    (is_accepted Client_attestation (with_high_s k256_order k256_attestation)) ;
  check bool "others with a high s" false
    (Result.is_ok
       (Jwt.verify_jwt
          (with_high_s k256_order k256_attestation)
          ~pubkey:(Kleidos.derive_pubkey signing_key) ) ) ;
  let delegation = p256_token Delegation in
  check bool "delegation" true (is_accepted Delegation delegation) ;
  check bool "delegation with a high s" false
    (is_accepted Delegation (with_high_s p256_order delegation)) ;
  check bool "credential with a high s" false
    (is_accepted Credential (with_high_s k256_order (credential ()))) ;
  let p256_credential = credential ~signing_key:account_key () in
  check bool "p256 credential" true (is_accepted Credential p256_credential) ;
  check bool "p256 credential with a high s" false
    (is_accepted Credential (with_high_s p256_order p256_credential))

let test_token_forgery () =
  let token = credential () in
  let header, payload, signature = split token in
  let with_header ?(typ = "atproto-space-credential+jwt") fields =
    encode
      (`Assoc (fields @ [("typ", `String typ); ("kid", `String "#atproto")]))
  in
  let signed header =
    let input = header ^ "." ^ payload in
    input ^ "."
    ^ ( Kleidos.sign ~privkey:signing_key ~msg:(Bytes.of_string input)
      |> Bytes.to_string |> Jwt.b64_encode )
  in
  let with_payload json = header ^ "." ^ encode json ^ "." ^ signature in
  List.iter
    (fun (name, token) -> is_error name (verify_credential token))
    [ ("empty", "")
    ; ("dots", "..")
    ; ("no signature", header ^ "." ^ payload)
    ; ("empty signature", header ^ "." ^ payload ^ ".")
    ; ("extra part", token ^ ".a")
    ; ("short signature", header ^ "." ^ payload ^ "." ^ Jwt.b64_encode "abc")
    ; ( "zero signature"
      , header ^ "." ^ payload ^ "." ^ Jwt.b64_encode (String.make 64 '\000') )
    ; ("invalid base64", header ^ "." ^ payload ^ ".!!!")
    ; ( "header isn't an object"
      , encode (`List []) ^ "." ^ payload ^ "." ^ signature )
    ; ("payload isn't an object", with_payload (`String "a"))
    ; ( "changed payload"
      , with_payload (`Assoc (set "jti" (`String "x") (claims_for Credential)))
      )
    ; ("no alg", signed (with_header []))
    ; ("alg none", signed (with_header [("alg", `String "none")]))
      (* the alg has to go with the key, even when the signature is right *)
    ; ("another alg", signed (with_header [("alg", `String "ES256")]))
    ; ("hmac alg", signed (with_header [("alg", `String "HS256")]))
    ; ( "an extension"
      , signed
          (with_header
             [ ("alg", `String "ES256K")
             ; ("crit", `List [`String "b64"])
             ; ("b64", `Bool false) ] ) ) ] ;
  check (result_t unit) "the right alg" (Ok ())
    (verify_credential (signed (with_header [("alg", `String "ES256K")])))

let test_key_rotation () =
  let calls = ref [] in
  let verify ?(token = credential ()) cached fresh =
    calls := [] ;
    run_lwt
      (Token.verify_credential ~space ~audience:alice ~is_revoked:not_revoked
         ~headers:(headers_of (request token))
         ~get_signing_key:(fun ~skip_cache iss ->
           calls := skip_cache :: !calls ;
           check string "asks for the issuer's key" authority iss ;
           Lwt.return (if skip_cache then fresh else cached) ) )
  in
  let right = Ok (multikey signing_key) in
  let wrong = Ok (multikey (p256 app_key)) in
  check (result_t unit) "cached key" (Ok ()) (verify right wrong) ;
  check (list bool) "doesn't refresh" [false] !calls ;
  check (result_t unit) "rotated key" (Ok ()) (verify wrong right) ;
  check (list bool) "refreshes once" [true; false] !calls ;
  check (result_t unit) "new key" (Ok ()) (verify (Error "x") right) ;
  let is_bad_signature name result =
    check (result_t unit) name (Error Token.Bad_signature) result
  in
  is_bad_signature "still wrong" (verify wrong wrong) ;
  is_bad_signature "can't refresh" (verify wrong (Error "x")) ;
  is_bad_signature "malformed key" (verify (Ok "nonsense") (Ok "")) ;
  is_bad_signature "private key"
    (verify (Ok (Kleidos.privkey_to_multikey signing_key)) wrong) ;
  check (result_t unit) "no key" (Error (No_signing_key "y"))
    (verify (Error "x") (Error "y")) ;
  check string "the reason isn't shown"
    (Token.error_message (No_signing_key "x"))
    (Token.error_message (No_signing_key "connection refused")) ;
  (* nobody has a key for another algorithm *)
  let _, payload, signature = split (credential ()) in
  let kind_of_error = function
    | Error Token.Bad_signature ->
        "bad signature"
    | Error (Token.Malformed _) ->
        "malformed"
    | Error _ ->
        "another"
    | Ok _ ->
        "none"
  in
  List.iter
    (fun (alg, expected) ->
      let header =
        encode
          (`Assoc
             ( alg
             @ [ ("typ", `String (Token.typ Credential))
               ; ("kid", `String "#atproto") ] ) )
      in
      let token = String.concat "." [header; payload; signature] in
      check string "error" expected (kind_of_error (verify right right ~token)) ;
      check (list bool) "isn't looked up" [] !calls )
    [ ([("alg", `String "none")], "bad signature")
    ; ([("alg", `String "HS256")], "bad signature")
    ; ([("alg", `String "es256k")], "bad signature")
    ; ([("alg", `String "RS256")], "bad signature")
    ; ([("alg", `Null)], "malformed")
    ; ([("alg", `List [`String "ES256K"])], "malformed")
    ; ([], "malformed") ] ;
  (* which of an app's keys is used is up to the kid *)
  let attestation kid =
    let token =
      match kid with
      | Some kid ->
          sign ~kind:Client_attestation ~kid (claims_for Client_attestation)
      | None ->
          Jwt.sign_jwt
            ~typ:(Token.typ Client_attestation)
            ~signing_key:(p256 app_key)
            (`Assoc (claims_for Client_attestation))
    in
    let asked = ref None in
    let result =
      run_lwt
        (Token.verify_client_attestation ~space ~use_jti:unused token
           ~get_signing_key:(fun ~skip_cache:_ ~kid ~alg client ->
             asked := Some ((kid, alg), client) ;
             Lwt.return
               ( match kid with
               | Some "key-1" | None ->
                   Ok (multikey (p256 app_key))
               | Some "key-2" ->
                   Ok (multikey account_key)
               | Some kid ->
                   Error ("no key " ^ kid) ) ) )
    in
    check
      (option (pair (pair (option string) string) string))
      "asks for the key it was signed with"
      (Some ((kid, "ES256"), client_id))
      !asked ;
    result
  in
  let ok = Ok client_id in
  check (result_t string) "the right kid" ok (attestation (Some "key-1")) ;
  check (result_t string) "no kid" ok (attestation None) ;
  check (result_t string) "another key's kid" (Error Bad_signature)
    (attestation (Some "key-2")) ;
  check (result_t string) "an unknown kid" (Error (No_signing_key "no key a"))
    (attestation (Some "a"))

let () =
  run "space_auth"
    [ ( "mac"
      , [ ("reference headers", `Quick, test_mac_reference)
        ; ("requests", `Quick, test_mac_requests) ] )
    ; ("http signatures", [("requests", `Quick, test_signed_requests)])
    ; ( "tokens"
      , [ ("round trip", `Quick, test_tokens)
        ; ("reuse", `Quick, test_token_reuse)
        ; ("signature forms", `Quick, test_signature_forms)
        ; ("forgery", `Quick, test_token_forgery)
        ; ("key rotation", `Quick, test_key_rotation) ] ) ]
