(* the signed tokens that spaces use

   - a delegation token is a user's permission for an app to ask for a space
     credential, signed by the user's server
   - a space credential lets an app read a space, signed by the space's authority
     and only usable together with the app's own key (see http_sig.ml)
   - a client attestation proves which app is asking, signed by the app

   they're kept apart by their typ header. none can be used in place of another,
   or as a session, oauth or service auth token *)

let ( let* ) = Result.bind

type kind = Delegation | Credential | Client_attestation

type claims =
  { iss: string
  ; sub: string  (** the space, or the client id in a client attestation *)
  ; aud: string option  (** always present except in a space credential *)
  ; iat: int option  (** always present in a space credential *)
  ; exp: int
  ; jti: string
  ; key: string option
        (** cnf.kid, the did:key that can use a space credential, where it's
            always present *)
  }

type error =
  | Malformed of string
  | Wrong_kind of string
  | Expired
  | Wrong_audience
  | Wrong_subject
  | Bad_signature
  | No_signing_key of string

let error_message = function
  | Malformed msg | Wrong_kind msg ->
      msg
  | Expired ->
      "token expired"
  | Wrong_audience ->
      "token audience does not match this service"
  | Wrong_subject ->
      "token subject does not match the requested space"
  | Bad_signature ->
      "invalid token signature"
  | No_signing_key msg ->
      "could not get the token issuer's signing key: " ^ msg

let typ = function
  | Delegation ->
      "atproto-space-delegation+jwt"
  | Credential ->
      "atproto-space-credential+jwt"
  | Client_attestation ->
      "atproto-client-attestation+jwt"

(* the key in the issuer's did document that signs these *)
let signing_key_id = "#atproto"

let clock_skew_s = 5

let delegation_expiry_s = 60

let credential_expiry_s = 10 * 60

let credential_max_expiry_s = 60 * 60

(* how a space's authority is addressed in the aud of the other two tokens *)
let authority_audience authority = authority ^ "#atproto_pds"

let sign kind ~signing_key ~expires_in claims =
  let now = Util.Time.now_s () in
  let jti =
    Uuidm.v4_gen (Random.State.make_self_init ()) () |> Uuidm.to_string
  in
  Jwt.sign_jwt ~typ:(typ kind) ~kid:signing_key_id ~signing_key
    (`Assoc
       ( claims
       @ [ ("iat", `Int now)
         ; ("exp", `Int (now + expires_in))
         ; ("jti", `String jti) ] ) )

(* [did] lets whoever holds this ask for a credential for [space] *)
let create_delegation ~did ~space ~authority ~signing_key =
  sign Delegation ~signing_key ~expires_in:delegation_expiry_s
    [ ("iss", `String did)
    ; ("sub", `String space)
    ; ("aud", `String (authority_audience authority)) ]

(* lets the holder of [key], a P-256 did:key, read [space] *)
let create_credential ?(expires_in = credential_expiry_s) ~authority ~space ~key
    ~signing_key () =
  if expires_in <= 0 || expires_in > credential_max_expiry_s then
    invalid_arg "invalid space credential lifetime" ;
  if Kleidos.p256_of_did_key key = None then
    invalid_arg "space credentials can only be bound to a P-256 did:key" ;
  sign Credential ~signing_key ~expires_in
    [ ("iss", `String authority)
    ; ("sub", `String space)
    ; ("cnf", `Assoc [("kid", `String key)]) ]

let parse_claims payload =
  let member key = Yojson.Safe.Util.member key in
  let string key =
    match member key payload with
    | `String s when s <> "" ->
        Ok s
    | _ ->
        Error (Malformed (Printf.sprintf "missing token %S" key))
  in
  let optional key =
    match member key payload with
    | `Null | `String "" ->
        Ok None
    | `String s ->
        Ok (Some s)
    | _ ->
        Error (Malformed (Printf.sprintf "invalid token %S" key))
  in
  (* these are allowed to be fractional. the limits keep arithmetic on them from
     overflowing *)
  let time key =
    match member key payload with
    | `Int n when n >= 0 && n < 1_000_000_000_000_000 ->
        Some n
    | `Float f when f >= 0. && f < 1e15 ->
        Some (int_of_float (Float.floor f))
    | _ ->
        None
  in
  let* iss = string "iss" in
  let* sub = string "sub" in
  let* aud = optional "aud" in
  let* exp =
    Option.to_result ~none:(Malformed "missing token \"exp\"") (time "exp")
  in
  let* jti = string "jti" in
  let key =
    match member "cnf" payload with
    | `Assoc _ as cnf -> (
      match member "kid" cnf with `String key -> Some key | _ -> None )
    | _ ->
        None
  in
  Ok {iss; sub; aud; iat= time "iat"; exp; jti; key}

let check_claims kind claims =
  match kind with
  | (Delegation | Client_attestation) when claims.aud = None ->
      Error (Malformed "missing token \"aud\"")
  | Client_attestation when claims.iss <> claims.sub ->
      Error (Malformed "token \"iss\" and \"sub\" must both be the client id")
  | Delegation | Client_attestation ->
      Ok ()
  | Credential -> (
    match (claims.key, claims.iat) with
    | Some key, _ when Kleidos.p256_of_did_key key = None ->
        Error (Malformed "token \"cnf.kid\" must be a P-256 did:key")
    | None, _ ->
        Error (Malformed "missing token \"cnf.kid\"")
    | _, Some iat
      when claims.exp > iat && claims.exp - iat <= credential_max_expiry_s ->
        Ok ()
    | _ ->
        Error (Malformed "invalid space credential lifetime") )

(* checks everything that can be checked without the signing key, and returns the
   header's kid. the claims can't be trusted until the token has been verified *)
let parse kind token : (claims * string option, error) result =
  let* header, payload =
    match Jwt.decode_jwt token with
    | Ok ((`Assoc _ as header), (`Assoc _ as payload)) ->
        Ok (header, payload)
    | Ok _ ->
        Error (Malformed "invalid jwt")
    | Error e ->
        Error (Malformed e)
  in
  let member key = Yojson.Safe.Util.member key header in
  let* () =
    if member "typ" = `String (typ kind) then Ok ()
    else Error (Wrong_kind (Printf.sprintf "token type must be %S" (typ kind)))
  in
  let kid = match member "kid" with `String kid -> Some kid | _ -> None in
  let* () =
    if kind = Client_attestation || kid = Some signing_key_id then Ok ()
    else
      Error
        (Malformed (Printf.sprintf "token \"kid\" must be %S" signing_key_id))
  in
  let* claims = parse_claims payload in
  let* () = check_claims kind claims in
  Ok (claims, kid)

(* [get_signing_key] returns the issuer's current key as a multikey, and is only
   asked to skip its cache if the token doesn't match the key it first gave.

   the caller still has to check that the issuer is who it should be, and that
   delegation tokens and client attestations haven't been used before *)
let verify kind
    ~(get_signing_key :
       skip_cache:bool -> string -> (string, string) result Lwt.t ) ?audience
    ?subject token : (claims, error) Lwt_result.t =
  let now = Util.Time.now_s () in
  let checked =
    let* claims, _ = parse kind token in
    match claims.iat with
    | Some iat when kind = Credential && iat > now + clock_skew_s ->
        Error (Malformed "space credential issued in the future")
    | _ when now - clock_skew_s >= claims.exp ->
        Error Expired
    | _ when audience <> None && claims.aud <> audience ->
        Error Wrong_audience
    | _ when subject <> None && Some claims.sub <> subject ->
        Error Wrong_subject
    | _ ->
        Ok claims
  in
  match checked with
  | Error e ->
      Lwt.return_error e
  | Ok claims -> (
      let matches multikey =
        match Kleidos.parse_multikey_str multikey with
        | exception _ ->
            false
        | pubkey ->
            Result.is_ok (Jwt.verify_jwt ~require_low_s:true token ~pubkey)
      in
      match%lwt get_signing_key ~skip_cache:false claims.iss with
      | Error e ->
          Lwt.return_error (No_signing_key e)
      | Ok multikey when matches multikey ->
          Lwt.return_ok claims
      | Ok multikey -> (
        (* the key may have changed since it was cached *)
        match%lwt
          get_signing_key ~skip_cache:true claims.iss
        with
        | Ok fresh when fresh <> multikey && matches fresh ->
            Lwt.return_ok claims
        | Ok _ | Error _ ->
            Lwt.return_error Bad_signature ) )
