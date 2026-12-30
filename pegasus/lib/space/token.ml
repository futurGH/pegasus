(* the signed tokens that spaces use

   - a delegation token is a user's permission for an app to ask for a space
     credential, signed by the user's server
   - a space credential lets an app read a space, signed by the space's authority
     and only usable together with the app's own key (see http_sig.ml)
   - a client attestation proves which app is asking, signed by the app

   they're kept apart by their typ header. none can be used in place of another,
   or as a session, oauth or service auth token.

   each kind has its own verify function, which does everything the protocol asks
   of whoever is given that kind of token *)

let ( let* ) = Result.bind

type kind = Delegation | Credential | Client_attestation

type error =
  | Malformed of string
  | Wrong_kind of string
  | Expired
  | Wrong_issuer
  | Wrong_audience
  | Wrong_subject
  | Bad_signature
  | No_signing_key of string
  | Already_used
  | Revoked
  | Bad_request_signature of string

(* these can be shown to whoever sent the token. why a key lookup failed is only
   for the server's own logs *)
let error_message = function
  | Malformed msg | Wrong_kind msg ->
      msg
  | Expired ->
      "token expired"
  | Wrong_issuer ->
      "token issuer is not the space's authority"
  | Wrong_audience ->
      "token audience is not the space's authority"
  | Wrong_subject ->
      "token subject does not match the requested space"
  | Bad_signature ->
      "invalid token signature"
  | No_signing_key _ ->
      "could not get the token issuer's signing key"
  | Already_used ->
      "token has already been used"
  | Revoked ->
      "space credential has been revoked"
  | Bad_request_signature msg ->
      msg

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

(* the protocol sets this limit for space credentials, and only says that the
   others are short-lived. they're held to it too, because each one that's used
   has to be remembered until it expires *)
let max_expiry_s = 60 * 60

(* the authorization scheme for requests that use a space credential *)
let scheme = "Atproto-Space-Credential"

(* the did in at:space/{did}/{space type}/{space key} *)
let authority_of_space space =
  match String.split_on_char '/' space with
  | ["at:space"; authority; space_type; skey]
    when Record_validator.(
           is_did authority && is_nsid space_type && is_record_key skey ) ->
      Some authority
  | _ ->
      None

(* how a space's authority is addressed in the aud of the other two tokens *)
let audience_of_authority authority = authority ^ "#atproto_pds"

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
let create_delegation ~did ~space ~signing_key : (string, string) result =
  match authority_of_space space with
  | None ->
      Error "invalid space"
  | Some authority ->
      Ok
        (sign Delegation ~signing_key ~expires_in:delegation_expiry_s
           [ ("iss", `String did)
           ; ("sub", `String space)
           ; ("aud", `String (audience_of_authority authority)) ] )

(* lets the holder of [key], a P-256 did:key, read [space]. [signing_key] has to
   be the one that belongs to the space's authority *)
let create_credential ?(expires_in = credential_expiry_s) ~space ~key
    ~signing_key () : (string, string) result =
  match authority_of_space space with
  | None ->
      Error "invalid space"
  | Some _ when expires_in <= 0 || expires_in > max_expiry_s ->
      Error "invalid space credential lifetime"
  | Some _ when Kleidos.p256_of_did_key key = None ->
      Error "space credentials can only be bound to a P-256 did:key"
  | Some authority ->
      Ok
        (sign Credential ~signing_key ~expires_in
           [ ("iss", `String authority)
           ; ("sub", `String space)
           ; ("cnf", `Assoc [("kid", `String key)]) ] )

(* a credential's id, and when it expires in seconds *)
let describe_credential token : string * int =
  match Jwt.decode_jwt token with
  | Ok (_, payload) ->
      let open Yojson.Safe.Util in
      (payload |> member "jti" |> to_string, payload |> member "exp" |> to_int)
  | Error e ->
      invalid_arg e

open struct
  type claims =
    { iss: string
    ; sub: string  (** the space, or the client id in a client attestation *)
    ; aud: string list  (** never empty except in a space credential *)
    ; iat: int option  (** always present in a space credential *)
    ; nbf: int option
    ; exp: int
    ; jti: string
    ; key: string option
          (** cnf.kid, the did:key that can use a space credential, where it's
              always present *)
    }

  let parse_claims kind payload =
    let member key = Yojson.Safe.Util.member key in
    let string key =
      match member key payload with
      | `String s when s <> "" ->
          Ok s
      | _ ->
          Error (Malformed (Printf.sprintf "missing token %S" key))
    in
    (* these are allowed to be fractional. the limits keep arithmetic on them
       from overflowing *)
    let time key =
      match member key payload with
      | `Null ->
          Ok None
      | `Int n when n >= 0 && n < 1_000_000_000_000_000 ->
          Ok (Some n)
      | `Float f when f >= 0. && f < 1e15 ->
          Ok (Some (int_of_float (Float.floor f)))
      | _ ->
          Error (Malformed (Printf.sprintf "invalid token %S" key))
    in
    let* iss = string "iss" in
    let* sub = string "sub" in
    let* aud =
      match member "aud" payload with
      | `Null | `String "" ->
          Ok []
      | `String aud ->
          Ok [aud]
      (* some jwt libraries always make this a list *)
      | `List auds when kind = Client_attestation ->
          Ok
            (List.filter_map
               (function `String aud -> Some aud | _ -> None)
               auds )
      | _ ->
          Error (Malformed "invalid token \"aud\"")
    in
    let* iat = time "iat" in
    let* nbf = time "nbf" in
    let* exp =
      Result.bind (time "exp")
        (Option.to_result ~none:(Malformed "missing token \"exp\""))
    in
    let* jti = string "jti" in
    let key =
      match member "cnf" payload with
      | `Assoc _ as cnf -> (
        match member "kid" cnf with `String key -> Some key | _ -> None )
      | _ ->
          None
    in
    Ok {iss; sub; aud; iat; nbf; exp; jti; key}

  let check_claims kind claims =
    match kind with
    | (Delegation | Client_attestation) when claims.aud = [] ->
        Error (Malformed "missing token \"aud\"")
    | Delegation when not (Record_validator.is_did claims.iss) ->
        Error (Malformed "token \"iss\" must be a did")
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
      | _, Some iat when claims.exp > iat && claims.exp - iat <= max_expiry_s ->
          Ok ()
      | _ ->
          Error (Malformed "invalid space credential lifetime") )

  let check_times kind claims =
    let now = Util.Time.now_s () in
    let is_future = function
      | Some time ->
          time > now + clock_skew_s
      | None ->
          false
    in
    if kind = Credential && is_future claims.iat then
      Error (Malformed "space credential issued in the future")
    else if is_future claims.nbf then Error (Malformed "token isn't valid yet")
    else if now - clock_skew_s >= claims.exp then Error Expired
    else if claims.exp > now + max_expiry_s + clock_skew_s then
      Error (Malformed "token expires too far in the future")
    else Ok ()

  (* everything that can be checked without the signing key. returns the header's
     kid and alg with the claims, which can't be trusted yet *)
  let parse kind token =
    let* header, payload =
      Jwt.decode_jwt token |> Result.map_error (fun e -> Malformed e)
    in
    let member key = Yojson.Safe.Util.member key header in
    let* () =
      if member "typ" = `String (typ kind) then Ok ()
      else Error (Wrong_kind (Printf.sprintf "token type must be %S" (typ kind)))
    in
    (* the names of any extensions that have to be understood, which none are *)
    let* () =
      if member "crit" = `Null then Ok ()
      else Error (Malformed "unsupported token header \"crit\"")
    in
    let kid = match member "kid" with `String kid -> Some kid | _ -> None in
    let* alg =
      match member "alg" with
      | `String (("ES256" | "ES256K") as alg) ->
          Ok alg
      | `String _ ->
          Error Bad_signature
      | _ ->
          Error (Malformed "token \"alg\" must be a string")
    in
    let* () =
      if kind = Client_attestation || kid = Some signing_key_id then Ok ()
      else
        Error
          (Malformed (Printf.sprintf "token \"kid\" must be %S" signing_key_id))
    in
    let* claims = parse_claims kind payload in
    let* () = check_claims kind claims in
    let* () = check_times kind claims in
    Ok (claims, kid, alg)

  (* [get_signing_key] is called again without its cache if the first answer
     isn't the right key, since the issuer's keys may have changed. it can take a
     while, so the token may have expired since it was parsed *)
  let check_signature kind ~get_signing_key token claims =
    (* only the tokens that are signed with an account's key have to use its form
       of signature. apps sign with whatever library they have *)
    let any_s = kind = Client_attestation in
    let matches multikey =
      match Kleidos.parse_multikey_str multikey with
      | exception _ ->
          false
      | pubkey ->
          Result.is_ok
            (Jwt.verify_jwt ~require_low_s:(not any_s) ~any_s token ~pubkey)
    in
    match%lwt get_signing_key ~skip_cache:false with
    | Ok multikey when matches multikey ->
        Lwt.return (check_times kind claims)
    | cached -> (
      match%lwt get_signing_key ~skip_cache:true with
      | Ok multikey when Ok multikey <> cached && matches multikey ->
          Lwt.return (check_times kind claims)
      | Error e when Result.is_error cached ->
          Lwt.return_error (No_signing_key e)
      | Ok _ | Error _ ->
          Lwt.return_error Bad_signature )

  (* has to come last, so that a token only counts as used if it's valid. the key
     is a hash so that it's the same size however long the token's claims are *)
  let check_unused kind ~use_jti ({iss; jti; exp; _} as claims) =
    let key =
      `List [`String (typ kind); `String iss; `String jti]
      |> Yojson.Safe.to_string |> Digestif.SHA256.digest_string
      |> Digestif.SHA256.to_hex
    in
    match%lwt use_jti key ~until:(exp + clock_skew_s) with
    | true ->
        (* once a token has expired, it may have been used and forgotten *)
        Lwt.return (check_times kind claims)
    | false ->
        Lwt.return_error Already_used

  let check condition error = if condition then Ok () else Error error

  (* the space credential in a request *)
  let parse_credential ~headers =
    let* token =
      match List.map (String.split_on_char ' ') (headers "Authorization") with
      | [[given; token]]
        when String.lowercase_ascii given = String.lowercase_ascii scheme ->
          Ok token
      | _ ->
          Error (Malformed "missing or malformed space credential")
    in
    let* claims, _, _ = parse Credential token in
    Ok (token, claims)

  let check_not_revoked ~is_revoked claims =
    match%lwt is_revoked claims.jti with
    | true ->
        Lwt.return_error Revoked
    | false ->
        (* it may have expired since, and an expired one might not be on record as
           revoked anymore *)
        Lwt.return (check_times Credential claims)

  let is_for_authority_of space claims =
    match authority_of_space space with
    | Some authority ->
        List.mem (audience_of_authority authority) claims.aud
    | None ->
        false
end

(* checks a request to read [space] that uses a space credential, both the
   credential and the request's own signature. [audience] is the did that's being
   read from: the account whose repo it is, or the space's authority.

   [get_signing_key] returns a did's current #atproto key as a multikey.
   [is_revoked] is given the credential's jti, and says whether the authority has
   revoked it for this space *)
let verify_credential
    ~(get_signing_key :
       skip_cache:bool -> string -> (string, string) result Lwt.t )
    ~(is_revoked : string -> bool Lwt.t) ~(headers : string -> string list)
    ~space ~audience : (unit, error) Lwt_result.t =
  let checked =
    let* token, claims = parse_credential ~headers in
    let* () = check (claims.sub = space) Wrong_subject in
    let* () = check (Some claims.iss = authority_of_space space) Wrong_issuer in
    Ok (token, claims)
  in
  let open Lwt_result.Syntax in
  let* token, claims = Lwt.return checked in
  let* () =
    check_signature Credential token claims ~get_signing_key:(fun ~skip_cache ->
        get_signing_key ~skip_cache claims.iss )
  in
  let* () =
    Http_sig.verify_credential_use ~headers ~audience
      ~key:(Option.value claims.key ~default:"")
    |> Result.map_error (fun e -> Bad_request_signature e)
    |> Lwt.return
  in
  check_not_revoked ~is_revoked claims

(* checks if a request that [verify_credential] has accepted would still be. everything
   else about it stays the same *)
let check_credential_again ~is_revoked ~headers : (unit, error) Lwt_result.t =
  match parse_credential ~headers with
  | Ok (_, claims) ->
      check_not_revoked ~is_revoked claims
  | Error e ->
      Lwt.return_error e

(* checks a delegation token for [space], and returns the did of the account that
   it speaks for. the caller has to be the space's authority.

   [get_signing_key] returns a did's current #atproto key as a multikey.
   [use_jti] is given a key that's unique to the token. it has to record that the
   token has been used and return false if it already had been, in one step, and
   remember that until the time it's given, in seconds *)
let verify_delegation
    ~(get_signing_key :
       skip_cache:bool -> string -> (string, string) result Lwt.t )
    ~(use_jti : string -> until:int -> bool Lwt.t) ~space token :
    (string, error) Lwt_result.t =
  let checked =
    let* claims, _, _ = parse Delegation token in
    let* () = check (claims.sub = space) Wrong_subject in
    let* () = check (is_for_authority_of space claims) Wrong_audience in
    Ok claims
  in
  let open Lwt_result.Syntax in
  let* claims = Lwt.return checked in
  let* () =
    check_signature Delegation token claims ~get_signing_key:(fun ~skip_cache ->
        get_signing_key ~skip_cache claims.iss )
  in
  let* () = check_unused Delegation ~use_jti claims in
  Lwt.return_ok claims.iss

(* checks a client attestation given to the authority of [space], and returns the
   client id of the app that made it.

   [get_signing_key] is given that client id, and returns the key with this kid and
   for this alg from the keys that the client publishes, as a multikey. [use_jti] is
   as in verify_delegation *)
let verify_client_attestation
    ~(get_signing_key :
          skip_cache:bool
       -> kid:string option
       -> alg:string
       -> string
       -> (string, string) result Lwt.t ) ~use_jti ~space token :
    (string, error) Lwt_result.t =
  let checked =
    let* claims, kid, alg = parse Client_attestation token in
    let* () = check (is_for_authority_of space claims) Wrong_audience in
    let* () =
      check
        (Util.Syntax.is_public_url claims.iss)
        (Malformed "the issuer of a client attestation must be a client id")
    in
    Ok (claims, kid, alg)
  in
  let open Lwt_result.Syntax in
  let* claims, kid, alg = Lwt.return checked in
  let* () =
    check_signature Client_attestation token claims
      ~get_signing_key:(fun ~skip_cache ->
        get_signing_key ~skip_cache ~kid ~alg claims.iss )
  in
  let* () = check_unused Client_attestation ~use_jti claims in
  Lwt.return_ok claims.iss
