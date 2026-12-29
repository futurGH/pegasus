open Lwt.Infix

(* how an app shows that it's the one that it says it is. an app that runs on a server has
   a key for that, and publishes it in its client metadata. one that runs on people's
   devices couldn't keep a key secret, so it has none *)

type t = Public | Key of string  (** says which key, see [identify] *)

let to_string = function Public -> "none" | Key id -> id

let of_string = function "none" -> Public | id -> Key id

(* what's known about an app from what a request goes on with *)
type known =
  | Nothing  (** it doesn't go on with anything *)
  | Older
      (** with something from an older version of this, which didn't keep it *)
  | Started_by of t

let known_of_column = function
  | None ->
      Older
  | Some client_auth ->
      Started_by (of_string client_auth)

(* whether [found] can go on with it. an app can get a key later, but once it has used one,
   it has to stay with that *)
let continues ~known found =
  match known with
  | Nothing | Older | Started_by Public ->
      true
  | Started_by (Key _ as key) ->
      found = key

(* the only type of assertion that there is for this *)
let assertion_type = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"

(* since it was signed. longer ones aren't refused, but this ends them *)
let max_age_s = 60

let clock_skew_s = 5

let refuse reason = Errors.oauth "invalid_client" reason

let refuse_assertion reason = refuse ("invalid client_assertion: " ^ reason)

(* what an app's metadata says that it does *)
type method_ = No_key | Private_key_jwt | Unsupported

let method_of (metadata : Types.client_metadata) =
  match metadata.token_endpoint_auth_method with
  | "none" ->
      No_key
  | "private_key_jwt" ->
      Private_key_jwt
  | _ ->
      Unsupported

(* apps can change it at any time. each request to start signing in finds out what it is
   by then, so this is for the ones after that *)
let methods : method_ Ttl_cache.String_cache.t =
  Ttl_cache.String_cache.create ~max_size:(1024 * 1024) (10 * Util.Time.minute)
    ()

let lookups = Lookups.create methods

let look_up_method client_id : (method_, Client.error) result Lwt.t =
  match%lwt Client.fetch_client_metadata client_id with
  | metadata ->
      Lwt.return_ok (method_of metadata)
  | exception e ->
      Lwt.return_error (Client.error_of_exn e)

(* in seconds. for how long a session waits for the app's website, which goes on being
   asked after that. an app that gives up before the answer doesn't get its new tokens, so
   that would sign people out *)
let patience = ref 2.5

let wait_for ~known lookup =
  match known with
  | Nothing ->
      lookup
  | Older | Started_by _ -> (
    try%lwt Lwt_unix.with_timeout !patience (fun () -> lookup)
    with Lwt_unix.Timeout ->
      Lwt.return_error (Client.Unavailable "it takes too long") )

(* what's in an assertion, as far as it can be checked without the key *)
let parse_assertion ~client_id token =
  let header, claims =
    match Jwt.decode_jwt token with
    | Ok parts ->
        parts
    | Error reason ->
        refuse_assertion reason
  in
  let get name = Yojson.Safe.Util.member name claims in
  let time name =
    match get name with
    | `Null ->
        None
    | `Int time when time >= 0 && time < 1_000_000_000_000_000 ->
        Some time
    | `Float time when time >= 0. && time < 1e15 ->
        Some (int_of_float time)
    | _ ->
        refuse_assertion (Printf.sprintf "%S isn't a time" name)
  in
  let now = Util.Time.now_s () in
  let is_for_this_server =
    let is_issuer = ( = ) (`String Env.host_endpoint) in
    match get "aud" with
    | `List audiences ->
        List.exists is_issuer audiences
    | audience ->
        is_issuer audience
  in
  if Jwt.is_other_token_type header then
    refuse_assertion "this is another type of token" ;
  if Yojson.Safe.Util.member "crit" header <> `Null then
    refuse_assertion "\"crit\" isn't supported" ;
  if get "iss" <> `String client_id || get "sub" <> `String client_id then
    refuse_assertion "\"iss\" and \"sub\" have to be the client_id" ;
  if not is_for_this_server then
    refuse_assertion ("\"aud\" has to be " ^ Env.host_endpoint) ;
  ( match time "iat" with
  | None ->
      refuse_assertion "\"iat\" is missing"
  | Some iat when iat > now + clock_skew_s ->
      refuse_assertion "\"iat\" is in the future"
  | Some iat when iat < now - max_age_s - clock_skew_s ->
      refuse_assertion
        (Printf.sprintf "\"iat\" is more than %d seconds ago" max_age_s)
  | Some _ ->
      () ) ;
  ( match time "exp" with
  | Some exp when exp <= now - clock_skew_s ->
      refuse_assertion "it has expired"
  | _ ->
      () ) ;
  ( match time "nbf" with
  | Some nbf when nbf > now + clock_skew_s ->
      refuse_assertion "it isn't valid yet"
  | _ ->
      () ) ;
  let kid =
    match Yojson.Safe.Util.member "kid" header with
    | `String kid when kid <> "" ->
        kid
    | _ ->
        refuse_assertion "\"kid\" is missing"
  in
  let alg =
    match Yojson.Safe.Util.member "alg" header with
    | `String (("ES256" | "ES256K") as alg) ->
        alg
    | _ ->
        refuse_assertion "\"alg\" has to be ES256 or ES256K"
  in
  match get "jti" with
  | `String jti when jti <> "" ->
      (kid, alg, jti)
  | _ ->
      refuse_assertion "\"jti\" is missing"

let hash parts =
  `List (List.map (fun part -> `String part) parts)
  |> Yojson.Safe.to_string |> Digestif.SHA256.digest_string
  |> Digestif.SHA256.to_raw_string |> Jwt.b64_encode

(* sessions stay with a key, and with the name and algorithm that it's published with *)
let identify (key : Client_keys.key) =
  Key (hash [Option.value key.kid ~default:""; key.alg; key.point])

type error =
  | Unavailable of string  (** the app's website can't be reached *)
  | Refused of string * string  (** the code and the description *)

let raise_error client_id = function
  | Unavailable reason ->
      Log.warn (fun log -> log "%s: %s" (Log.short client_id) reason) ;
      Errors.oauth ~status:`Bad_Gateway "temporarily_unavailable" reason
  | Refused (code, description) ->
      Errors.oauth code description

(* the key that [token] is signed with *)
let find_key ~known ~client_id ~kid ~alg token :
    (Client_keys.key, error) result Lwt.t =
  let is_signed_with key =
    Client_keys.multikey_of_key key
    |> Kleidos.parse_multikey_str
    |> fun pubkey -> Result.is_ok (Jwt.verify_jwt ~any_s:true token ~pubkey)
  in
  let not_found reason =
    Lwt.return_error
      (Refused ("invalid_client", "invalid client_assertion: " ^ reason))
  in
  let rec find ~skip_cache =
    match%lwt
      Client_keys.find_key ~skip_cache ~wait:(wait_for ~known) ~kid:(Some kid)
        ~alg client_id
    with
    | Ok key when is_signed_with key ->
        Lwt.return_ok key
    | Error (Unavailable reason) ->
        Lwt.return_error
          (Unavailable ("failed to fetch the client's keys: " ^ reason))
    | _ when not skip_cache ->
        (* it could be a new one *)
        find ~skip_cache:true
    | Ok _ ->
        not_found "the signature is wrong"
    | Error (Not_found reason) ->
        not_found reason
    | Error (Wrong reason) ->
        Lwt.return_error
          (Refused
             ( "invalid_client_metadata"
             , "the client's keys can't be used: " ^ reason ) )
  in
  find ~skip_cache:false

let verify_assertion db ~known ~client_id ~assertion_type:typ token :
    (t, error) result Lwt.t =
  if typ <> Some assertion_type then
    refuse ("client_assertion_type has to be " ^ assertion_type) ;
  let received_at = Util.Time.now_s () in
  let kid, alg, jti = parse_assertion ~client_id token in
  match%lwt find_key ~known ~client_id ~kid ~alg token with
  | Error _ as error ->
      Lwt.return error
  | Ok key -> (
      (* it isn't valid for as long as this, also if finding the key took a while *)
      let until = received_at + (2 * (max_age_s + clock_skew_s)) in
      match%lwt
        Data_store.use_space_token db ~until
          ~key:(hash ["client_assertion"; client_id; jti])
      with
      | true ->
          Lwt.return_ok (identify key)
      | false ->
          refuse_assertion "its \"jti\" has been used before" )

(* checks that a request is from [client_id], as it says. [metadata] is for when that was
   just fetched. raises an error if it's not from this app *)
let authenticate db known ?metadata ~client_id ~assertion_type ~assertion () :
    t Lwt.t =
  Option.iter
    (fun metadata ->
      Ttl_cache.String_cache.set methods client_id (method_of metadata) )
    metadata ;
  let find_method ~skip_cache =
    wait_for ~known
      (Lookups.find lookups ~skip_cache ~look_up:look_up_method client_id)
  in
  let verify token =
    verify_assertion db ~known ~client_id ~assertion_type token
  in
  let or_raise = function
    | Ok found ->
        Lwt.return found
    | Error error ->
        raise_error client_id error
  in
  let rec check ~skip_cache =
    match%lwt find_method ~skip_cache with
    | Ok No_key ->
        Lwt.return Public
    | Ok Private_key_jwt -> (
      match (assertion, known) with
      | Some token, _ ->
          verify token >>= or_raise
      | None, _ when not skip_cache ->
          (* it could have stopped using keys *)
          check ~skip_cache:true
      | None, (Older | Started_by Public) ->
          (* the ones who signed in before it had a key can't go on. they'd be stuck with
             an error that doesn't make the app sign them out *)
          Errors.oauth "invalid_grant"
            "client_assertion is missing. people who signed in before the \
             client used keys have to sign in again"
      | None, (Nothing | Started_by (Key _)) ->
          refuse
            "client_assertion is missing. the client's \
             token_endpoint_auth_method is private_key_jwt" )
    | Ok Unsupported ->
        Errors.oauth "invalid_client_metadata"
          "token_endpoint_auth_method has to be none or private_key_jwt"
    | Error _ when known = Started_by Public ->
        (* people can go on using an app while its website is down *)
        Lwt.return Public
    | Error (Client.Unavailable reason) ->
        raise_error client_id
          (Unavailable ("failed to fetch client metadata: " ^ reason))
    | Error (Client.Wrong reason) ->
        Errors.oauth "invalid_client_metadata"
          ("the client metadata can't be used: " ^ reason)
  in
  match (known, assertion) with
  | Started_by (Key _), Some token -> (
    match%lwt verify token with
    | Error (Refused _ as error) -> (
      (* it could have stopped using keys *)
      match%lwt
        find_method ~skip_cache:true
      with
      | Ok No_key ->
          Lwt.return Public
      | _ ->
          raise_error client_id error )
    | result ->
        or_raise result )
  | _ ->
      check ~skip_cache:false
