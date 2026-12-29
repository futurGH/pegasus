(* the keys that apps publish to be recognized by. they're in an app's client metadata, or
   where that says they are *)

(* encoding one as a multikey takes a while, so that's only done with the one that a token
   is signed with *)
type key = {kid: string option; alg: string; point: string}

(* anyone can make this server ask for these, so an app has to do with less than other
   documents can have *)
let max_size = 64 * 1024

let max_keys = 100

(* every member that a private key can have *)
let private_members = ["d"; "p"; "q"; "dp"; "dq"; "qi"; "oth"; "k"; "priv"]

(* none for one that can't be used to check signatures here *)
let key_of_jwk : Yojson.Safe.t -> key option = function
  | `Assoc fields -> (
      let get name = List.assoc_opt name fields in
      let is_one_of allowed name =
        match get name with
        | None | Some `Null ->
            true
        | Some value ->
            List.mem value allowed
      in
      let alg =
        match (get "kty", get "crv") with
        | Some (`String "EC"), Some (`String "P-256") ->
            Some "ES256"
        | Some (`String "EC"), Some (`String "secp256k1") ->
            Some "ES256K"
        | _ ->
            None
      in
      let coordinate name =
        match get name with
        | Some (`String encoded) -> (
          match Jwt.b64_decode encoded with
          | decoded when String.length decoded = 32 ->
              Some decoded
          | _ | (exception _) ->
              None )
        | _ ->
            None
      in
      let can_verify =
        match get "key_ops" with
        | None | Some `Null ->
            true
        | Some (`List operations) ->
            List.mem (`String "verify") operations
        | Some _ ->
            false
      in
      match (alg, coordinate "x", coordinate "y") with
      | Some alg, Some x, Some y
        when is_one_of [`String alg] "alg"
             && is_one_of [`String "sig"] "use"
             && is_one_of [] "revoked" && can_verify
             && not
                  (List.exists
                     (fun name -> List.mem_assoc name fields)
                     private_members ) -> (
          let point = x ^ y in
          match get "kid" with
          | None | Some `Null ->
              Some {kid= None; alg; point}
          | Some (`String kid) ->
              Some {kid= Some kid; alg; point}
          | Some _ ->
              None )
      | _ ->
          None )
  | _ ->
      None

let keys_of_jwks jwks : key list =
  match Yojson.Safe.Util.member "keys" jwks with
  | `List jwks when List.compare_length_with jwks max_keys > 0 ->
      failwith "too many keys"
  | `List jwks ->
      List.filter_map key_of_jwk jwks
  | _ ->
      failwith "invalid jwks"

let fetch client_id : key list Lwt.t =
  let member = Yojson.Safe.Util.member in
  let%lwt metadata = Client.fetch_json ~max_size client_id in
  if member "client_id" metadata <> `String client_id then
    failwith "client_id mismatch"
  else
    match (member "jwks" metadata, member "jwks_uri" metadata) with
    | `Null, `String uri ->
        (* some servers don't say what type it is *)
        Client.fetch_json ~max_size ~needs_type:false uri
        |> Lwt.map keys_of_jwks
    | `Null, _ ->
        failwith "the client doesn't have any keys"
    | jwks, _ ->
        Lwt.return (keys_of_jwks jwks)

(* everything that can be left of a document with [max_size] fits *)
let cache : key list Ttl_cache.String_cache.t =
  Ttl_cache.String_cache.create
    ~max_size:(8 * 1024 * 1024)
    ~max_entry_size:(2 * max_size)
    (* an app that removes a key wants it to stop working *)
    (10 * Util.Time.minute)
    ()

let lookups = Lookups.create cache

(* in seconds *)
let timeout = ref 10.

let look_up client_id : (key list, string) result Lwt.t =
  try%lwt
    Lwt_unix.with_timeout !timeout (fun () -> fetch client_id) |> Lwt_result.ok
  with e -> Lwt.return_error (Client.describe_error e)

type error =
  | Unavailable of string  (** the app's keys aren't known *)
  | Not_found of string

let multikey_of_key {alg; point; _} =
  let (module Curve : Kleidos.CURVE) =
    if alg = "ES256" then (module Kleidos.P256) else (module Kleidos.K256)
  in
  Curve.pubkey_to_multikey (Bytes.of_string ("\x04" ^ point))

(* the app's key for [alg] with this kid. without a kid, the only one for [alg] *)
let find_key ?skip_cache ~kid ~alg client_id : (key, error) result Lwt.t =
  match%lwt Lookups.find lookups ?skip_cache ~look_up client_id with
  | Error e ->
      Lwt.return_error (Unavailable e)
  | Ok keys -> (
      let fits (key : key) =
        key.alg = alg && (Option.is_none kid || key.kid = kid)
      in
      match List.filter fits keys with
      | [key] ->
          Lwt.return_ok key
      | [] ->
          Lwt.return_error (Not_found "the client doesn't have this key")
      | _ ->
          Lwt.return_error
            (Not_found "the client has more than one key that this could be") )

(* the same as a multikey *)
let find ?skip_cache ~kid ~alg client_id : (string, string) result Lwt.t =
  match%lwt find_key ?skip_cache ~kid ~alg client_id with
  | Ok key ->
      Lwt.return_ok (multikey_of_key key)
  | Error (Unavailable e | Not_found e) ->
      Lwt.return_error e
