(* the keys that apps publish to be recognized by. they're in an app's client metadata, or
   where that says they are *)

type key = {kid: string option; multikey: string}

let fetch_json url : Yojson.Safe.t Lwt.t =
  let%lwt response, body =
    (* the app is who controls this address, not where it leads to *)
    Util.Http.fetch_response ~public_only:true ~max_redirects:0
      ~headers:(Http.Header.of_list [("Accept", "application/json")])
      (Uri.of_string url)
  in
  if Http.Response.status response <> `OK then
    failwith
      ( "got http "
      ^ Http.Status.to_string (Http.Response.status response)
      ^ " from " ^ url )
  else if not (Util.Http.is_json response) then
    (* others could have uploaded it to the same server *)
    failwith ("not served as json: " ^ url)
  else Lwt.return (Json_input.of_existing_string body)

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
      let curve =
        match (get "kty", get "crv") with
        | Some (`String "EC"), Some (`String "P-256") ->
            Some ("ES256", (module Kleidos.P256 : Kleidos.CURVE))
        | Some (`String "EC"), Some (`String "secp256k1") ->
            Some ("ES256K", (module Kleidos.K256 : Kleidos.CURVE))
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
      match (curve, coordinate "x", coordinate "y") with
      | Some (alg, (module Curve)), Some x, Some y
        when is_one_of [`String alg] "alg"
             && is_one_of [`String "sig"] "use"
             && is_one_of [] "revoked" && can_verify
             && not
                  (List.exists
                     (fun name -> List.mem_assoc name fields)
                     private_members ) -> (
          let multikey =
            Curve.pubkey_to_multikey (Bytes.of_string ("\x04" ^ x ^ y))
          in
          match get "kid" with
          | None | Some `Null ->
              Some {kid= None; multikey}
          | Some (`String kid) ->
              Some {kid= Some kid; multikey}
          | Some _ ->
              None )
      | _ ->
          None )
  | _ ->
      None

let keys_of_jwks jwks : key list =
  match Yojson.Safe.Util.member "keys" jwks with
  | `List jwks ->
      List.filter_map key_of_jwk jwks
  | _ ->
      failwith "invalid jwks"

let fetch client_id : key list Lwt.t =
  let member = Yojson.Safe.Util.member in
  let%lwt metadata = fetch_json client_id in
  if member "client_id" metadata <> `String client_id then
    failwith "client_id mismatch"
  else
    match (member "jwks" metadata, member "jwks_uri" metadata) with
    | `Null, `String uri ->
        Lwt.map keys_of_jwks (fetch_json uri)
    | `Null, _ ->
        failwith "the client doesn't have any keys"
    | jwks, _ ->
        Lwt.return (keys_of_jwks jwks)

let cache : key list Ttl_cache.String_cache.t =
  Ttl_cache.String_cache.create
    ~max_size:(8 * 1024 * 1024)
    ~max_entry_size:(64 * 1024) Util.Time.hour ()

let lookups = Lookups.create cache

(* in seconds *)
let timeout = ref 10.

let look_up client_id : (key list, string) result Lwt.t =
  try%lwt
    let%lwt keys = Lwt_unix.with_timeout !timeout (fun () -> fetch client_id) in
    Ttl_cache.String_cache.set cache client_id keys ;
    Lwt.return_ok keys
  with exn -> Lwt.return_error (Printexc.to_string exn)

(* the app's key with this kid as a multikey. without a kid, the only one it has *)
let find ?skip_cache ~kid client_id : (string, string) result Lwt.t =
  match%lwt Lookups.find lookups ?skip_cache ~look_up client_id with
  | Error e ->
      Lwt.return_error e
  | Ok keys -> (
    match List.filter (fun key -> Option.is_none kid || key.kid = kid) keys with
    | [{multikey; _}] ->
        Lwt.return_ok multikey
    | [] ->
        Lwt.return_error "the client doesn't have this key"
    | _ ->
        Lwt.return_error "the client has more than one key that this could be" )
