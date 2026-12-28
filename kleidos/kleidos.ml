open struct
  let to_multikey key ~prefix : string =
    match
      Multibase.encode_t `Base58btc (Bytes.to_string @@ Bytes.cat prefix key)
    with
    | Ok multikey ->
        multikey
    | Error (`Msg msg) ->
        failwith (Format.sprintf "failed to encode key as multikey: %s" msg)

  (* more than any key we support needs *)
  let max_multikey_length = 128

  let bytes_of_multikey multikey : bytes =
    if String.length multikey > max_multikey_length then
      failwith "multikey is too long" ;
    match Multibase.decode multikey with
    | Ok (_, k) ->
        Bytes.of_string k
    | Error (`Msg msg) ->
        failwith msg
    | Error (`Unsupported e) ->
        failwith
          ( "unsupported key multibase encoding "
          ^ Multibase.Encoding.to_string e )
end

module type CURVE = sig
  val name : string

  val public_prefix : bytes

  val private_prefix : bytes

  val normalize_pubkey_to_raw : bytes -> bytes

  val low_s_normalize_signature : bytes -> bytes

  val sign : privkey:bytes -> msg:bytes -> bytes

  val verify : pubkey:bytes -> msg:bytes -> signature:bytes -> bool

  val is_valid_privkey : bytes -> bool

  val derive_pubkey : privkey:bytes -> bytes

  val generate_keypair : unit -> bytes * bytes

  val privkey_to_multikey : bytes -> string

  val pubkey_to_multikey : bytes -> string

  val pubkey_to_did_key : bytes -> string
end

module K256 : CURVE = struct
  open Hacl_star.Hacl

  let name = "K256"

  let public_prefix = Bytes.of_string "\xe7\x01"

  let private_prefix = Bytes.of_string "\x81\x26"

  let normalize_pubkey_to_raw key : bytes =
    match Bytes.length key with
    | 64 ->
        key
    | 65 -> (
      match K256.uncompressed_to_raw key with
      | Some raw ->
          raw
      | None ->
          failwith "invalid uncompressed key" )
    | 33 -> (
      match K256.compressed_to_raw key with
      | Some raw ->
          raw
      | None ->
          failwith "invalid compressed key" )
    | len ->
        failwith ("invalid key length: " ^ string_of_int len)

  let low_s_normalize_signature = Low_s.normalize_k256

  let sign ~privkey ~msg : bytes =
    let hashed = SHA2_256.hash msg in
    let k = Rfc6979.k_for_k256 ~privkey ~msg in
    match K256.Libsecp256k1.sign ~sk:privkey ~msg:hashed ~k with
    | Some sgn ->
        Low_s.normalize_k256 sgn
    | None ->
        failwith "failed to sign message"

  let verify ~pubkey ~msg ~signature : bool =
    let hashed = SHA2_256.hash msg in
    let pk = normalize_pubkey_to_raw pubkey in
    K256.Libsecp256k1.verify ~pk ~msg:hashed ~signature

  let is_valid_privkey privkey : bool = K256.valid_sk ~sk:privkey

  let derive_pubkey ~privkey : bytes =
    if not (is_valid_privkey privkey) then failwith "invalid p256 private key" ;
    match K256.secret_to_public ~sk:privkey with
    | Some pubkey ->
        K256.raw_to_compressed pubkey
    | None ->
        failwith "failed to derive public key"

  let generate_keypair () : bytes * bytes =
    (* P256 is fine for generating a privkey for either curve,
       but the accompanying public key won't work K256 *)
    let open Mirage_crypto_ec.P256.Dsa in
    let privkey = generate () |> fst |> priv_to_octets |> Bytes.of_string in
    (privkey, derive_pubkey ~privkey)

  let privkey_to_multikey privkey : string =
    to_multikey privkey ~prefix:private_prefix

  let pubkey_to_multikey pubkey : string =
    to_multikey pubkey ~prefix:public_prefix

  let pubkey_to_did_key pubkey : string = "did:key:" ^ pubkey_to_multikey pubkey
end

module P256 : CURVE = struct
  open Hacl_star.Hacl

  let name = "P256"

  let public_prefix = Bytes.of_string "\x80\x24"

  let private_prefix = Bytes.of_string "\x86\x26"

  let normalize_pubkey_to_raw key : bytes =
    match Bytes.length key with
    | 64 | 32 ->
        key
    | 65 -> (
      match P256.uncompressed_to_raw key with
      | Some raw ->
          raw
      | None ->
          failwith "invalid uncompressed key" )
    | 33 -> (
      match P256.compressed_to_raw key with
      | Some raw ->
          raw
      | None ->
          failwith "invalid compressed key" )
    | len ->
        failwith ("invalid key length: " ^ string_of_int len)

  let low_s_normalize_signature = Low_s.normalize_p256

  let sign ~privkey ~msg : bytes =
    let hashed = SHA2_256.hash msg in
    let k = Rfc6979.k_for_p256 ~privkey ~msg in
    match P256.sign ~sk:privkey ~msg:hashed ~k with
    | Some sgn ->
        Low_s.normalize_p256 sgn
    | None ->
        failwith "failed to sign message"

  let verify ~pubkey ~msg ~signature : bool =
    let hashed = SHA2_256.hash msg in
    let pk = normalize_pubkey_to_raw pubkey in
    P256.verify ~pk ~msg:hashed ~signature

  let is_valid_privkey privkey : bool = P256.valid_sk ~sk:privkey

  let derive_pubkey ~privkey : bytes =
    if not (is_valid_privkey privkey) then failwith "invalid p256 private key" ;
    match P256.dh_initiator ~sk:privkey with
    | Some pubkey ->
        P256.raw_to_compressed pubkey
    | None ->
        failwith "failed to derive public key"

  let generate_keypair () : bytes * bytes =
    (* don't know why but the pubkey returned by generate () fails to validate
       so we derive our own *)
    let open Mirage_crypto_ec.P256.Dsa in
    let privkey = generate () |> fst |> priv_to_octets |> Bytes.of_string in
    (privkey, derive_pubkey ~privkey)

  let privkey_to_multikey privkey : string =
    to_multikey privkey ~prefix:private_prefix

  let pubkey_to_multikey pubkey : string =
    to_multikey pubkey ~prefix:public_prefix

  let pubkey_to_did_key pubkey : string = "did:key:" ^ pubkey_to_multikey pubkey
end

type key = bytes * (module CURVE)

let parse_multikey_bytes bytes : key =
  if Bytes.length bytes < 3 then failwith "multikey too short" ;
  let b0 = int_of_char (Bytes.get bytes 0) in
  let b1 = int_of_char (Bytes.get bytes 1) in
  let type_code = (b0 lsl 8) lor b1 in
  let key = Bytes.sub bytes 2 (Bytes.length bytes - 2) in
  match type_code with
  | 0x8626 ->
      (* p256 privkey *)
      (key, (module P256 : CURVE))
  | 0x8024 ->
      (* p256 pubkey *)
      (key, (module P256 : CURVE))
  | 0x8126 ->
      (* k256 privkey *)
      (key, (module K256 : CURVE))
  | 0xe701 ->
      (* k256 pubkey *)
      (key, (module K256 : CURVE))
  | _ ->
      failwith (Printf.sprintf "invalid key type 0x%04x" type_code)

let parse_multikey_str multikey : key =
  multikey |> bytes_of_multikey |> parse_multikey_bytes

let sign ~privkey ~msg : bytes =
  let privkey, (module Curve : CURVE) = privkey in
  Curve.sign ~privkey ~msg

let verify ~pubkey ~msg ~signature : bool =
  let pubkey, (module Curve : CURVE) = pubkey in
  Curve.verify ~pubkey ~msg ~signature

let pubkey_to_did_key pubkey : string =
  let pubkey, (module Curve : CURVE) = pubkey in
  Curve.pubkey_to_did_key pubkey

let derive_pubkey privkey : key =
  let privkey, (module Curve : CURVE) = privkey in
  (Curve.derive_pubkey ~privkey, (module Curve : CURVE))

let privkey_to_multikey privkey : string =
  let privkey, (module Curve : CURVE) = privkey in
  Curve.privkey_to_multikey privkey

let did_key_prefix = "did:key:"

(* the compressed public key in a p256 did:key, or none if it's anything else.
   private keys are refused, unlike in parse_multikey_str *)
let p256_of_did_key did_key : bytes option =
  (* decoding base58 is slow for long input, and a p256 key is always 57 long *)
  if
    String.length did_key <> 57
    || not (String.starts_with ~prefix:(did_key_prefix ^ "z") did_key)
  then None
  else
    let start = String.length did_key_prefix in
    match
      bytes_of_multikey
        (String.sub did_key start (String.length did_key - start))
    with
    | exception _ ->
        None
    | bytes ->
        let key = Bytes.sub bytes 2 (max 0 (Bytes.length bytes - 2)) in
        if
          Bytes.length bytes = 35
          && Bytes.equal (Bytes.sub bytes 0 2) P256.public_prefix
          && Option.is_some (Hacl_star.Hacl.P256.compressed_to_raw key)
        then Some key
        else None

(* the shared secret that a server and a reader use to authenticate one response
   from a space, established with the account's #atproto_kem key *)
module Kem = struct
  module Curve = Hacl_star.Hacl.P256

  let info = Bytes.of_string "atproto-mac"

  let raw_of_did_key did_key =
    Option.bind (p256_of_did_key did_key) Curve.compressed_to_raw

  let derive ~privkey ~peer ~enc ~recipient =
    match Curve.dh_responder ~sk:privkey ~pk:peer with
    | None ->
        Error "key exchange failed"
    | Some point ->
        Ok
          (Hpke.export_secret ~info ~dh:(Bytes.sub point 0 32)
             ~enc:(Curve.raw_to_uncompressed enc)
             ~recipient:(Curve.raw_to_uncompressed recipient) )

  (* the server's side, given the one-time public key that the reader sent *)
  let decapsulate ~privkey ~key_share : (bytes, string) result =
    if Bytes.length privkey <> 32 || not (Curve.valid_sk ~sk:privkey) then
      Error "invalid KEM private key"
    else
      match (raw_of_did_key key_share, Curve.dh_initiator ~sk:privkey) with
      | Some enc, Some recipient ->
          derive ~privkey ~peer:enc ~enc ~recipient
      | _ ->
          Error "KEM key must be a P-256 did:key"

  (* the reader's side, which returns the one-time public key to send, along with
     the secret. every request needs a new pair *)
  let encapsulate ~recipient : (string * bytes, string) result =
    let privkey, pubkey = P256.generate_keypair () in
    match (raw_of_did_key recipient, Curve.compressed_to_raw pubkey) with
    | Some recipient, Some enc ->
        derive ~privkey ~peer:recipient ~enc ~recipient
        |> Result.map (fun secret -> (P256.pubkey_to_did_key pubkey, secret))
    | _ ->
        Error "KEM key must be a P-256 did:key"
end
