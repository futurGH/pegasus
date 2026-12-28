(* the secret export feature of HPKE, https://www.rfc-editor.org/rfc/rfc9180

   covers a single ciphersuite: DHKEM(P-256, HKDF-SHA256), HKDF-SHA256 and the
   Export-only AEAD, in base mode. nothing is encrypted with it *)

open Hacl_star.Hacl

let secret_length = 32

let uint16_be n =
  let b = Bytes.create 2 in
  Bytes.set_uint16_be b 0 n ; b

let concat = Bytes.concat Bytes.empty

let str = Bytes.of_string

let version = str "HPKE-v1"

let kem_id = concat [str "KEM"; uint16_be 0x0010]

let suite_id =
  concat [str "HPKE"; uint16_be 0x0010; uint16_be 0x0001; uint16_be 0xffff]

let mode_base = str "\x00"

let labeled_extract id ~salt label ikm =
  HKDF_SHA2_256.extract ~salt ~ikm:(concat [version; id; str label; ikm])

let labeled_expand id ~prk label info =
  HKDF_SHA2_256.expand ~prk
    ~info:(concat [uint16_be secret_length; version; id; str label; info])
    ~size:secret_length

(* [dh] is the x-coordinate of the point both sides agree on; [enc] and
   [recipient] are the ephemeral and long-term public keys, uncompressed *)
let export_secret ~info ~dh ~enc ~recipient =
  let empty = Bytes.empty in
  (* the secret from the key exchange *)
  let eae_prk = labeled_extract kem_id ~salt:empty "eae_prk" dh in
  let kem_secret =
    labeled_expand kem_id ~prk:eae_prk "shared_secret" (concat [enc; recipient])
  in
  (* the key schedule, with no pre-shared key *)
  let psk_id_hash = labeled_extract suite_id ~salt:empty "psk_id_hash" empty in
  let info_hash = labeled_extract suite_id ~salt:empty "info_hash" info in
  let context = concat [mode_base; psk_id_hash; info_hash] in
  let secret = labeled_extract suite_id ~salt:kem_secret "secret" empty in
  let exporter_secret = labeled_expand suite_id ~prk:secret "exp" context in
  (* the export, with an empty exporter context *)
  labeled_expand suite_id ~prk:exporter_secret "sec" empty
