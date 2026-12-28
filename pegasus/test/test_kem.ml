open Alcotest

let of_hex s =
  Bytes.init
    (String.length s / 2)
    (fun i -> Char.chr (int_of_string ("0x" ^ String.sub s (i * 2) 2)))

let secret = result bytes string

let privkey =
  of_hex "62c3868357a464f8461d03aa0182c7cebcde841036aea7230ddc7339f1088346"

let did_key_of privkey =
  Kleidos.P256.(pubkey_to_did_key (derive_pubkey ~privkey))

let k256_did_key = "did:key:zQ3shS9i8ufXsDMmNUWAzJDryVeJeQjh2cQNVA6Sc3r9W8wnv"

(* the keys are from the export-only P-256 entry of the HPKE test vectors, and
   the expected secret is from the tests of @atproto/space *)
let test_vector () =
  let key_share =
    of_hex
      "04d804370b7e24b94749eb1dc8df6d4d4a5d75f9effad01739ebcad5c54a40d57aaa8b4190fc124dbde2e4f1e1d1b012a3bc4038157dc29b55533a932306d8d38d"
    |> Hacl_star.Hacl.P256.uncompressed_to_raw |> Option.get
    |> Hacl_star.Hacl.P256.raw_to_compressed |> Kleidos.P256.pubkey_to_did_key
  in
  check secret "matches hpke"
    (Ok
       (of_hex
          "2060e0558d1b34c10086bc137f849bb79ba59fcdc30544418e35c9cd301f0d0d" )
    )
    (Kleidos.Kem.decapsulate ~privkey ~key_share)

let test_round_trip () =
  for _ = 1 to 20 do
    let privkey, _ = Kleidos.P256.generate_keypair () in
    let other, _ = Kleidos.P256.generate_keypair () in
    let key_share, expected =
      Result.get_ok (Kleidos.Kem.encapsulate ~recipient:(did_key_of privkey))
    in
    check int "secret length" 32 (Bytes.length expected) ;
    check secret "both sides agree" (Ok expected)
      (Kleidos.Kem.decapsulate ~privkey ~key_share) ;
    check bool "another key disagrees" false
      (Kleidos.Kem.decapsulate ~privkey:other ~key_share = Ok expected)
  done ;
  let recipient = did_key_of privkey in
  let first = Result.get_ok (Kleidos.Kem.encapsulate ~recipient) in
  let second = Result.get_ok (Kleidos.Kem.encapsulate ~recipient) in
  check bool "new key share every time" false (fst first = fst second) ;
  check bool "new secret every time" false (snd first = snd second)

let with_prefix prefix key =
  "did:key:"
  ^ ( Multibase.encode_t `Base58btc (prefix ^ Bytes.to_string key)
    |> Result.get_ok )

let test_invalid_keys () =
  let p256 = Bytes.to_string Kleidos.P256.public_prefix in
  let pubkey = Kleidos.P256.derive_pubkey ~privkey in
  let valid = did_key_of privkey in
  check (option bytes) "valid" (Some pubkey) (Kleidos.p256_of_did_key valid) ;
  check string "same as built by hand" valid (with_prefix p256 pubkey) ;
  (* an x that isn't on the curve *)
  let off_curve = Bytes.cat (Bytes.of_string "\x02") (Bytes.make 32 '\xff') in
  let bad_format = Bytes.copy pubkey in
  Bytes.set bad_format 0 '\x05' ;
  List.iter
    (fun (name, key_share) ->
      check (option bytes) name None (Kleidos.p256_of_did_key key_share) ;
      check bool (name ^ " as a key share") true
        (Result.is_error (Kleidos.Kem.decapsulate ~privkey ~key_share)) ;
      check bool (name ^ " as a recipient") true
        (Result.is_error (Kleidos.Kem.encapsulate ~recipient:key_share)) )
    [ ("empty", "")
    ; ("no key", "did:key:")
    ; ("no did", String.sub valid 8 (String.length valid - 8))
    ; ("another did method", "did:plc:" ^ String.make 49 'z')
    ; ("not base58", "did:key:z" ^ String.make 48 '0')
    ; ("another multibase", "did:key:m" ^ String.make 48 'A')
    ; ("k256", k256_did_key)
    ; ("private key", with_prefix "\x86\x26" privkey)
    ; ( "private key as long as a public one"
      , with_prefix "\x86\x26" (Bytes.cat (Bytes.of_string "\x02") privkey) )
    ; ( "uncompressed"
      , with_prefix p256
          Hacl_star.Hacl.P256.(
            compressed_to_raw pubkey |> Option.get |> raw_to_uncompressed ) )
    ; ("too short", with_prefix p256 (Bytes.sub pubkey 0 32))
    ; ("too long", with_prefix p256 (Bytes.cat pubkey (Bytes.make 1 '\x00')))
    ; ("not on the curve", with_prefix p256 off_curve)
    ; ("invalid point format", with_prefix p256 bad_format)
    ; ("trailing character", valid ^ "z")
    ; ("trailing newline", valid ^ "\n")
    ; ("with a fragment", valid ^ "#key")
    ; ("very long", "did:key:z" ^ String.make 1_000_000 '2') ] ;
  List.iter
    (fun (name, privkey) ->
      check bool name true
        (Result.is_error (Kleidos.Kem.decapsulate ~privkey ~key_share:valid)) )
    [ ("empty private key", Bytes.empty)
    ; ("short private key", Bytes.make 31 '\x01')
    ; ("zero private key", Bytes.make 32 '\x00')
    ; ("private key above the order", Bytes.make 32 '\xff') ]

let () =
  Mirage_crypto_rng_unix.use_default () ;
  run "kem"
    [ ( "kem"
      , [ ("hpke vector", `Quick, test_vector)
        ; ("round trip", `Quick, test_round_trip)
        ; ("invalid keys", `Quick, test_invalid_keys) ] ) ]
