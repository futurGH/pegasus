open Alcotest
open Pegasus

let handle = "kem-test.invalid"

let new_keys () =
  let signing_key, signing_pubkey = Kleidos.K256.generate_keypair () in
  let kem_key, kem_pubkey = Kleidos.P256.generate_keypair () in
  ( Kleidos.K256.privkey_to_multikey signing_key
  , Kleidos.K256.pubkey_to_did_key signing_pubkey
  , Kleidos.P256.privkey_to_multikey kem_key
  , Kleidos.P256.pubkey_to_did_key kem_pubkey )

let genesis () =
  let _, signing_did_key, _, kem_did_key = new_keys () in
  let did, op =
    Plc.create_did Env.rotation_key signing_did_key ~kem_did_key handle
  in
  (did, op, signing_did_key, kem_did_key)

let methods_of = function
  | Plc.Operation {verification_methods; _} ->
      verification_methods
  | Plc.Tombstone _ ->
      fail "expected an operation"

let string_pairs = list (pair string string)

let result_unit = result unit string

let test_genesis () =
  let did, op, signing_did_key, kem_did_key = genesis () in
  check string_pairs "publishes both keys"
    [("atproto", signing_did_key); ("atproto_kem", kem_did_key)]
    (methods_of op) ;
  check bool "KEM key is P-256" true
    (String.starts_with ~prefix:"did:key:zDna" kem_did_key) ;
  check string "did commits to the whole operation" did
    (Plc.did_of_operation op) ;
  (* the signature has to cover the KEM key *)
  match op with
  | Tombstone _ ->
      fail "expected an operation"
  | Operation o ->
      let msg =
        Plc.unsigned_operation_to_yojson
          (Operation
             { type'= o.type'
             ; rotation_keys= o.rotation_keys
             ; verification_methods= o.verification_methods
             ; also_known_as= o.also_known_as
             ; services= o.services
             ; prev= o.prev } )
        |> Dag_cbor.encode_yojson
      in
      let signature =
        Base64.decode_exn ~pad:false ~alphabet:Base64.uri_safe_alphabet
          o.signature
        |> Bytes.of_string
      in
      check bool "signature is valid" true
        (Util.sig_matches_some_did_key ~did_keys:o.rotation_keys ~signature ~msg)

let test_recommended_credentials () =
  let signing_key, signing_did_key, kem_key, kem_did_key = new_keys () in
  let methods kem_key =
    (Plc.get_recommended_credentials ~signing_key ~kem_key ~handle ())
      .verification_methods
  in
  check string_pairs "account with a KEM key"
    [("atproto", signing_did_key); ("atproto_kem", kem_did_key)]
    (methods (Some kem_key)) ;
  check string_pairs "account without a KEM key"
    [("atproto", signing_did_key)]
    (methods None)

let test_validate () =
  let _, signing_did_key, kem_key, kem_did_key = new_keys () in
  let _, _, _, other_did_key = new_keys () in
  let op verification_methods : Plc.signed_operation =
    Operation
      { type'= "plc_operation"
      ; rotation_keys= []
      ; verification_methods
      ; also_known_as= []
      ; services= []
      ; prev= Some "prev"
      ; signature= "" }
  in
  let signing = ("atproto", signing_did_key) in
  let with_kem key = [signing; ("atproto_kem", key)] in
  let validate ~kem_key ~published methods =
    Plc.validate_kem_key ~kem_key ~published_methods:published (op methods)
  in
  let incorrect = Error "incorrect KEM key" in
  let held = Some kem_key in
  check result_unit "publishing the held key" (Ok ())
    (validate ~kem_key:held ~published:[signing] (with_kem kem_did_key)) ;
  check result_unit "keeping the held key" (Ok ())
    (validate ~kem_key:held ~published:(with_kem kem_did_key)
       (with_kem kem_did_key) ) ;
  check result_unit "publishing a different key" incorrect
    (validate ~kem_key:held ~published:[signing] (with_kem other_did_key)) ;
  check result_unit "publishing a key when none is held"
    (Error
       "this server has no KEM key for the account, so the operation can't \
        include atproto_kem" )
    (validate ~kem_key:None ~published:[signing] (with_kem other_did_key)) ;
  check result_unit "dropping the published key"
    (Error "operation would remove the KEM key")
    (validate ~kem_key:held ~published:(with_kem kem_did_key) [signing]) ;
  check result_unit "leaving out a key that isn't published" (Ok ())
    (validate ~kem_key:held ~published:[signing] [signing]) ;
  check result_unit "dropping a previous host's key" (Ok ())
    (validate ~kem_key:held ~published:(with_kem other_did_key) [signing]) ;
  check result_unit "account that predates the key" (Ok ())
    (validate ~kem_key:None ~published:[signing] [signing])

let () =
  Mirage_crypto_rng_unix.use_default () ;
  run "kem key"
    [ ( "plc"
      , [ ("genesis publishes both keys", `Quick, test_genesis)
        ; ("recommended credentials", `Quick, test_recommended_credentials)
        ; ("validate operation", `Quick, test_validate)
        ] )
    ]
