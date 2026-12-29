(* http message signatures: https://www.rfc-editor.org/rfc/rfc9421

   spaces use them in two ways: apps sign requests that use a space credential,
   and servers authenticate what they return with a mac (see space/mac.ml).

   a signature is told apart by its tag and never by its label, since anything
   between the two sides may relabel it *)

module Sf = Structured_field

let ( let* ) = Result.bind

(* all of a message's values for a field, combined the way http defines *)
let combined_header (headers : string -> string list) name =
  match headers name with
  | [] ->
      None
  | values ->
      Some (String.concat ", " values)

let members_with_tag (dictionary : Sf.dictionary) tag =
  List.filter_map
    (function
      | label, Sf.Inner_list ((_, params) as list)
        when List.assoc_opt "tag" params = Some (Sf.String tag) ->
          Some (label, list)
      | _ ->
          None )
    dictionary

let serialize_components components = Sf.serialize_inner_list (components, [])

(* what a signature actually signs. values are in the same order as components *)
let signature_base ~components ~values ~params =
  List.map2
    (fun component value ->
      Sf.serialize_item component ^ ": " ^ String.trim value )
    components values
  @ ["\"@signature-params\": " ^ params]
  |> String.concat "\n"

(* finds the only signature with a tag and checks that it's of the expected
   kind, returning its serialized parameters and its bytes. parameters that
   aren't checked are still signed over, but otherwise ignored *)
let find_signature ~signature_input ~signature ~tag ~components ~alg ~key_id :
    (string * string, string) result =
  let parse name = function
    | None ->
        Error (Printf.sprintf "missing %s header" name)
    | Some value ->
        Sf.parse_dictionary value
        |> Result.map_error (Printf.sprintf "malformed %s header: %s" name)
  in
  let* inputs = parse "Signature-Input" signature_input in
  let* signatures = parse "Signature" signature in
  let* label, ((covered, params) as input) =
    match members_with_tag inputs tag with
    | [member] ->
        Ok member
    | [] ->
        Error (Printf.sprintf "no signature with tag %S" tag)
    | _ ->
        Error (Printf.sprintf "more than one signature with tag %S" tag)
  in
  let* signature =
    match List.assoc_opt label signatures with
    | Some (Sf.Item (Sf.Bytes signature, [])) ->
        Ok signature
    | _ ->
        Error (Printf.sprintf "missing or malformed signature with tag %S" tag)
  in
  let expected = serialize_components components in
  let matches name value =
    match List.assoc_opt name params with
    | None ->
        true
    | Some param ->
        param = Sf.String value
  in
  if serialize_components covered <> expected then
    Error (Printf.sprintf "signature must cover exactly %s" expected)
  else if not (matches "alg" alg) then
    Error (Printf.sprintf "signature algorithm must be %s" alg)
  else if not (matches "keyid" key_id) then
    Error "signature keyid does not match the expected key"
  else Ok (Sf.serialize_inner_list input, signature)

let credential_tag = "atproto-space-credential"

let credential_components : Sf.item list =
  [(Sf.String "authorization", []); (Sf.String "atproto-space-audience", [])]

let wrong_audience = "space audience does not match the request"

(* checks that a request was signed by [key], the did:key that its space
   credential is bound to, and for [audience]. this doesn't check the credential
   itself, which Space.Token.verify_credential does as well as this *)
let verify_credential_use ~(headers : string -> string list) ~audience ~key :
    (unit, string) result =
  let single name =
    match headers name with
    | [value] when String.trim value <> "" ->
        Ok value
    | _ ->
        Error (Printf.sprintf "missing or repeated %s header" name)
  in
  let* pubkey =
    Option.to_result ~none:"signature key must be a P-256 did:key"
      (Kleidos.p256_of_did_key key)
  in
  let* authorization = single "Authorization" in
  let* signed_audience = single "Atproto-Space-Audience" in
  let* params, signature =
    find_signature
      ~signature_input:(combined_header headers "Signature-Input")
      ~signature:(combined_header headers "Signature")
      ~tag:credential_tag ~components:credential_components
      ~alg:"ecdsa-p256-sha256" ~key_id:key
  in
  let base =
    signature_base ~components:credential_components
      ~values:[authorization; signed_audience]
      ~params
  in
  if
    not
      ( String.length signature = 64
      && Kleidos.P256.verify ~pubkey ~msg:(Bytes.of_string base)
           ~signature:(Bytes.of_string signature) )
  then Error "invalid http message signature"
  else if String.trim signed_audience <> audience then Error wrong_audience
  else Ok ()
