(* the macs that prove a commit or record came from its author's server

   the repos in spaces aren't signed, so that a leaked one proves nothing to
   anyone else. instead, whoever is reading asks for a mac with an
   Accept-Signature header, and it's made with a secret that only the two sides
   know (see Kleidos.Kem). it covers a header describing what was returned *)

module Sf = Structured_field

let ( let* ) = Result.bind

type profile = Commit | Record

type commit = {ver: int; repo: string; space: string; rev: string; data: bytes}

type request =
  { label: string
  ; key_share: string  (** the reader's one-time public key, as a did:key *)
  ; params: string  (** what was asked for, serialized *) }

let alg = "hmac-sha256"

let tag = function
  | Commit ->
      "atproto-space-commit"
  | Record ->
      "atproto-space-record"

(* the name of the header that a mac covers *)
let covered_header = tag

(* the header is a structured field, which the sf flag says *)
let components profile : Sf.item list =
  [(Sf.String (covered_header profile), [("sf", Sf.Boolean true)])]

let allowed_params = ["keyid"; "tag"; "alg"]

(* finds the mac that a request's Accept-Signature headers ask for and checks that
   it's one we can make. requests for anything else are ignored. a request that's
   allowed by a space credential has to ask for one, so use require_request *)
let parse_request profile ~headers : (request option, string) result =
  match Http_sig.combined_header headers "Accept-Signature" with
  | None ->
      Ok None
  | Some value -> (
      let* requests =
        Sf.parse_dictionary value
        |> Result.map_error (( ^ ) "malformed Accept-Signature header: ")
      in
      match Http_sig.members_with_tag requests (tag profile) with
      | [] ->
          Ok None
      | _ :: _ :: _ ->
          Error
            (Printf.sprintf "more than one mac requested with tag %S"
               (tag profile) )
      | [(label, ((covered, params) as list))] -> (
          let expected = Http_sig.serialize_components (components profile) in
          let unsupported =
            List.find_opt
              (fun (name, _) -> not (List.mem name allowed_params))
              params
          in
          match (unsupported, List.assoc_opt "alg" params) with
          | _ when Http_sig.serialize_components covered <> expected ->
              Error (Printf.sprintf "mac must cover exactly %s" expected)
          | Some (name, _), _ ->
              Error ("unsupported mac parameter: " ^ name)
          | None, Some value when value <> Sf.String alg ->
              Error ("mac algorithm must be " ^ alg)
          | None, _ -> (
            match List.assoc_opt "keyid" params with
            | Some (Sf.String key_share)
              when Option.is_some (Kleidos.p256_of_did_key key_share) ->
                Ok
                  (Some {label; key_share; params= Sf.serialize_inner_list list})
            | _ ->
                Error "mac keyid must be a P-256 did:key" ) ) )

let require_request profile ~headers : (request, string) result =
  let* request = parse_request profile ~headers in
  Option.to_result request
    ~none:(Printf.sprintf "a mac must be requested with tag %S" (tag profile))

let create profile ~secret {label; params; _} fields =
  let covered = Sf.serialize_dictionary fields in
  let base =
    Http_sig.signature_base ~components:(components profile) ~values:[covered]
      ~params
  in
  let mac =
    Hacl_star.Hacl.HMAC_SHA2_256.mac ~key:secret ~msg:(Bytes.of_string base)
  in
  [ (covered_header profile, covered)
  ; ("signature-input", label ^ "=" ^ params)
  ; ( "signature"
    , Sf.serialize_dictionary
        [(label, Item (Sf.Bytes (Bytes.to_string mac), []))] )
  ; ("vary", "Accept-Signature") ]

(* the response headers for a commit. [secret] comes from the request's key share
   and the account's kem key, through Kleidos.Kem.decapsulate *)
let commit_headers ~secret request {ver; repo; space; rev; data} =
  create Commit ~secret request
    [ ("ver", Item (Sf.Integer ver, []))
    ; ("repo", Item (Sf.String repo, []))
    ; ("space", Item (Sf.String space, []))
    ; ("rev", Item (Sf.String rev, []))
    ; ("data", Item (Sf.Bytes (Bytes.to_string data), [])) ]

let record_headers ~secret request ~uri ~cid =
  create Record ~secret request
    [ ("uri", Item (Sf.String uri, []))
    ; ("cid", Item (Sf.String (Cid.to_string cid), [])) ]
