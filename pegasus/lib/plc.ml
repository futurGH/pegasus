open Cohttp_lwt
open Util.Types

let default_endpoint = "https://plc.directory"

type t = {did: string; rotation_key: Kleidos.key; endpoint: string}

type service = {type': string [@key "type"]; endpoint: string}
[@@deriving yojson {strict= false}]

(* only one of two values with the same key would be read *)
let check_unique_keys = function
  | `Assoc fields
    when List.compare_lengths fields
           (List.sort_uniq String.compare (List.map fst fields))
         <> 0 ->
      Error "duplicate keys"
  | _ ->
      Ok ()

type method_map = string_map

let method_map_to_yojson = string_map_to_yojson

let method_map_of_yojson json =
  Result.bind (check_unique_keys json) (fun () -> string_map_of_yojson json)

type service_map = (string * service) list [@@deriving yojson {strict= false}]

let service_map_to_yojson map =
  `Assoc (List.map (fun (k, v) -> (k, service_to_yojson v)) map)

let service_map_of_yojson json =
  match (check_unique_keys json, json) with
  | (Error _ as error), _ ->
      error
  | Ok (), `Assoc l ->
      Ok
        (List.map
           (fun (k, v) ->
             ( k
             , match service_of_yojson v with
               | Ok s ->
                   s
               | Error _ ->
                   Yojson.json_error ("invalid service " ^ k) ) )
           l )
  | _ ->
      Error "invalid service map"

type credentials =
  { rotation_keys: string list [@key "rotationKeys"]
  ; verification_methods: method_map [@key "verificationMethods"]
  ; also_known_as: string list [@key "alsoKnownAs"]
  ; services: service_map }
[@@deriving yojson {strict= false}]

type unsigned_operation_op =
  { type': string [@key "type"]
  ; rotation_keys: string list [@key "rotationKeys"]
  ; verification_methods: method_map [@key "verificationMethods"]
  ; also_known_as: string list [@key "alsoKnownAs"]
  ; services: service_map
  ; prev: string_or_null }
[@@deriving yojson {strict= false}]

type unsigned_tombstone_op = {type': string [@key "type"]; prev: string}
[@@deriving yojson {strict= false}]

type unsigned_operation =
  | Operation of unsigned_operation_op
  | Tombstone of unsigned_tombstone_op

let unsigned_operation_to_yojson = function
  | Operation op ->
      unsigned_operation_op_to_yojson op
  | Tombstone op ->
      unsigned_tombstone_op_to_yojson op

let unsigned_operation_of_yojson (json : Yojson.Safe.t) =
  match Yojson.Safe.Util.(json |> member "type" |> to_string) with
  | "plc_operation" ->
      Result.map (fun op -> Operation op)
      @@ unsigned_operation_op_of_yojson json
  | "plc_tombstone" ->
      Result.map (fun op -> Tombstone op)
      @@ unsigned_tombstone_op_of_yojson json
  | typ ->
      Error ("invalid operation type " ^ typ)

type signed_operation_op =
  { type': string [@key "type"]
  ; rotation_keys: string list [@key "rotationKeys"]
  ; verification_methods: method_map [@key "verificationMethods"]
  ; also_known_as: string list [@key "alsoKnownAs"]
  ; services: service_map
  ; prev: string_or_null
  ; signature: string [@key "sig"] }
[@@deriving yojson {strict= false}]

type signed_tombstone_op =
  {type': string [@key "type"]; prev: string; signature: string [@key "sig"]}
[@@deriving yojson {strict= false}]

type signed_operation =
  | Operation of signed_operation_op
  | Tombstone of signed_tombstone_op

let signed_operation_to_yojson = function
  | Operation op ->
      signed_operation_op_to_yojson op
  | Tombstone op ->
      signed_tombstone_op_to_yojson op

let signed_operation_of_yojson (json : Yojson.Safe.t) =
  match Yojson.Safe.Util.(json |> member "type" |> to_string) with
  | "plc_operation" ->
      Result.map (fun op -> Operation op) (signed_operation_op_of_yojson json)
  | "plc_tombstone" ->
      Result.map (fun op -> Tombstone op) (signed_tombstone_op_of_yojson json)
  | typ ->
      Error ("unexpected operation type " ^ typ)

(* the first operation of dids made before 2023 can have an older form, which the
   directory treats like this *)
let normalize_legacy_operation (json : Yojson.Safe.t) : Yojson.Safe.t =
  let open Yojson.Safe.Util in
  match member "type" json with
  | `String "create" ->
      let field name = json |> member name |> to_string in
      let add_prefix prefix value =
        if String.starts_with ~prefix value then value else prefix ^ value
      in
      let endpoint =
        let service = field "service" in
        if String.starts_with ~prefix:"http://" service then service
        else add_prefix "https://" service
      in
      let signing_key = `String (field "signingKey") in
      `Assoc
        [ ("type", `String "plc_operation")
        ; ("rotationKeys", `List [`String (field "recoveryKey"); signing_key])
        ; ("verificationMethods", `Assoc [("atproto", signing_key)])
        ; ("alsoKnownAs", `List [`String (add_prefix "at://" (field "handle"))])
        ; ( "services"
          , `Assoc
              [ ( "atproto_pds"
                , `Assoc
                    [ ("type", `String "AtprotoPersonalDataServer")
                    ; ("endpoint", `String endpoint) ] ) ] )
        ; ("prev", member "prev" json)
        ; ("sig", member "sig" json) ]
  | _ ->
      json

type audit_log_operation =
  { signature: string [@key "sig"]
  ; prev: string_or_null
  ; type': string [@key "type"]
  ; services: service_map
  ; also_known_as: string list [@key "alsoKnownAs"]
  ; rotation_keys: string list [@key "rotationKeys"]
  ; verification_methods: method_map [@key "verificationMethods"] }
[@@deriving yojson {strict= false}]

let audit_log_operation_of_yojson json =
  match normalize_legacy_operation json with
  | json ->
      audit_log_operation_of_yojson json
  | exception Yojson.Safe.Util.Type_error (e, _) ->
      Error e

type audit_log_entry =
  { did: string
  ; operation: audit_log_operation
  ; cid: string
  ; nullified: bool
  ; created_at: string [@key "createdAt"] }
[@@deriving yojson {strict= false}]

let sign_operation (key : Kleidos.key) operation : signed_operation =
  let cbor = unsigned_operation_to_yojson operation |> Dag_cbor.encode_yojson in
  let sig_bytes = Kleidos.sign ~privkey:key ~msg:cbor in
  let sig_str =
    Base64.encode_exn ~pad:false ~alphabet:Base64.uri_safe_alphabet
      (Bytes.to_string sig_bytes)
  in
  match operation with
  | Operation
      {type'; rotation_keys; verification_methods; also_known_as; services; prev}
    ->
      Operation
        { type'
        ; rotation_keys
        ; verification_methods
        ; also_known_as
        ; services
        ; prev
        ; signature= sig_str }
  | Tombstone {type'; prev} ->
      Tombstone {type'; prev; signature= sig_str}

(* one change to an identity at a time: an operation names the one it follows, so
   if two are made from the same one, the directory refuses the second *)
let updating = Util.Keyed_lock.create ()

let with_update_lock did f = Util.Keyed_lock.with_lock updating did f

(* [if_latest] is the cid of the operation this one follows. with it, the
   directory refuses this one if there's a later one already. without it, this one
   undoes any later ones that were signed with a lower priority key *)
let submit_operation ?(endpoint = default_endpoint) ?if_latest did operation :
    (unit, int * string) Lwt_result.t =
  let endpoint = Uri.(with_path (of_string endpoint) did) in
  let headers =
    Util.Http.make_headers
      [ ("Content-Type", Some "application/json")
      ; ("If-Match", Option.map (Printf.sprintf "\"%s\"") if_latest) ]
  in
  let body =
    operation |> signed_operation_to_yojson |> Yojson.Safe.to_string
    |> Body.of_string
  in
  let%lwt status, body = Util.Http.fetch ~timeout:30. ~headers ~body endpoint in
  match status with
  | `OK ->
      Lwt.return_ok ()
  | _ ->
      Lwt.return_error (Http.Status.to_int status, body)

(* the verification method that publishes an account's KEM key *)
let kem_method = "atproto_kem"

let did_key_of_multikey privkey =
  privkey |> Kleidos.parse_multikey_str |> Kleidos.derive_pubkey
  |> Kleidos.pubkey_to_did_key

let removes_kem_key = "operation would remove the KEM key"

(* an operation must never publish a KEM key this PDS doesn't hold, or drop the
   one it holds once that's published. leaving out a key that isn't published
   yet is fine; migration tools that build their own operations may do so.
   [kem_key] is the private key held for the account, if any, and
   [published_methods] the verification methods currently in the DID document *)
let validate_kem_key ~kem_key ~published_methods (op : signed_operation) =
  match op with
  | Tombstone _ ->
      Ok ()
  | Operation op -> (
      let held = Option.map did_key_of_multikey kem_key in
      match List.assoc_opt kem_method op.verification_methods with
      | Some _ when held = None ->
          Error
            "this PDS has no KEM key for the account, so the operation can't \
             include atproto_kem"
      | Some _ as key when key <> held ->
          Error "incorrect KEM key"
      | None
        when held <> None && List.assoc_opt kem_method published_methods = held
        ->
          Error removes_kem_key
      | _ ->
          Ok () )

(* whether this PDS can sign the operation that follows one with these keys. the
   directory only accepts signatures from the keys in the previous operation *)
let can_sign_next ~rotation_keys =
  let pds_pubkey =
    Env.rotation_key |> Kleidos.derive_pubkey |> Kleidos.pubkey_to_did_key
  in
  List.mem pds_pubkey rotation_keys

let cannot_sign_next =
  "this PDS's key isn't one of the identity's rotation keys"

let validate_operation ~handle ?signing_key (op : signed_operation) =
  match op with
  | Operation op -> (
      if not (can_sign_next ~rotation_keys:op.rotation_keys) then
        Error "rotation keys must include the PDS public key"
      else
        match List.assoc_opt "atproto_pds" op.services with
        | Some {type'; endpoint}
          when type' <> "AtprotoPersonalDataServer"
               || endpoint <> Env.host_endpoint ->
            Error "invalid atproto_pds service"
        | _ ->
            let actor_pubkey = Option.map did_key_of_multikey signing_key in
            if
              actor_pubkey <> None
              && List.assoc_opt "atproto" op.verification_methods
                 <> actor_pubkey
            then Error "incorrect atproto signing key"
            else if
              String.lowercase_ascii (List.hd op.also_known_as)
              <> String.lowercase_ascii ("at://" ^ handle)
            then Error "incorrect handle"
            else Ok () )
  | Tombstone _ ->
      Ok ()

let did_of_operation operation : string =
  let cbor = signed_operation_to_yojson operation |> Dag_cbor.encode_yojson in
  let digest = Digestif.SHA256.(cbor |> digest_bytes |> to_raw_string) in
  let hash =
    Result.get_ok @@ Multibase.Base32.encode digest |> String.lowercase_ascii
  in
  let did = "did:plc:" ^ String.sub hash 0 24 in
  did

let create_did_credentials (pds_rotation_key : Kleidos.key)
    (signing_did_key : string) ?(kem_did_key : string option)
    ?(rotation_did_keys : string list option) handle : credentials =
  let recovery_privkey, (module Rec_curve) = pds_rotation_key in
  let recovery_did_key =
    Rec_curve.pubkey_to_did_key
      (Rec_curve.derive_pubkey ~privkey:recovery_privkey)
  in
  let rotation_keys =
    recovery_did_key
    :: List.filter
         (fun key -> key <> recovery_did_key)
         (Option.value rotation_did_keys ~default:[])
  in
  { rotation_keys
  ; verification_methods=
      ("atproto", signing_did_key)
      :: (match kem_did_key with Some key -> [(kem_method, key)] | None -> [])
  ; also_known_as= ["at://" ^ handle]
  ; services=
      [ ( "atproto_pds"
        , {type'= "AtprotoPersonalDataServer"; endpoint= Env.host_endpoint} ) ]
  }

let get_recommended_credentials ~signing_key ~kem_key ~handle
    ?(extra_rotation_keys = []) () =
  create_did_credentials Env.rotation_key
    (did_key_of_multikey signing_key)
    ?kem_did_key:(Option.map did_key_of_multikey kem_key)
    handle ~rotation_did_keys:extra_rotation_keys

let create_did (pds_rotation_key : Kleidos.key) (signing_did_key : string)
    ~(kem_did_key : string) ?(rotation_did_keys : string list option) handle :
    string * signed_operation =
  let {rotation_keys; verification_methods; also_known_as; services} :
      credentials =
    create_did_credentials pds_rotation_key signing_did_key ~kem_did_key
      ?rotation_did_keys handle
  in
  let operation : unsigned_operation =
    Operation
      { type'= "plc_operation"
      ; rotation_keys
      ; verification_methods
      ; also_known_as
      ; services
      ; prev= None }
  in
  let signed = sign_operation pds_rotation_key operation in
  let did = did_of_operation signed in
  (did, signed)

let submit_genesis ?endpoint (pds_rotation_key : Kleidos.key)
    (signing_did_key : string) ~(kem_did_key : string)
    ?(rotation_did_keys : string list option) handle :
    (string, string) Lwt_result.t =
  let did, signed =
    create_did pds_rotation_key signing_did_key ~kem_did_key ?rotation_did_keys
      handle
  in
  match%lwt submit_operation ?endpoint did signed with
  | Ok _ ->
      Lwt.return_ok did
  | Error (status, error) ->
      Lwt.return_error
      @@ Format.sprintf "error %d while submitting operation %s\n\n%s" status
           (Yojson.Safe.to_string (signed_operation_to_yojson signed))
           error

(* the current state of a did:plc identity *)
let get_data ?(endpoint = default_endpoint) did :
    (credentials, string) Lwt_result.t =
  let uri = Uri.of_string @@ Format.sprintf "%s/%s/data" endpoint did in
  let headers = Http.Header.init_with "Accept" "application/json" in
  try%lwt
    match%lwt Util.Http.fetch ~timeout:30. ~headers uri with
    | `OK, body ->
        Lwt.return @@ credentials_of_yojson @@ Yojson.Safe.from_string body
    | s, body ->
        Lwt.return_error
        @@ Format.sprintf "error %d while fetching plc data; %s"
             (Http.Status.to_int s) body
  with e -> Lwt.return_error (Printexc.to_string e)

type directory_error =
  | Unavailable of string  (** it may work later *)
  | Outdated of string  (** the operation doesn't follow the latest one *)
  | Refused of string

let directory_error_to_string (Unavailable e | Outdated e | Refused e) = e

(* most reasons already name the PLC directory at the start. [otherwise] goes
   before the others *)
let with_directory ~otherwise reason =
  if
    List.exists
      (fun prefix -> String.starts_with ~prefix reason)
      ["the PLC directory"; "the request to the PLC directory"]
  then reason
  else otherwise ^ reason

(* the statuses that trying again in a few minutes can help with *)
let is_temporary status = status = 429 || status >= 500

let directory_error_of_response status body =
  let message =
    match Yojson.Safe.(from_string body |> Util.member "message") with
    | `String message ->
        Printf.sprintf "the PLC directory returned an error: %s (HTTP %d)"
          message status
    | _ | (exception _) ->
        (* could be a whole page *)
        Printf.sprintf "the PLC directory returned HTTP %d" status
  in
  match status with
  | 400 | 413 ->
      Refused message
  | 409 | 412 ->
      Outdated message
  | _ ->
      Unavailable message

let directory_error_of_exn exn =
  Unavailable
    ( match exn with
    | Lwt_unix.Timeout ->
        "the request to the PLC directory timed out"
    | Unix.Unix_error (error, _, _) ->
        Unix.error_message error
    | Failure message ->
        message
    | exn ->
        Printexc.to_string exn )

(* why an identity's audit log or latest operation can't be read *)
type read_error =
  | Unreachable of string
      (** the request failed, or the directory returned a status that
          [is_temporary]. trying again in a few minutes can help *)
  | Unreadable of string  (** trying again won't change it *)

let read_error_to_string (Unreachable e | Unreadable e) = e

(* leaves out the entries that were undone by a later one, unless [with_undone] *)
let fetch_audit_log ?(endpoint = default_endpoint) ?(with_undone = false) did :
    (Yojson.Safe.t list, read_error) Lwt_result.t =
  let uri = Uri.of_string @@ Format.sprintf "%s/%s/log/audit" endpoint did in
  let headers = Http.Header.init_with "Accept" "application/json" in
  match%lwt
    Util.Http.fetch ~timeout:30. ~max_size:(10 * 1024 * 1024) ~headers uri
  with
  | `OK, body -> (
    match
      Yojson.Safe.(from_string body |> Util.to_list)
      |> List.filter (fun entry ->
          Yojson.Safe.Util.member "nullified" entry <> `Bool true || with_undone )
    with
    | log ->
        Lwt.return_ok log
    | exception (Yojson.Json_error _ | Yojson.Safe.Util.Type_error _) ->
        Lwt.return_error
          (Unreadable
             "the PLC directory returned a response that isn't an audit log" ) )
  | status, body ->
      let status = Http.Status.to_int status in
      let reason =
        directory_error_to_string (directory_error_of_response status body)
      in
      Lwt.return_error
        (if is_temporary status then Unreachable reason else Unreadable reason)
  | exception exn ->
      Log.err (fun log ->
          log "couldn't fetch the audit log of %s: %s" did
            (Printexc.to_string exn) ) ;
      Lwt.return_error (Unreachable "the request to the PLC directory failed")

let get_audit_log ?endpoint ?with_undone did :
    (Yojson.Safe.t list, string) Lwt_result.t =
  fetch_audit_log ?endpoint ?with_undone did
  |> Lwt_result.map_error read_error_to_string

(* the operation that an update to this DID has to follow. it's the only one
   that's parsed, because accounts from before 2023 start with one in a format
   that's no longer used *)
let find_latest_operation ?endpoint did :
    (audit_log_entry, read_error) Lwt_result.t =
  Lwt_result.bind_result (fetch_audit_log ?endpoint did) (fun log ->
      let open Yojson.Safe.Util in
      match Mist.Util.last log with
      | None ->
          Error
            (Unreadable "the PLC directory has no operations for this identity")
      | Some entry -> (
        match
          ( entry |> member "operation" |> member "type"
          , audit_log_entry_of_yojson entry )
        with
        | `String "plc_tombstone", _ ->
            Error
              (Unreadable
                 "this identity has been deleted from the PLC directory" )
        | _, Ok entry ->
            Ok entry
        | _, Error _ | (exception (Type_error _ | Yojson.Json_error _)) ->
            Error
              (Unreadable
                 "the identity's latest PLC operation is in a format this PDS \
                  doesn't support" ) ) )

let get_latest_operation ?endpoint did : (audit_log_entry, string) Lwt_result.t
    =
  find_latest_operation ?endpoint did
  |> Lwt_result.map_error read_error_to_string

(* all the atproto keys this DID has had, as multikeys *)
let get_signing_keys ?endpoint ?with_undone did :
    (string list, string) Lwt_result.t =
  let signing_key entry =
    let open Yojson.Safe.Util in
    match
      let operation = member "operation" entry in
      match member "type" operation with
      | `String "plc_operation" ->
          operation |> member "verificationMethods" |> member "atproto"
      | `String "create" ->
          member "signingKey" operation
      | _ ->
          `Null
    with
    | `String key when String.starts_with ~prefix:"did:key:" key ->
        Some (String.sub key 8 (String.length key - 8))
    | _ | (exception Type_error _) ->
        None
  in
  get_audit_log ?endpoint ?with_undone did
  |> Lwt_result.map (fun log ->
      List.filter_map signing_key log |> List.sort_uniq String.compare )

type latest_operation =
  { cid: string
  ; operation: signed_operation
  ; past: past_operation list
        (** from new to old, including ones that were nullified *) }

and past_operation =
  {kem_key: string option; pds: string option; nullified: bool}

let cid_of_operation json =
  Cid.(create Dcbor (Dag_cbor.encode_yojson json) |> to_string)

let latest_of_audit_log json =
  let open Yojson.Safe.Util in
  let past_operation entry =
    let operation = normalize_legacy_operation (member "operation" entry) in
    (* a tombstone has none of these *)
    let find path =
      List.fold_left
        (fun json name ->
          match json with
          | `Assoc fields ->
              Option.value (List.assoc_opt name fields) ~default:`Null
          | _ ->
              `Null )
        operation path
      |> function `String value -> Some value | _ -> None
    in
    { kem_key= find ["verificationMethods"; kem_method]
    ; pds= find ["services"; "atproto_pds"; "endpoint"]
    ; nullified= entry |> member "nullified" |> to_bool }
  in
  let entries = to_list json in
  let current =
    List.filter (fun op -> not (op |> member "nullified" |> to_bool)) entries
  in
  match List.rev current with
  | [] ->
      Error "there are no operations"
  | latest :: _ -> (
      let cid = latest |> member "cid" |> to_string in
      let operation = member "operation" latest in
      let normalized = normalize_legacy_operation operation in
      match signed_operation_of_yojson normalized with
      | Ok parsed
      (* an operation that's made from this one has to keep all of it *)
        when cid_of_operation operation = cid
             && Yojson.Safe.equal normalized (signed_operation_to_yojson parsed)
        ->
          let past =
            List.filter (( <> ) latest) entries |> List.rev_map past_operation
          in
          Ok {cid; operation= parsed; past}
      | Ok _ ->
          Error
            "the latest operation has fields this PDS doesn't support, or \
             doesn't match its CID"
      | Error e ->
          Error e )

(* none if the directory doesn't know the did. fails if anything in the latest
   operation would be lost in one that's made from it *)
let fetch_latest_operation ?(endpoint = default_endpoint) did :
    (latest_operation option, directory_error) Lwt_result.t =
  let uri = Uri.of_string (Printf.sprintf "%s/%s/log/audit" endpoint did) in
  let headers = Http.Header.init_with "Accept" "application/json" in
  match%lwt
    Util.Http.fetch ~timeout:30. ~max_size:(10 * 1024 * 1024) ~headers uri
  with
  | `OK, body -> (
    match latest_of_audit_log (Yojson.Safe.from_string body) with
    | Ok latest ->
        Lwt.return_ok (Some latest)
    | Error e | (exception (Failure e | Yojson.Safe.Util.Type_error (e, _))) ->
        Lwt.return_error
          (Refused
             ("the account's audit log in the PLC directory can't be read: " ^ e)
          )
    | exception Yojson.Json_error _ ->
        Lwt.return_error (Unavailable "the PLC directory returned invalid JSON")
    )
  | `Not_found, _ ->
      Lwt.return_ok None
  | status, body ->
      Lwt.return_error
        (directory_error_of_response (Http.Status.to_int status) body)
  | exception exn ->
      Lwt.return_error (directory_error_of_exn exn)

(* whether [submit_after] can rely on the directory. ones that don't know if-match
   ignore it, but they also don't send the cid of the latest operation as its etag.
   it's outdated if there's another operation after [latest] already *)
let honours_if_match ?(endpoint = default_endpoint) ~(latest : latest_operation)
    did : (bool, directory_error) Lwt_result.t =
  let uri = Uri.of_string (Printf.sprintf "%s/%s/log/last" endpoint did) in
  let headers = Http.Header.init_with "Accept" "application/json" in
  match%lwt Util.Http.fetch_response ~timeout:30. ~headers uri with
  | exception exn ->
      Lwt.return_error (directory_error_of_exn exn)
  | response, body -> (
      let etag =
        Http.Header.get (Http.Response.headers response) "etag"
        |> Option.map (fun etag ->
            (* it's marked as weak if it was compressed on the way *)
            let etag =
              if String.starts_with ~prefix:"W/" etag then
                String.sub etag 2 (String.length etag - 2)
              else etag
            in
            Str.global_replace (Str.regexp_string "\"") "" etag )
      in
      match Http.Response.status response with
      | `OK when etag = Some latest.cid ->
          Lwt.return_ok true
      | `OK -> (
        match cid_of_operation (Yojson.Safe.from_string body) with
        | cid when cid <> latest.cid ->
            Lwt.return_error (Outdated "there's another operation already")
        | _ ->
            Lwt.return_ok false
        | exception _ ->
            Lwt.return_error
              (Unavailable
                 "the PLC directory returned a response that isn't a PLC \
                  operation" ) )
      | status ->
          Lwt.return_error
            (directory_error_of_response (Http.Status.to_int status) body) )

(* [submit_after], with whether trying again in a few minutes can help: the
   request failed, or the directory returned a status that [is_temporary] *)
let try_submit_after ?endpoint ~cid did operation :
    (unit, directory_error * bool) Lwt_result.t =
  match%lwt submit_operation ?endpoint ~if_latest:cid did operation with
  | Ok () ->
      Lwt.return_ok ()
  | Error (status, body) ->
      Lwt.return_error
        (directory_error_of_response status body, is_temporary status)
  | exception exn ->
      Lwt.return_error (directory_error_of_exn exn, true)

(* does nothing if there's an operation after the one with this [cid], as long as the
   directory [honours_if_match] *)
let submit_after ?endpoint ~cid did operation :
    (unit, directory_error) Lwt_result.t =
  try_submit_after ?endpoint ~cid did operation |> Lwt_result.map_error fst
