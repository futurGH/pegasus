(* what the tests for the endpoints of spaces share: two accounts, and requests to the
   handlers *)

open Alcotest
open Pegasus
open Lwt.Infix
module Json = Yojson.Safe
module Store = Space.Store

let did = "did:plc:spaceownertest"

let other_did = "did:plc:spaceothertest"

let space_type = "com.example.forum"

let personal = `Assoc [("$type", `String "com.atproto.personalspace.policy")]

let jwk =
  let raw = Kleidos.K256.normalize_pubkey_to_raw (fst Env.jwt_pubkey) in
  Oauth.Dpop.
    { crv= "secp256k1"
    ; kty= "EC"
    ; x= Jwt.b64_encode (Bytes.sub_string raw 0 32)
    ; y= Jwt.b64_encode (Bytes.sub_string raw 32 32) }

let jwk_thumbprint = Oauth.Dpop.compute_jwk_thumbprint jwk

let limiters, exclusion_limiters, import_limiters =
  let register =
    List.map (fun name ->
        Rate_limiter.Shared.register ~name ~duration_ms:Util.Time.day
          ~points:1_000_000 ;
        Option.get (Rate_limiter.Shared.get name) )
  in
  ( register ["space-write-hour"; "space-write-day"]
  , register ["space-exclusion-hour"; "space-exclusion-day"]
  , register ["space-import-hour"; "space-import-day"] )

(* requests *)

type auth =
  | Anonymous
  | Session of string
  | App of string  (** its scopes, besides atproto *)
  | Headers of (string * string) list
  | Website of string  (** signed in there, without an authorization header *)

let me = Session did

(* [claims] are more of them for the app's token, or replace the usual ones *)
let auth_headers ?(claims = []) auth ~method_ ~target =
  match auth with
  | Anonymous | Website _ ->
      []
  | Headers headers ->
      headers
  | Session did ->
      [("Authorization", "Bearer " ^ fst (Jwt.generate_jwt did))]
  | App scope ->
      let now = Util.Time.now_s () in
      let token =
        Jwt.sign_jwt ~typ:"at+jwt" ~signing_key:Env.jwt_key
          (`Assoc
             ( claims
             @ List.filter
                 (fun (name, _) -> not (List.mem_assoc name claims))
                 [ ("sub", `String did)
                 ; ("iat", `Int now)
                 ; ("exp", `Int (now + 60))
                 ; ("scope", `String ("atproto " ^ scope))
                 ; ("cnf", `Assoc [("jkt", `String jwk_thumbprint)]) ] ) )
      in
      let encode json = Jwt.b64_encode (Json.to_string json) in
      let input =
        encode
          (`Assoc
             [ ("typ", `String "dpop+jwt")
             ; ("alg", `String "ES256K")
             ; ("jwk", Oauth.Dpop.ec_jwk_to_yojson jwk) ] )
        ^ "."
        ^ encode
            (`Assoc
               [ ("jti", `String (Oauth.Token.next_token_id "proof-"))
               ; ("htm", `String (Dream.method_to_string method_))
               ; ( "htu"
                 , `String
                     ( Env.host_endpoint
                     ^ List.hd (String.split_on_char '?' target) ) )
               ; ("iat", `Int now)
               ; ("nonce", `String (Oauth.Dpop.next_nonce ()))
               ; ( "ath"
                 , `String
                     Digestif.SHA256.(
                       digest_string token |> to_raw_string |> Jwt.b64_encode )
                 ) ] )
      in
      let signature =
        Kleidos.sign ~privkey:Env.jwt_key ~msg:(Bytes.of_string input)
      in
      [ ("Authorization", "DPoP " ^ token)
      ; ("DPoP", input ^ "." ^ Jwt.b64_encode (Bytes.to_string signature)) ]

let member_handlers =
  Api.Memberspace.
    [ ("putMembers", (`POST, PutMembers.handler))
    ; ("removeMembers", (`POST, RemoveMembers.handler))
    ; ("listMembers", (`GET, ListMembers.handler)) ]

let handlers =
  member_handlers
  @ Api.Space_.
      [ ("createSpace", (`POST, CreateSpace.handler))
      ; ("updateSpace", (`POST, UpdateSpace.handler))
      ; ("deleteSpace", (`POST, DeleteSpace.handler))
      ; ("getSpace", (`GET, GetSpace.handler))
      ; ("listSpaces", (`GET, ListSpaces.handler))
      ; ("createRecord", (`POST, CreateRecord.handler))
      ; ("putRecord", (`POST, PutRecord.handler))
      ; ("deleteRecord", (`POST, DeleteRecord.handler))
      ; ("applyWrites", (`POST, ApplyWrites.handler))
      ; ("clearRecords", (`POST, ClearRecords.handler))
      ; ("getRecord", (`GET, GetRecord.handler))
      ; ("listRecords", (`GET, ListRecords.handler))
      ; ("getBlob", (`GET, GetBlob.handler))
      ; ("listBlobs", (`GET, ListBlobs.handler))
      ; ("getLatestCommit", (`GET, GetLatestCommit.handler))
      ; ("listRepoOps", (`GET, ListRepoOps.handler))
      ; ("getRepo", (`GET, GetRepo.handler))
      ; ("importRepo", (`POST, ImportRepo.handler))
      ; ("exportSpaceMeta", (`GET, ExportSpaceMeta.handler))
      ; ("importSpaceMeta", (`POST, ImportSpaceMeta.handler))
      ; ("getDelegationToken", (`GET, GetDelegationToken.handler))
      ; ("authorizeSpaceSync", (`POST, AuthorizeSpaceSync.handler))
      ; ("listWriters", (`GET, ListWriters.handler))
      ; ("removeWriter", (`POST, RemoveWriter.handler))
      ; ("notifyRepoUpdate", (`POST, NotifyRepoUpdate.handler))
      ; ("notifyCredentialsRevoked", (`POST, NotifyCredentialsRevoked.handler))
      ]

let request ?body ?(content_type = "application/json") ?(query = []) ~auth db
    name =
  let method_, handler = List.assoc name handlers in
  let prefix =
    if List.mem_assoc name member_handlers then "com.atproto.memberspace."
    else "com.atproto.space."
  in
  let target =
    Uri.make
      ~path:("/xrpc/" ^ prefix ^ name)
      ~query:(List.map (fun (k, v) -> (k, [v])) query)
      ()
    |> Uri.to_string
  in
  let headers =
    (if body = None then [] else [("Content-Type", content_type)])
    @ auth_headers auth ~method_ ~target
  in
  Dream.request ~method_ ~target ~headers (Option.value body ~default:"")
  |> Dream.set_secret "test-only"
     @@ Dream.cookie_sessions
     @@ fun req ->
     let%lwt () =
       match auth with
       | Website did ->
           Pegasus.Session.log_in_did req did
       | _ ->
           Lwt.return_unit
     in
     (* like the server does *)
     Util.Http.limit_body (fun req -> handler ({req; db} : Xrpc.init)) req

let query_of fields =
  List.map
    (fun (key, value) ->
      (key, match value with `String s -> s | value -> Json.to_string value) )
    fields

let parse body = if body = "" then `Null else Json.from_string body

(* sends json, or a query for the methods that take one *)
let send ~auth db name fields =
  match fst (List.assoc name handlers) with
  | `POST ->
      request ~auth db name ~body:(Json.to_string (`Assoc fields))
  | _ ->
      request ~auth db name ~query:(query_of fields)

(* returns the status and body *)
let call ?(auth = me) db name fields =
  let%lwt response = send ~auth db name fields in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), parse body)

let member = Json.Util.member

let text name json = Json.Util.(to_string (member name json))

let succeed ?auth db name fields =
  let%lwt status, body = call ?auth db name fields in
  if status <> 200 then
    failf "%s failed with %d: %s" name status (Json.to_string body) ;
  Lwt.return body

(* the message has to say something, since it's all that developers get to see *)
let refuse ?auth ?(why = "") db name fields (expected_status, expected_error) =
  let%lwt status, body = call ?auth db name fields in
  check (pair int string)
    (Printf.sprintf "%s %s %s" name (Json.to_string (`Assoc fields)) why)
    (expected_status, expected_error)
    (status, if body = `Null then "" else text "error" body) ;
  check bool "has a message" true (String.length (text "message" body) > 5) ;
  Lwt.return_unit

let invalid = (400, "InvalidRequest")

let insufficient_scope = (401, "InsufficientScope")

(* accounts *)

let remove_store did =
  Hashtbl.remove User_store.pool_cache did ;
  let file = Util.Constants.user_db_filepath did in
  List.iter
    (fun suffix -> try Sys.remove (file ^ suffix) with Sys_error _ -> ())
    [""; "-wal"; "-shm"]

let create_account db did name =
  remove_store did ;
  let%lwt () =
    Data_store.create_actor db ~did ~handle:(name ^ ".invalid")
      ~email:(name ^ "@example.invalid")
      ~password:"test-only"
      ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
      ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  User_store.connect ~create:true did >|= ignore

let with_db f () =
  let path = Filename.temp_file "pegasus-spaces-test" ".db" in
  let accounts = [(did, "space-owner"); (other_did, "space-other")] in
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     Lwt.finalize
       (fun () ->
         let%lwt () = Migrations.run_migrations Data_store db in
         Data_store.pool := Some db ;
         let%lwt () =
           Lwt_list.iter_s
             (fun (did, name) -> create_account db did name)
             accounts
         in
         List.iter
           (fun limiter -> Rate_limiter.reset limiter ~key:did)
           (limiters @ exclusion_limiters @ import_limiters) ;
         let%lwt () = f db in
         let%lwt () =
           Lwt_list.iter_s
             (fun (did, _) ->
               match Hashtbl.find_opt User_store.pool_cache did with
               | Some store ->
                   User_store.wait_for_tidying store
               | None ->
                   Lwt.return_unit )
             accounts
         in
         check int "no locks are left" 0 (Hashtbl.length User_store.write_locks) ;
         Lwt.return_unit )
       (fun () ->
         let%lwt () =
           Lwt_list.iter_s
             (fun (did, _) ->
               let%lwt () =
                 match Hashtbl.find_opt User_store.pool_cache did with
                 | Some {db; _} ->
                     Util.Sqlite.close db
                 | None ->
                     Lwt.return_unit
               in
               Lwt.return (remove_store did) )
             accounts
         in
         Data_store.pool := None ;
         let%lwt () = Util.Sqlite.close db in
         List.iter
           (fun suffix ->
             try Sys.remove (path ^ suffix) with Sys_error _ -> () )
           [""; "-wal"; "-shm"] ;
         Lwt.return_unit ) )

(* whether the account's kem key has to be published *)
let get_kem_request db =
  Kem_backfill.get ~did db
  >|= Option.map (fun ({state; _} : Kem_backfill.Types.publication) -> state)

(* spaces *)

let uri ?(authority = did) ?(space_type = space_type) skey =
  Printf.sprintf "at:space/%s/%s/%s" authority space_type skey

let create_space ?auth ?(space_type = space_type) db skey =
  succeed ?auth db "createSpace"
    [ ("spaceType", `String space_type)
    ; ("skey", `String skey)
    ; ("policy", personal) ]
  >|= text "space"

(* in someone else's space, which doesn't have to be known here *)
let foreign = uri ~authority:"did:web:forum.example.com" "lobby"

let in_repo ?(repo = did) space fields =
  ("space", `String space) :: ("repo", `String repo) :: fields

let at ?repo space path fields =
  match String.split_on_char '/' path with
  | [collection; rkey] ->
      in_repo ?repo space
        (("collection", `String collection) :: ("rkey", `String rkey) :: fields)
  | _ ->
      invalid_arg path

let apply writes = [("writes", `List writes)]

let record text = `Assoc [("text", `String text)]

(* the cid of a blob that nobody has *)
let no_blob = Cid.to_string (Cid.create Raw (Bytes.of_string "a"))

let put ?auth ?(value = record "hi") db space path =
  succeed ?auth db "putRecord" (at space path [("record", value)])

let list_records ?auth ?(fields = []) db space =
  succeed ?auth db "listRecords" (in_repo space fields)

let paths page =
  Json.Util.(member "records" page |> to_list)
  |> List.map (fun record ->
      text "collection" record ^ "/" ^ text "rkey" record )

let check_paths ?auth ?fields db space expected =
  let%lwt page = list_records ?auth ?fields db space in
  check (list string) "records" expected (paths page) ;
  Lwt.return_unit

let get_text ?auth db space path =
  succeed ?auth db "getRecord" (at space path [])
  >|= fun json -> text "text" (member "value" json)

let write kind path fields =
  match String.split_on_char '/' path with
  | [collection; rkey] ->
      `Assoc
        ( ("$type", `String ("com.atproto.space.applyWrites#" ^ kind))
        :: ("collection", `String collection)
        :: ((if rkey = "" then [] else [("rkey", `String rkey)]) @ fields) )
  | _ ->
      invalid_arg path

let create_ ?(text = "hi") path = write "create" path [("value", record text)]

let update_ ?(text = "hi") path = write "update" path [("value", record text)]

let delete_ path = write "delete" path []

let all_pages ?(fields = []) db name ~items =
  let rec go pages cursor =
    let fields =
      match cursor with
      | Some cursor ->
          ("cursor", `String cursor) :: fields
      | None ->
          fields
    in
    let%lwt page = succeed db name fields in
    let pages = Json.Util.(to_list (member items page)) :: pages in
    match member "cursor" page with
    | `String cursor ->
        go pages (Some cursor)
    | `Null ->
        check bool "the cursor is left out" false
          (List.mem "cursor" (Json.Util.keys page)) ;
        Lwt.return (List.rev pages)
    | _ ->
        fail "invalid cursor"
  in
  let%lwt pages = go [] None in
  let%lwt from_empty_cursor = go [] (Some "") in
  check int "an empty cursor starts at the first page" (List.length pages)
    (List.length from_empty_cursor) ;
  Lwt.return pages

let parsed space = Option.get (Util.Space_uri.parse_space space)

(* getting credentials *)

(* someone whose account is on another server. their name can't be looked up, so what's in
   the cache is all that there is to know about them *)
let reader_did = "did:web:reader.invalid"

let reader_key = Kleidos.K256.generate_keypair () |> fst

let k256 key : Kleidos.key = (key, (module Kleidos.K256))

let did_key key = Kleidos.P256.(pubkey_to_did_key (derive_pubkey ~privkey:key))

let new_key () = fst (Kleidos.P256.generate_keypair ())

let publish_key ?(id = "#atproto") did signing_key =
  let multikey =
    let did_key = Kleidos.(pubkey_to_did_key (derive_pubkey signing_key)) in
    String.sub did_key 8 (String.length did_key - 8)
  in
  `Assoc
    [ ("id", `String did)
    ; ( "verificationMethod"
      , `List
          [ `Assoc
              [ ("id", `String (did ^ id))
              ; ("type", `String "Multikey")
              ; ("controller", `String did)
              ; ("publicKeyMultibase", `String multikey) ] ] ) ]
  |> Id_resolver.Did.Document.of_yojson |> Result.get_ok
  |> Ttl_cache.String_cache.set Id_resolver.Did.cache did

let get_delegation ?auth db space =
  succeed ?auth db "getDelegationToken" [("space", `String space)]
  >|= text "token"

let authorization ?key ?token space fields =
  let key = Option.value key ~default:(did_key (new_key ())) in
  ("space", `String space)
  :: ("credentialKey", `String key)
  :: (Option.to_list token |> List.map (fun t -> ("delegationToken", `String t)))
  @ fields

let refuse_authorization ?why db fields expected =
  refuse ~auth:Anonymous ?why db "authorizeSpaceSync" fields expected

let bad_token = (400, "InvalidDelegationToken")

let not_found = (400, "SpaceNotFound")

let delegation ?(iss = reader_did) ?(signing_key = k256 reader_key)
    ?(typ = "atproto-space-delegation+jwt") ?aud ?(life = 60) space =
  let aud = Option.value aud ~default:(did ^ "#atproto_pds") in
  let now = Util.Time.now_s () in
  Jwt.sign_jwt ~typ ~kid:"#atproto" ~signing_key
    (`Assoc
       [ ("iss", `String iss)
       ; ("sub", `String space)
       ; ("aud", `String aud)
       ; ("iat", `Int (now + min 0 life))
       ; ("exp", `Int (now + life))
       ; ("jti", `String (Oauth.Token.next_token_id "")) ] )

(* policies and members *)

let strings items = `List (List.map (fun s -> `String s) items)

let policy name fields : Json.t =
  `Assoc (("$type", `String ("com.atproto." ^ name ^ ".policy")) :: fields)

let members_policy fields = policy "memberspace" fields

let managed_policy ?(app = "did:web:manager.invalid#forum") fields =
  policy "managedspace" (("managingApp", `String app) :: fields)

let create_with_policy ?(skey = "own") db policy =
  succeed db "createSpace"
    [ ("spaceType", `String space_type)
    ; ("skey", `String skey)
    ; ("policy", policy) ]
  >|= text "space"

let update db space policy =
  succeed db "updateSpace" [("space", `String space); ("policy", policy)]
  >|= ignore

let entry (did, read, write) =
  `Assoc [("did", `String did); ("read", `Bool read); ("write", `Bool write)]

let put_fields space members =
  [("space", `String space); ("members", `List (List.map entry members))]

let remove_fields space dids = [("space", `String space); ("dids", strings dids)]

let put_members db space members =
  let%lwt body = succeed db "putMembers" (put_fields space members) in
  check bool "no body" true (body = `Null) ;
  Lwt.return_unit

let remove_members db space dids =
  succeed db "removeMembers" (remove_fields space dids) >|= ignore

let full_policy ?(public_read = false) ?(public_write = false) ?allowed_apps
    ?(publish_policy = false) ?(publish_members = false) () =
  members_policy
    ( [("publicRead", `Bool public_read); ("publicWrite", `Bool public_write)]
    @ Option.fold allowed_apps ~none:[] ~some:(fun apps ->
        [("allowedApps", strings apps)] )
    @ [ ("publishPolicy", `Bool publish_policy)
      ; ("publishMembers", `Bool publish_members) ] )

(* other services, for tests that need them. they're all on one server on this machine *)

let answers : (string, Dream.request -> Dream.response Lwt.t) Hashtbl.t =
  Hashtbl.create 10

let requests : Dream.request list ref = ref []

let path_of req = fst (Dream.split_target (Dream.target req))

let serve () =
  let socket = Unix.socket PF_INET SOCK_STREAM 0 in
  Unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) ;
  let port =
    match Unix.getsockname socket with ADDR_INET (_, port) -> port | _ -> 0
  in
  Unix.close socket ;
  Lwt.async (fun () ->
      Util.Http.serve ~interface:"127.0.0.1" ~port (fun req ->
          requests := req :: !requests ;
          match Hashtbl.find_opt answers (path_of req) with
          | Some answer ->
              answer req
          | None ->
              Dream.empty `Not_Found ) ) ;
  let origin = Printf.sprintf "http://127.0.0.1:%d" port in
  let rec wait () =
    try%lwt Lwt.map ignore (Util.Http.fetch (Uri.of_string origin))
    with _ ->
      let%lwt () = Lwt_unix.sleep 0.01 in
      wait ()
  in
  let%lwt () = wait () in
  Lwt.return origin

let respond ?(status = `OK) ?(content_type = "application/json") body _ =
  Dream.respond ~status ~headers:[("Content-Type", content_type)] body

let respond_json json = respond (Json.to_string json)

let redirect_to url _ =
  Dream.respond ~status:`Found ~headers:[("Location", url)] ""

(* using credentials *)

(* someone else who has spaces, also on another server *)
let forum = "did:web:forum.invalid"

let forum_key = Kleidos.K256.generate_keypair () |> fst

type reader = {credential: string; key: bytes}

let get_credential ?expires_in ?(signing_key = k256 forum_key) space =
  let key = new_key () in
  let credential =
    Space.Token.create_credential ?expires_in ~space ~key:(did_key key)
      ~signing_key ()
    |> Result.get_ok
  in
  {credential; key}

let sign ?(scheme = Space.Token.scheme) ?(repo = did) {credential; key} =
  let authorization = scheme ^ " " ^ credential in
  let params =
    {|("authorization" "atproto-space-audience");tag="atproto-space-credential"|}
  in
  let base =
    Printf.sprintf
      "\"authorization\": %s\n\
       \"atproto-space-audience\": %s\n\
       \"@signature-params\": %s"
      authorization repo params
  in
  let signature =
    Kleidos.P256.sign ~privkey:key ~msg:(Bytes.of_string base)
    |> Bytes.to_string |> Base64.encode_string
  in
  [ ("Authorization", authorization)
  ; ("Atproto-Space-Audience", repo)
  ; ("Signature-Input", "sig=" ^ params)
  ; ("Signature", "sig=:" ^ signature ^ ":") ]

(* archives, with whatever there is to get wrong *)
module Archives = struct
  module String_map = Dag_cbor.String_map

  let lobby = uri ~authority:forum "lobby"

  let to_string (archive : Star.stream) =
    Lwt_seq.to_list archive
    >|= fun chunks -> Bytes.to_string (Bytes.concat Bytes.empty chunks)

  let of_string ?(chunk_size = max_int) archive : Star.stream =
    let length = String.length archive in
    Lwt_seq.unfold
      (fun start ->
        if start >= length then None
        else
          let size = Int.min chunk_size (length - start) in
          Some (Bytes.of_string (String.sub archive start size), start + size) )
      0

  let star meta pairs =
    Star.write (String_map.of_list meta)
      (Lwt_seq.of_list
         (List.map (fun (key, value) : Star.pair -> {key; value}) pairs) )
    |> to_string

  let encode fields = Dag_cbor.encode (`Map (String_map.of_list fields))

  let note text = encode [("text", `String text)]

  let replace name value fields =
    List.map (fun (key, old) -> (key, if key = name then value else old)) fields

  (* what a repo with [records] is like, whether or not they can be in one *)
  let digest records =
    let hash = Lthash.create () in
    List.iter
      (fun (path, value) ->
        Lthash.add hash (path ^ "/" ^ Cid.to_string (Cid.create Dcbor value)) )
      records ;
    Lthash.digest hash

  let some_rev = "3kabcdefgh222"

  let repo_meta ?(repo = did) ?(space = lobby) ?(rev = some_rev) records =
    [ ("$type", `String "atproto-space-repo")
    ; ("ver", `Integer 1L)
    ; ("repo", `String repo)
    ; ("space", `String space)
    ; ("rev", `String rev)
    ; ("data", `Bytes (digest records)) ]

  let repo_archive ?repo ?space ?rev records =
    star (repo_meta ?repo ?space ?rev records) records

  let space_meta space =
    [ ("$type", `String "atproto-space-meta")
    ; ("ver", `Integer 1L)
    ; ("space", `String space) ]

  let policy_pair policy = ("policy", Dag_cbor.encode_yojson policy)

  let member_pair ?rkey (did, read, write) =
    ( "com.atproto.memberspace.member/" ^ Option.value rkey ~default:did
    , encode
        [ ("$type", `String "com.atproto.memberspace.member")
        ; ("read", `Boolean read)
        ; ("write", `Boolean write) ] )

  let some_data = Bytes.make 32 'a'

  let writer_pair ?(data = some_data) (did, repo_rev, space_rev) =
    ( "writer/" ^ did
    , encode
        [ ("repoRev", `String repo_rev)
        ; ("data", `Bytes data)
        ; ("spaceRev", `String space_rev) ] )

  let list_policy = full_policy ()

  let public_policy = full_policy ~public_read:true ~public_write:true ()

  let meta_archive space pairs = star (space_meta space) pairs

  let read_store ?(did = did) f =
    Lwt.bind (User_store.connect did) (fun store -> Store.read store f)

  let get_state ?did space =
    read_store ?did (fun conn -> Store.get_repo conn (parsed space))

  let rev_of_state = Option.map (fun ({rev; _} : Store.repo) -> rev)

  (* what's stored has to be what the archive says *)
  let check_repo ?(records = []) space =
    let%lwt state = get_state space in
    let%lwt stored =
      read_store (fun conn ->
          Store.list_records conn (parsed space) ~with_data:true ~limit:100_000 )
    in
    check
      (list (pair string string))
      "records"
      (List.map (fun (path, data) -> (path, Bytes.to_string data)) records)
      (List.map
         (fun ({path; data; _} : Store.record) ->
           (path, Bytes.to_string (Option.get data)) )
         stored ) ;
    check bool "hash" true
      ( Option.map (fun ({hash; _} : Store.repo) -> Lthash.digest hash) state
      = Some (digest records) ) ;
    Lwt.return (Option.get (rev_of_state state))
end
