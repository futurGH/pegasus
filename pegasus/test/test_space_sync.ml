open Alcotest
open Pegasus
open Lwt.Infix
open Space_requests
module Mac = Space.Mac
module Token = Space.Token
module Archive = Space.Archive

(* who else there is

   both of these are on other servers. their names can't be looked up, so what's in the
   cache is all that there is to know about them *)

let forum = "did:web:forum.invalid"

let forum_key = Kleidos.K256.generate_keypair () |> fst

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

let with_db f =
  with_db (fun db ->
      publish_key forum (k256 forum_key) ;
      publish_key reader_did (k256 reader_key) ;
      publish_key did Env.jwt_key ;
      publish_key other_did Env.jwt_key ;
      Hashtbl.reset Rate_limiter.Route.limiters ;
      f db )

(* a space that belongs to someone on another server *)
let lobby = uri ~authority:forum "lobby"

let parsed space = Option.get (Util.Space_uri.parse_space space)

(* reading with a credential *)

type reader = {credential: string; key: bytes}

let get_credential ?expires_in ?(signing_key = k256 forum_key) space =
  let key = new_key () in
  let credential =
    Token.create_credential ?expires_in ~space ~key:(did_key key) ~signing_key
      ()
    |> Result.get_ok
  in
  {credential; key}

let sign ?(scheme = Token.scheme) ?(repo = did) {credential; key} =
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

let accept_signature ?profile_tag profile key =
  let tag = Mac.tag profile in
  ( "Accept-Signature"
  , Printf.sprintf {|mac=("%s";sf);keyid="%s";tag="%s"|} tag key
      (Option.value profile_tag ~default:tag) )

let get_kem_key db did =
  match%lwt Data_store.get_actor_by_identifier did db with
  | Some {kem_key= Some key; _} ->
      Lwt.return
        Kleidos.(pubkey_to_did_key (derive_pubkey (parse_multikey_str key)))
  | _ ->
      fail "no kem key"

(* what a reader sends to get a mac, and how it checks the response's *)
let ask_for_mac db profile ?(repo = did) () =
  let%lwt recipient = get_kem_key db repo in
  let key_share, secret = Result.get_ok (Kleidos.Kem.encapsulate ~recipient) in
  let ((_, value) as header) = accept_signature profile key_share in
  let request =
    Mac.require_request profile ~headers:(function
      | "Accept-Signature" ->
          [value]
      | _ ->
          [] )
    |> Result.get_ok
  in
  let verify response expected =
    List.iter
      (fun (name, value) ->
        if name <> "vary" then
          check (option string) name (Some value) (Dream.header response name) )
      (expected ~secret request)
  in
  Lwt.return (header, verify)

let commit_methods = ["getLatestCommit"; "listRepoOps"; "getRepo"]

let profile_of name : Mac.profile option =
  if name = "getRecord" then Some Record
  else if List.mem name commit_methods then Some Commit
  else None

let query_of fields =
  List.map
    (fun (key, value) ->
      (key, match value with `String s -> s | value -> Json.to_string value) )
    fields

(* everything that can be read, for a record com.example.post/a that exists *)
let reads ?repo space =
  [ ("getRecord", at ?repo space "com.example.post/a" [])
  ; ("listRecords", in_repo ?repo space [])
  ; ("getBlob", in_repo ?repo space [("cid", `String no_blob)])
  ; ("listBlobs", in_repo ?repo space [])
  ; ("getLatestCommit", in_repo ?repo space [])
  ; ("listRepoOps", in_repo ?repo space [])
  ; ("getRepo", in_repo ?repo space []) ]

(* like a reader would, with whatever else the headers are *)
let read ?(repo = did) ?(headers = []) ?reader db name fields =
  let signed = Option.fold reader ~none:[] ~some:(sign ~repo) in
  let%lwt mac =
    match profile_of name with
    | Some profile when repo = did || repo = other_did ->
        let%lwt header, _ = ask_for_mac db profile ~repo () in
        Lwt.return [header]
    | _ ->
        Lwt.return []
  in
  let headers =
    headers
    @ List.filter
        (fun (name, _) -> not (List.mem_assoc name headers))
        (signed @ mac)
  in
  let headers = List.filter (fun (_, value) -> value <> "") headers in
  request ~auth:(Headers headers) ~query:(query_of fields) db name

let error_of response =
  let%lwt body = Dream.body response in
  let body = try parse body with _ -> `Null in
  let error =
    match body with
    | `Assoc fields -> (
      match List.assoc_opt "error" fields with
      | Some (`String error) ->
          check bool "has a message" true
            (String.length (text "message" body) > 5) ;
          error
      | _ ->
          "" )
    | _ ->
        ""
  in
  Lwt.return (Dream.status_to_int (Dream.status response), error)

let result = pair int string

let ok = (200, "")

(* there's no such blob, but it's looked for *)
let expected_ok name = if name = "getBlob" then (400, "BlobNotFound") else ok

let check_reads ?repo ?headers ?reader db what space expected =
  Lwt_list.iter_s
    (fun (name, fields) ->
      let%lwt response = read ?repo ?headers ?reader db name fields in
      let%lwt found = error_of response in
      check result (name ^ " " ^ what) (expected name) found ;
      Lwt.return_unit )
    (reads ?repo space)

let all = Fun.const

(* tokens *)

(* its type, iss, sub, lifetime and jti *)
let claims token =
  let header, payload = Result.get_ok (Jwt.decode_jwt token) in
  let number key = Json.Util.(to_int (member key payload)) in
  check bool "issued now" true (abs (Util.Time.now_s () - number "iat") < 3) ;
  ( text "typ" header
  , text "iss" payload
  , text "sub" payload
  , number "exp" - number "iat"
  , text "jti" payload )

let get_delegation ?auth db space =
  succeed ?auth db "getDelegationToken" [("space", `String space)]
  >|= text "token"

let test_delegation db =
  let%lwt token = get_delegation db lobby in
  let typ, iss, sub, lifetime, jti = claims token in
  check (list string) "claims"
    ["atproto-space-delegation+jwt"; did; lobby; "60"]
    [typ; iss; sub; string_of_int lifetime] ;
  let%lwt again = get_delegation db lobby in
  let _, _, _, _, other_jti = claims again in
  check bool "each has its own id" true (jti <> other_jti) ;
  (* the way the space's authority checks it *)
  let%lwt verified =
    Token.verify_delegation ~space:lobby token
      ~get_signing_key:(fun ~skip_cache did ->
        Id_resolver.Did.get_signing_key ~skip_cache did )
      ~use_jti:(fun _ ~until:_ -> Lwt.return_true)
  in
  check bool "is valid" true (verified = Ok did) ;
  let%lwt response =
    request ~auth:me db "getDelegationToken" ~query:[("space", lobby)]
  in
  check (option string) "isn't stored" (Some "no-store")
    (Dream.header response "Cache-Control") ;
  let app scope = App (Printf.sprintf "space:%s?%s" space_type scope) in
  let fields = [("space", `String lobby)] in
  let%lwt _ =
    get_delegation ~auth:(app ("action=read&authority=" ^ forum)) db lobby
  in
  let%lwt _ = get_delegation ~auth:(app "action=read&authority=*") db lobby in
  let%lwt () =
    Lwt_list.iter_s
      (fun scope ->
        refuse ~auth:(app scope) ~why:scope db "getDelegationToken" fields
          insufficient_scope )
      [ "action=read_self&authority=*"
      ; "action=read"
      ; "action=read&authority=" ^ did
      ; "action=read&skey=other&authority=*"
      ; "action=create&authority=*"
      ; "action=create&manage=update&authority=*" ]
  in
  let%lwt () =
    refuse db "getDelegationToken"
      ~auth:(App "space:com.example.other?action=read&authority=*") fields
      insufficient_scope
  in
  let reader = get_credential lobby in
  let%lwt () =
    refuse db "getDelegationToken"
      ~auth:(Headers (sign reader))
      fields (401, "AuthRequired")
  in
  let%lwt () = refuse db "getDelegationToken" [] invalid in
  Lwt_list.iter_s
    (fun space ->
      refuse db "getDelegationToken" [("space", `String space)] invalid )
    [""; "at://" ^ did; lobby ^ "/"; lobby ^ "/" ^ did ^ "/com.example.post/a"]

let authorization ?key ?token space fields =
  let key = Option.value key ~default:(did_key (new_key ())) in
  ("space", `String space)
  :: ("credentialKey", `String key)
  :: (Option.to_list token |> List.map (fun t -> ("delegationToken", `String t)))
  @ fields

let authorize ?(space_of_token = Fun.id) ?(fields = []) db space =
  let%lwt token = get_delegation db (space_of_token space) in
  let key = new_key () in
  let%lwt body =
    succeed ~auth:Anonymous db "authorizeSpaceSync"
      (authorization ~key:(did_key key) ~token space fields)
  in
  Lwt.return ({credential= text "credential" body; key}, member "spaceRev" body)

let test_authorize db =
  let%lwt space = create_space db "own" in
  let%lwt reader, rev = authorize db space in
  check bool "nothing has changed yet" true (rev = `Null) ;
  let typ, iss, sub, lifetime, _ = claims reader.credential in
  check (list string) "claims"
    ["atproto-space-credential+jwt"; did; space; "600"]
    [typ; iss; sub; string_of_int lifetime] ;
  let%lwt () = put db space "com.example.post/a" >|= ignore in
  let%lwt () = check_reads ~reader db "with it" space expected_ok in
  let%lwt again, rev = authorize db space in
  let%lwt expected =
    succeed db "listSpaces" []
    >|= fun json ->
    member "spaceRev" (List.hd Json.Util.(to_list (member "spaces" json)))
  in
  check string "the space's rev" (Json.to_string expected) (Json.to_string rev) ;
  check bool "is a tid" true (Mist.Tid.is_valid (Json.Util.to_string rev)) ;
  let%lwt () =
    check_reads ~reader:again db "with the other" space expected_ok
  in
  (* logins don't matter for this one *)
  let%lwt token = get_delegation db space in
  let%lwt response =
    request
      ~auth:(Headers [("Authorization", "Bearer x")])
      db "authorizeSpaceSync"
      ~body:(Json.to_string (`Assoc (authorization ~token space [])))
  in
  check int "ignores other credentials" 200
    (Dream.status_to_int (Dream.status response)) ;
  check (option string) "isn't stored" (Some "no-store")
    (Dream.header response "Cache-Control") ;
  Lwt.return_unit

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

let test_authorize_refusals db =
  let%lwt space = create_space db "own" in
  let%lwt () = put db space "com.example.post/a" >|= ignore in
  let missing = uri "missing" in
  let refuse_token why token expected =
    refuse_authorization ~why db (authorization ~token space []) expected
  in
  (* nobody else finds out if the space exists *)
  let answers = ref [] in
  let%lwt () =
    Lwt_list.iter_s
      (fun (space, token) ->
        let%lwt status, body =
          call ~auth:Anonymous db "authorizeSpaceSync"
            (authorization ?token space [])
        in
        answers := (status, Json.to_string body) :: !answers ;
        Lwt.return_unit )
      [ (space, None)
      ; (missing, None)
      ; (space, Some (delegation space))
      ; (missing, Some (delegation missing))
      ; (space, Some (delegation ~iss:other_did ~signing_key:Env.jwt_key space))
      ]
  in
  let first = List.hd !answers in
  check bool "the same for all" true (List.for_all (( = ) first) !answers) ;
  check int "refused" 400 (fst first) ;
  check string "as missing" "SpaceNotFound"
    (text "error" (Json.from_string (snd first))) ;
  (* also not from the owner's own token *)
  let%lwt token = get_delegation db missing in
  let%lwt () =
    refuse_authorization db (authorization ~token missing []) not_found
  in
  (* not here *)
  let%lwt token = get_delegation db lobby in
  let%lwt () =
    refuse_authorization db (authorization ~token lobby []) not_found
  in
  (* tokens *)
  let own ?typ ?aud ?life ?(signing_key = Env.jwt_key) ?(space = space) () =
    delegation ~iss:did ~signing_key ?typ ?aud ?life space
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (why, token) -> refuse_token why token bad_token)
      [ ("empty", "")
      ; ("garbage", "a.b.c")
      ; ("for another space", own ~space:missing ())
      ; ("for another authority", own ~aud:(other_did ^ "#atproto_pds") ())
      ; ("for no service", own ~aud:did ())
      ; ("expired", own ~life:(-60) ())
      ; ("for too long", own ~life:7200 ())
      ; ("of another type", own ~typ:"at+jwt" ())
      ; ("without a type", own ~typ:"" ())
      ; ("a session", fst (Jwt.generate_jwt did))
      ; ( "a credential"
        , (get_credential ~signing_key:Env.jwt_key space).credential )
      ; ( "signed by someone else"
        , delegation ~signing_key:(k256 forum_key) space ) ]
  in
  (* a key that can't be looked up isn't the token's fault *)
  let%lwt () =
    refuse_token "from nowhere"
      (delegation ~iss:"did:web:nowhere.invalid" space)
      (500, "InternalServerError")
  in
  (* once *)
  let token = own () in
  let%lwt _ =
    succeed ~auth:Anonymous db "authorizeSpaceSync"
      (authorization ~token space [])
  in
  let%lwt () = refuse_token "again" token bad_token in
  (* also if it was used for something that was refused *)
  let token = own ~space:missing () in
  let%lwt () =
    refuse_authorization db (authorization ~token missing []) not_found
  in
  let%lwt () =
    refuse_authorization db (authorization ~token missing []) bad_token
  in
  (* the reader's key *)
  let%lwt () =
    Lwt_list.iter_s
      (fun key ->
        let token = own () in
        let%lwt () =
          refuse_authorization ~why:key db
            (authorization ~key ~token space [])
            invalid
        in
        (* the token hasn't been used up *)
        succeed ~auth:Anonymous db "authorizeSpaceSync"
          (authorization ~token space [])
        >|= ignore )
      [ ""
      ; "x"
      ; "did:key:"
      ; "did:key:zDnaExample"
      ; did
      ; String.sub (did_key (new_key ())) 8 40
      ; Kleidos.K256.(pubkey_to_did_key (derive_pubkey ~privkey:forum_key)) ]
  in
  (* nobody would be told that notices never come *)
  let notify =
    ( "notify"
    , `Assoc
        [("endpoint", `String "https://app.example.com"); ("token", `String "a")]
    )
  in
  let%lwt () =
    refuse_authorization db
      (authorization ~token:(own ()) space [notify])
      (400, "RegistrationNotConfirmed")
  in
  let%lwt () =
    refuse_authorization db (authorization space [notify]) not_found
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun fields -> refuse_authorization db fields invalid)
      [ []
      ; [("space", `String space)]
      ; authorization "at:space/x" []
      ; authorization (space ^ "/") []
      ; authorization space [("delegationToken", `Int 1)]
      ; authorization space [("notify", `String "x")] ]
  in
  (* deactivated *)
  let token = own () in
  let deactivated = (400, "RepoDeactivated") in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = refuse_token "deactivated" token deactivated in
  let%lwt () = refuse_authorization db (authorization missing []) deactivated in
  let%lwt () = Data_store.activate_actor did db in
  (* deleted, which everyone gets to know *)
  let%lwt () = succeed db "deleteSpace" [("space", `String space)] >|= ignore in
  let deleted = (400, "SpaceDeleted") in
  let%lwt () = refuse_token "deleted" token deleted in
  let%lwt () = refuse_token "deleted, with a bad token" "x" deleted in
  let%lwt () = refuse_authorization db (authorization space []) deleted in
  (* it can come back *)
  let%lwt _ = create_space db "own" in
  let%lwt () = refuse_authorization db (authorization space []) not_found in
  let%lwt () =
    succeed ~auth:Anonymous db "authorizeSpaceSync"
      (authorization ~token space [])
    >|= ignore
  in
  let%lwt () = Data_store.delete_actor did db in
  refuse_authorization db (authorization space []) not_found

(* takes a pool's only connection, until the returned function is called *)
let hold pool =
  let taken, take = Lwt.wait () and released, release = Lwt.wait () in
  let holding =
    Util.Sqlite.use_pool pool (fun _ ->
        Lwt.wakeup_later take () ; released >|= Result.ok )
  in
  let%lwt () = taken in
  Lwt.return (fun () ->
      Lwt.wakeup_later release () ;
      holding )

let test_authorize_races db =
  let%lwt space = create_space db "own" in
  let%lwt token = get_delegation db space in
  let fields = authorization ~token space [] in
  let%lwt results =
    Lwt_list.map_p
      (fun _ -> call ~auth:Anonymous db "authorizeSpaceSync" fields)
      (List.init 20 ignore)
  in
  check int "one can use it" 1
    (List.length (List.filter (fun (status, _) -> status = 200) results)) ;
  List.iter
    (fun (status, body) ->
      if status <> 200 then
        check result "the others can't" bad_token (status, text "error" body) )
    results ;
  (* the space is deleted while the token is being checked *)
  let%lwt token = get_delegation db space in
  let%lwt store = User_store.connect did in
  let%lwt release_store = hold store.db in
  let pending =
    call ~auth:Anonymous db "authorizeSpaceSync" (authorization ~token space [])
  in
  let%lwt () = Lwt_unix.sleep 0.05 in
  let%lwt release_db = hold db in
  let%lwt () = release_store () in
  let%lwt () = Lwt_unix.sleep 0.05 in
  let%lwt _ =
    Store.transact store (fun tx -> Store.delete_space tx (parsed space))
  in
  check bool "it's still being checked" true (Lwt.is_sleeping pending) ;
  let%lwt () = release_db () in
  let%lwt status, body = pending in
  check result "too late" (400, "SpaceDeleted") (status, text "error" body) ;
  Lwt.return_unit

let test_authorize_limit db =
  let name = "com.atproto.space.authorizeSpaceSync-0" in
  let%lwt () = refuse_authorization db (authorization (uri "a") []) not_found in
  let limiter = Hashtbl.find Rate_limiter.Route.limiters name in
  check int "how many" 3000 limiter.max_points ;
  let key = Seq.uncons (Hashtbl.to_seq_keys limiter.buckets) in
  let key = fst (Option.get key) in
  let%lwt () =
    match Rate_limiter.consume limiter ~key ~points:2999 with
    | Ok _ ->
        Lwt.return_unit
    | _ ->
        fail "used up more than one"
  in
  let%lwt status, _ =
    call ~auth:Anonymous db "authorizeSpaceSync" (authorization (uri "a") [])
  in
  check int "enough" 429 status ;
  Lwt.return_unit

(* access *)

let test_access db =
  let%lwt () = put db lobby "com.example.post/a" >|= ignore in
  let reader = get_credential lobby in
  let refused name = all (401, name) in
  let check_reads ?repo ?headers ?reader what space expected =
    check_reads ?repo ?headers ?reader db what space expected
  in
  let%lwt () = check_reads "with a credential" ~reader lobby expected_ok in
  let%lwt () = check_reads "again" ~reader lobby expected_ok in
  let%lwt () =
    check_reads "in lower case" lobby expected_ok ~reader
      ~headers:(sign ~scheme:"atproto-space-credential" reader)
  in
  (* for others *)
  let%lwt () =
    check_reads "another space" ~reader
      (uri ~authority:forum "other")
      (all (400, "InvalidCredential"))
  in
  let%lwt own = create_space db "own" in
  let%lwt () = put db own "com.example.post/a" >|= ignore in
  let%lwt () =
    check_reads "another authority" ~reader own (all (400, "InvalidCredential"))
  in
  let%lwt () =
    check_reads "another repo" lobby ~reader
      (refused "BadSpaceAudience")
      ~headers:(sign ~repo:other_did reader)
  in
  let%lwt () =
    check_reads "an account that isn't here" ~repo:reader_did ~reader lobby
      (all (400, "RepoNotFound"))
  in
  let%lwt () =
    check_reads "something else" ~repo:"space-owner.invalid" ~reader lobby
      (all invalid)
  in
  (* an account without a repo in the space *)
  let%lwt () =
    check_reads "no repo" ~repo:other_did ~reader lobby (fun name ->
        if List.mem name commit_methods then (400, "RepoNotFound")
        else if name = "getRecord" then (400, "RecordNotFound")
        else expected_ok name )
  in
  (* credentials *)
  let expired =
    let now = Util.Time.now_s () in
    let key = new_key () in
    { key
    ; credential=
        Jwt.sign_jwt ~typ:"atproto-space-credential+jwt" ~kid:"#atproto"
          ~signing_key:(k256 forum_key)
          (`Assoc
             [ ("iss", `String forum)
             ; ("sub", `String lobby)
             ; ("iat", `Int (now - 700))
             ; ("exp", `Int (now - 100))
             ; ("jti", `String "a")
             ; ("cnf", `Assoc [("kid", `String (did_key key))]) ] ) }
  in
  let%lwt () =
    check_reads "expired" ~reader:expired lobby (refused "JwtExpired")
  in
  let%lwt () =
    check_reads "someone else's"
      ~reader:{reader with key= new_key ()}
      lobby
      (refused "BadSpaceSignature")
  in
  let%lwt () =
    check_reads "forged" lobby
      ~reader:(get_credential ~signing_key:(k256 reader_key) lobby)
      (refused "BadJwtSignature")
  in
  let%lwt token = get_delegation db lobby in
  let%lwt () =
    check_reads "a delegation token" lobby (refused "BadJwtType")
      ~reader:{reader with credential= token}
  in
  let%lwt () =
    check_reads "a session" lobby (refused "BadJwtType")
      ~reader:{reader with credential= fst (Jwt.generate_jwt did)}
  in
  let%lwt () =
    check_reads "garbage"
      ~reader:{reader with credential= "x"}
      lobby (refused "BadJwt")
  in
  let%lwt () =
    check_reads "no key to be found"
      (uri ~authority:"did:web:nowhere.invalid" "a")
      ~reader:(get_credential (uri ~authority:"did:web:nowhere.invalid" "a"))
      (all (500, "InternalServerError"))
  in
  (* headers *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, value, expected) ->
        check_reads
          (Printf.sprintf "%s: %s" name value)
          lobby expected ~reader
          ~headers:[(name, value)] )
      [ ("Authorization", "", refused "AuthRequired")
      ; ("Authorization", Token.scheme, refused "BadJwt")
      ; ( "Authorization"
        , "Bearer " ^ reader.credential
        , all (400, "InvalidToken") )
      ; ("Authorization", "DPoP " ^ reader.credential, all invalid)
      ; ("Signature", "", refused "BadSpaceSignature")
      ; ("Signature-Input", "", refused "BadSpaceSignature")
      ; ("Atproto-Space-Audience", "", refused "BadSpaceSignature")
      ; ("Atproto-Space-Audience", other_did, refused "BadSpaceSignature") ]
  in
  (* the verifier and the endpoint mustn't look at different parameters *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields) ->
        Lwt_list.iter_s
          (fun extra ->
            let%lwt response = read ~reader db name (fields @ extra) in
            let%lwt found = error_of response in
            check result (name ^ " with a repeated parameter") invalid found ;
            let%lwt response = read ~reader db name (extra @ fields) in
            let%lwt found = error_of response in
            check result (name ^ " with it first") invalid found ;
            Lwt.return_unit )
          [ [("space", `String own)]
          ; [("space", `String lobby)]
          ; [("repo", `String other_did)]
          ; [("repo", `String did)] ] )
      (reads lobby)
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields) ->
        let%lwt response =
          read ~reader db name
            (List.remove_assoc "repo" fields)
            ~headers:(sign ~repo:forum reader)
        in
        let%lwt found = error_of response in
        check result (name ^ " without a repo") invalid found ;
        let%lwt response =
          read ~reader db name (List.remove_assoc "space" fields)
        in
        let%lwt found = error_of response in
        check result (name ^ " without a space") invalid found ;
        Lwt.return_unit )
      (reads lobby)
  in
  (* it's only for reading *)
  let%lwt () =
    let auth = Headers (sign reader) in
    let path = "com.example.post/b" in
    Lwt_list.iter_s
      (fun (name, fields) -> refuse ~auth db name fields (401, "AuthRequired"))
      [ ( "createSpace"
        , [("spaceType", `String space_type); ("policy", personal)] )
      ; ("updateSpace", [("space", `String lobby); ("policy", personal)])
      ; ("deleteSpace", [("space", `String lobby)])
      ; ("getSpace", [("space", `String lobby)])
      ; ("listSpaces", [])
      ; ("createRecord", at lobby path [("record", record "a")])
      ; ("putRecord", at lobby path [("record", record "a")])
      ; ("deleteRecord", at lobby "com.example.post/a" [])
      ; ("applyWrites", in_repo lobby (apply [create_ path]))
      ; ("clearRecords", in_repo lobby [])
      ; ("getDelegationToken", [("space", `String lobby)]) ]
  in
  let%lwt () = check_paths db lobby ["com.example.post/a"] in
  (* the account itself sees the same, but no one else's *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields) ->
        let get auth =
          request ~auth ~query:(query_of fields) db name >>= error_of
        in
        let%lwt mine = get me in
        check result name (expected_ok name) mine ;
        let%lwt others = get (Session other_did) in
        check result (name ^ " of another account") (400, "RepoNotFound") others ;
        let app scope = App (Printf.sprintf "space:%s?%s" space_type scope) in
        let%lwt allowed = get (app "action=read_self&authority=*") in
        check result (name ^ " with an app") (expected_ok name) allowed ;
        let%lwt refused = get (app "collection=*&authority=*&action=create") in
        check result
          (name ^ " with an app that only writes")
          insufficient_scope refused ;
        Lwt.return_unit )
      (reads lobby)
  in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () =
    check_reads "deactivated" ~reader lobby (all (400, "RepoDeactivated"))
  in
  let%lwt () = Data_store.delete_actor did db in
  match%lwt
    read ~repo:reader_did ~reader db "listRecords" (in_repo ~repo:did lobby [])
  with
  | response ->
      let%lwt found = error_of response in
      check result "deleted" (401, "BadSpaceAudience") found ;
      let%lwt response =
        request db "listRecords"
          ~auth:(Headers (sign reader))
          ~query:(query_of (in_repo lobby []))
      in
      let%lwt found = error_of response in
      check result "deleted" (400, "RepoNotFound") found ;
      Lwt.return_unit

let test_blobs db =
  let%lwt store = User_store.connect did in
  let upload content =
    let data = Bytes.of_string content in
    let cid = Cid.create Raw data in
    let%lwt _ =
      User_store.put_blob store cid "text/plain" data |> Lwt.map ignore
    in
    Lwt.return (Cid.to_string cid)
  in
  let%lwt shared = upload "for the lobby" in
  let%lwt private_ = upload "for another space" in
  let with_blob cid =
    `Assoc
      [ ( "file"
        , `Assoc
            [ ("$type", `String "blob")
            ; ("ref", `Assoc [("$link", `String cid)])
            ; ("mimeType", `String "text/plain")
            ; ("size", `Int 13) ] ) ]
  in
  let%lwt _ = put db lobby "com.example.post/a" ~value:(with_blob shared) in
  let%lwt own = create_space db "own" in
  let%lwt _ = put db own "com.example.post/a" ~value:(with_blob private_) in
  let reader = get_credential lobby in
  let get cid =
    read ~reader db "getBlob" (in_repo lobby [("cid", `String cid)])
  in
  let%lwt response = get shared in
  let%lwt body = Dream.body response in
  check string "a blob in the space" "for the lobby" body ;
  check (option string) "only for this reader" (Some "private")
    (Dream.header response "Cache-Control") ;
  check (option string) "isn't shown as a page" (Some "nosniff")
    (Dream.header response "X-Content-Type-Options") ;
  let%lwt found = get private_ >>= error_of in
  check result "one in another space" (400, "BlobNotFound") found ;
  let%lwt response = read ~reader db "listBlobs" (in_repo lobby []) in
  let%lwt body = Dream.body response in
  check string "only the space's"
    (Printf.sprintf {|{"cids":["%s"]}|} shared)
    body ;
  Lwt.return_unit

let test_revocation db =
  let other = uri ~authority:forum "other" in
  let%lwt () = put db lobby "com.example.post/a" >|= ignore in
  let%lwt () = put db other "com.example.post/a" >|= ignore in
  let reader = get_credential lobby in
  let jti {credential; _} =
    let _, _, _, _, jti = claims credential in
    jti
  in
  let until = Util.Time.now_s () + 3600 in
  let revoke ?(until = until) space readers =
    Data_store.revoke_space_credentials ~space ~until (List.map jti readers) db
  in
  let%lwt () = revoke lobby [get_credential lobby; get_credential lobby] in
  let%lwt () = revoke lobby [] in
  let%lwt () = check_reads ~reader db "others are" lobby expected_ok in
  let%lwt () = revoke other [reader] in
  let%lwt () = check_reads ~reader db "elsewhere" lobby expected_ok in
  let%lwt () = revoke lobby [get_credential lobby; reader] in
  let revoked = all (401, "CredentialRevoked") in
  let%lwt () = check_reads ~reader db "revoked" lobby revoked in
  (* again, and for a shorter time *)
  let%lwt () = revoke lobby [reader; reader] in
  let%lwt () = revoke ~until:(Util.Time.now_s () - 10) lobby [reader] in
  let%lwt () = revoke lobby [get_credential lobby] in
  check_reads ~reader db "still revoked" lobby revoked

let count_rows db table =
  Util.Sqlite.use_pool db (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.find
        Caqti_request.Infix.(
          Caqti_type.(unit ->! int)
            ~oneshot:true
            ("SELECT count(*) FROM " ^ table) )
        () )

(* what's remembered about tokens goes away again *)
let test_forgetting db =
  let now = Util.Time.now_s () in
  let use key until = Data_store.use_space_token ~key ~until db in
  let%lwt first = use "a" (now + 60) in
  let%lwt again = use "a" (now + 60) in
  let%lwt other = use "b" (now - 10) in
  check (list bool) "only once" [true; false; true] [first; again; other] ;
  let%lwt _ = use "c" (now + 60) in
  let%lwt left = count_rows db "space_used_token" in
  check int "without the expired one" 2 left ;
  let revoke jti until =
    Data_store.revoke_space_credentials ~space:lobby ~until [jti] db
  in
  let%lwt () = revoke "a" (now - 10) in
  let%lwt () = revoke "b" (now + 60) in
  let%lwt left = count_rows db "space_revoked_credential" in
  check int "without the expired one" 1 left ;
  Lwt.return_unit

(* macs *)

let kem_key_of did db =
  match%lwt Data_store.get_actor_by_identifier did db with
  | Some {kem_key; _} ->
      Lwt.return kem_key
  | None ->
      fail "no account"

let set_kem_key db did key =
  Util.Sqlite.use_pool db (fun conn ->
      let module C = (val conn : Caqti_lwt.CONNECTION) in
      C.exec
        Caqti_request.Infix.(
          Caqti_type.(t2 (option string) string ->. unit)
            "UPDATE actors SET kem_key = ? WHERE did = ?" )
        (key, did) )

let get_state ?(repo = did) space =
  let%lwt store = User_store.connect repo in
  Store.read store (fun conn -> Store.get_repo conn (parsed space))
  >|= Option.get

let commit_of ?(repo = did) space ({rev; hash} : Store.repo) : Mac.commit =
  {ver= 1; repo; space; rev; data= Lthash.digest hash}

let test_macs db =
  let path = "com.example.post/a" in
  let%lwt written = put db lobby path in
  let reader = get_credential lobby in
  let%lwt state = get_state lobby in
  let expected name ~secret request =
    if name = "getRecord" then
      Mac.record_headers ~secret request ~uri:(text "uri" written)
        ~cid:(Result.get_ok (Cid.of_string (text "cid" written)))
    else Mac.commit_headers ~secret request (commit_of lobby state)
  in
  let methods =
    List.filter_map
      (fun (name, fields) ->
        Option.map (fun profile -> (name, fields, profile)) (profile_of name) )
      (reads lobby)
  in
  check int "methods" 4 (List.length methods) ;
  let vary response =
    Dream.headers response "Vary" |> List.sort String.compare
  in
  let get ?(auth = sign reader) name fields headers =
    request ~auth:(Headers (auth @ headers)) ~query:(query_of fields) db name
  in
  let status response = Dream.status_to_int (Dream.status response) in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields, profile) ->
        let covered = Mac.covered_header profile in
        let has_mac response =
          check int name 200 (status response) ;
          check (list string) "vary"
            ["Accept-Signature"; "Authorization"]
            (vary response) ;
          check (option string) "readable in browsers"
            (Some (covered ^ ", Signature-Input, Signature"))
            (Dream.header response "Access-Control-Expose-Headers")
        in
        let%lwt header, verify = ask_for_mac db profile () in
        let%lwt response = get name fields [header] in
        has_mac response ;
        verify response (expected name) ;
        (* each is made for its reader *)
        let%lwt other_header, verify_other = ask_for_mac db profile () in
        let%lwt other = get name fields [other_header] in
        verify_other other (expected name) ;
        check bool "differs" true
          (Dream.header other "signature" <> Dream.header response "signature") ;
        (* the account itself can ask for one, but doesn't have to *)
        let own = auth_headers me ~method_:`GET ~target:"" in
        let%lwt response = get ~auth:own name fields [other_header] in
        has_mac response ;
        verify_other response (expected name) ;
        let%lwt response = get ~auth:own name fields [] in
        check int name 200 (status response) ;
        check (list string) "vary without a mac"
          ["Accept-Signature"; "Authorization"]
          (vary response) ;
        List.iter
          (fun header ->
            check (option string) header None (Dream.header response header) )
          [covered; "signature"; "signature-input"] ;
        (* bad requests *)
        let _, value = header in
        let other_profile : Mac.profile =
          match profile with Commit -> Record | Record -> Commit
        in
        let share =
          Kleidos.K256.(pubkey_to_did_key (derive_pubkey ~privkey:forum_key))
        in
        let wrong =
          [ ("garbage", [("Accept-Signature", "(((")])
          ; ("a k256 key", [accept_signature profile share])
          ; ("no key", [accept_signature profile ""])
          ; ( "two"
            , [ header
              ; ( "Accept-Signature"
                , "other=" ^ String.sub value 4 (String.length value - 4) ) ] )
          ; ( "both in one"
            , [ ( "Accept-Signature"
                , value ^ ", other="
                  ^ String.sub value 4 (String.length value - 4) ) ] )
          ; ( "something else that's covered"
            , [ ( "Accept-Signature"
                , Printf.sprintf {|mac=("date");keyid="%s";tag="%s"|}
                    (did_key (new_key ()))
                    (Mac.tag profile) ) ] ) ]
        in
        let missing =
          [ ("none", [])
          ; ("empty", [("Accept-Signature", "")])
          ; ( "for something else"
            , [accept_signature other_profile (did_key (new_key ()))] ) ]
        in
        let refused auth (why, headers) =
          let%lwt response = get ~auth name fields headers in
          let%lwt found = error_of response in
          check result (name ^ ": " ^ why) (400, "InvalidSpaceMac") found ;
          Lwt.return_unit
        in
        let%lwt () =
          Lwt_list.iter_s (refused (sign reader)) (wrong @ missing)
        in
        let%lwt () = Lwt_list.iter_s (refused own) wrong in
        Lwt_list.iter_s
          (fun (why, headers) ->
            let%lwt response = get ~auth:own name fields headers in
            let%lwt found = error_of response in
            check result (name ^ ": " ^ why) ok found ;
            Lwt.return_unit )
          missing )
      methods
  in
  (* an older account that doesn't have the key for it yet *)
  let%lwt kem_key = kem_key_of did db in
  let%lwt () = set_kem_key db did None in
  let%lwt () = Lwt_unix.sleep 0.1 in
  let%lwt _ = Kem_backfill.withdraw ~did db in
  let share = did_key (new_key ()) in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields, profile) ->
        let own = auth_headers me ~method_:`GET ~target:"" in
        let header = accept_signature profile share in
        let get auth headers = get ~auth name fields headers >>= error_of in
        let%lwt reader = get (sign reader) [header] in
        let%lwt mine = get own [header] in
        let%lwt mine_without = get own [] in
        check (list result) (name ^ " without a key")
          [(500, "NotReady"); (500, "NotReady"); ok]
          [reader; mine; mine_without] ;
        (* so that it gets one, which is done in the background *)
        let%lwt () = Lwt_unix.sleep 0.1 in
        let%lwt state = get_kem_request db in
        check bool "asked for one" true (state = Some Queued) ;
        Kem_backfill.withdraw ~did db >|= ignore )
      methods
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields) ->
        if profile_of name <> None then Lwt.return_unit
        else
          let%lwt found = get name fields [] >>= error_of in
          check result (name ^ " doesn't need it") (expected_ok name) found ;
          Lwt.return_unit )
      (reads lobby)
  in
  set_kem_key db did kem_key

(* a page only has to say so if it's an error *)
let test_exposed_headers () =
  let after ?expose status =
    let response = Dream.response ~status "" in
    Option.iter
      (Dream.add_header response "Access-Control-Expose-Headers")
      expose ;
    Dream.header
      (Xrpc.add_dpop_nonce_if_needed response)
      "Access-Control-Expose-Headers"
    |> Option.value ~default:""
  in
  check (list string) "headers"
    [ "Signature"
    ; ""
    ; "Signature, DPoP-Nonce"
    ; "DPoP-Nonce"
    ; "Signature, DPoP-Nonce, WWW-Authenticate"
    ; "DPoP-Nonce, WWW-Authenticate"
    ; "DPoP-Nonce" ]
    [ after ~expose:"Signature" `OK
    ; after `OK
    ; after ~expose:"Signature" `Bad_Request
    ; after `Bad_Request
    ; after ~expose:"Signature" `Unauthorized
    ; after `Unauthorized
    ; after ~expose:"DPoP-Nonce" `Bad_Request ]

(* the log *)

let get_ops ?(fields = []) ?(space = lobby) db =
  succeed db "listRepoOps" (in_repo space fields)

let describe_op op =
  let short name = match member name op with `Null -> "-" | _ -> name in
  Printf.sprintf "%s/%s %s %s %s" (text "collection" op) (text "rkey" op)
    (short "cid") (short "prev")
    (match member "value" op with `Null -> "-" | value -> text "text" value)

let ops_of page = Json.Util.(to_list (member "ops" page))

let batch db ?(space = lobby) writes =
  succeed db "applyWrites" (in_repo space (apply writes)) >|= ignore

let test_ops db =
  let%lwt () =
    batch db [create_ "com.example.post/a"; create_ "com.example.post/b"]
  in
  let%lwt first = get_state lobby in
  let%lwt () = batch db [update_ ~text:"new" "com.example.post/a"] in
  let%lwt second = get_state lobby in
  let%lwt () =
    batch db [delete_ "com.example.post/b"; create_ "com.example.like/c"]
  in
  let%lwt third = get_state lobby in
  let%lwt page = get_ops db in
  let all =
    [ "com.example.post/a cid - -"
    ; "com.example.post/b cid - -"
    ; "com.example.post/a cid prev new"
    ; "com.example.post/b - prev -"
    ; "com.example.like/c cid - hi" ]
  in
  let check_ops what expected page =
    check (list string) what expected (List.map describe_op (ops_of page))
  in
  check_ops "values that are still there" all page ;
  check (list string) "revs"
    [first.rev; first.rev; second.rev; third.rev; third.rev]
    (List.map (text "rev") (ops_of page)) ;
  check bool "no cursor" true (member "cursor" page = `Null) ;
  let commit = member "commit" page in
  check string "commit"
    (Json.to_string
       (Lexicons.Com.Atproto.Space.Defs.commit_to_yojson
          { ver= 1
          ; repo= did
          ; space= lobby
          ; rev= third.rev
          ; data= Lthash.digest third.hash } ) )
    (Json.to_string commit) ;
  let%lwt latest = succeed db "getLatestCommit" (in_repo lobby []) in
  check string "the same as the latest" (Json.to_string commit)
    (Json.to_string (member "commit" latest)) ;
  (* the hash after each rev *)
  let hash = Lthash.create () in
  let element op cid =
    text "collection" op ^ "/" ^ text "rkey" op ^ "/" ^ cid
  in
  List.iteri
    (fun i op ->
      let change f name =
        match member name op with
        | `String cid ->
            f hash (element op cid)
        | _ ->
            ()
      in
      change Lthash.remove "prev" ;
      change Lthash.add "cid" ;
      List.iter
        (fun (index, (state : Store.repo)) ->
          if i = index then
            check bool "hash" true (Lthash.equal hash state.hash) )
        [(1, first); (2, second); (4, third)] )
    (ops_of page) ;
  (* parts of it *)
  let since rev = ("since", `String rev) in
  let drop n = List.filteri (fun i _ -> i >= n) in
  let%lwt () =
    Lwt_list.iter_s
      (fun (what, fields, expected) ->
        let%lwt page = get_ops ~fields db in
        check_ops what expected page ;
        check bool "the commit is always the latest" true
          (member "commit" page = commit) ;
        Lwt.return_unit )
      [ ("since the first", [since first.rev], drop 2 all)
      ; ("since the second", [since second.rev], drop 3 all)
      ; ("since the last", [since third.rev], [])
      ; ("since long ago", [since "2222222222222"], all)
      ; ("since later on", [since "7zzzzzzzzzzzz"], [])
      ; ("with values", [("excludeValues", `Bool false)], all)
      ; ( "without values"
        , [("excludeValues", `Bool true); since second.rev]
        , ["com.example.post/b - prev -"; "com.example.like/c cid - -"] ) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun fields ->
        Lwt_list.iter_s
          (fun limit ->
            let fields = ("limit", `Int limit) :: fields in
            let%lwt pages =
              all_pages db "listRepoOps" ~items:"ops"
                ~fields:(in_repo lobby fields)
            in
            let expected = if List.length fields = 1 then all else drop 2 all in
            check (list string) "all pages" expected
              (List.map describe_op (List.concat pages)) ;
            check int "how many"
              (max 1 ((List.length expected + limit - 1) / limit))
              (List.length pages) ;
            Lwt.return_unit )
          [1; 2; 3; 4; 5; 6; 1000] )
      [[]; [since first.rev]]
  in
  (* a cursor always goes on from where it was, also once there's more *)
  let%lwt page = get_ops ~fields:[("limit", `Int 4)] db in
  let cursor = ("cursor", member "cursor" page) in
  check string "cursor" (third.rev ^ "/0") (text "cursor" page) ;
  let%lwt () = batch db [create_ "com.example.post/d"] in
  let%lwt page = get_ops ~fields:[cursor] db in
  check_ops "the rest"
    ["com.example.like/c cid - hi"; "com.example.post/d cid - hi"]
    page ;
  let%lwt page = get_ops ~fields:[cursor; since "2222222222222"] db in
  check int "and an earlier since" 2 (List.length (ops_of page)) ;
  let%lwt page = get_ops ~fields:[cursor; since third.rev] db in
  check int "or a later one" 1 (List.length (ops_of page)) ;
  (* after clearing it, there's nothing left *)
  let%lwt _ = succeed db "clearRecords" (in_repo lobby []) in
  let%lwt cleared = get_state lobby in
  let%lwt page = get_ops db in
  check_ops "cleared" [] page ;
  check string "but there's a new rev" cleared.rev
    (text "rev" (member "commit" page)) ;
  check bool "is newer" true (cleared.rev > third.rev) ;
  check bool "is empty" true (Lthash.is_empty cleared.hash) ;
  let%lwt () = batch db [create_ "com.example.post/a"] in
  let%lwt page = get_ops db in
  check_ops "goes on" ["com.example.post/a cid - hi"] page ;
  (* invalid *)
  let invalid_cursor = (400, "InvalidCursor") in
  let%lwt () =
    Lwt_list.iter_s
      (fun (cursor, expected) ->
        refuse db "listRepoOps"
          (in_repo lobby [("cursor", `String cursor)])
          expected )
      (List.map
         (fun cursor -> (cursor, invalid_cursor))
         [ "a"
         ; "/"
         ; third.rev
         ; third.rev ^ "/"
         ; third.rev ^ "/-1"
         ; third.rev ^ "/01"
         ; third.rev ^ "/0x1"
         ; third.rev ^ "/1_0"
         ; third.rev ^ "/+1"
         ; third.rev ^ "/ 1"
         ; third.rev ^ "/1/1"
         ; third.rev ^ "/99999999999999999999"
         ; "/1"
         ; String.uppercase_ascii third.rev ^ "/1"
         ; "a'; DROP TABLE spaces; --/1"
         ; String.make 100_000 'a' ] )
  in
  Lwt_list.iter_s
    (fun field -> refuse db "listRepoOps" (in_repo lobby [field]) invalid)
    [ since ""
    ; since "a"
    ; since "0"
    ; since (third.rev ^ "a")
    ; ("limit", `Int 0)
    ; ("limit", `Int (-1))
    ; ("limit", `Int 1001)
    ; ("limit", `String "a")
    ; ("excludeValues", `String "x") ]

let test_large_ops db =
  let large n = String.make (n * 1024) 'x' in
  let path i = Printf.sprintf "com.example.post/%d" i in
  let sizes = [900; 900; 300; 900; 1; 1; 900; 900; 900] in
  let%lwt () =
    Lwt_list.iteri_s
      (fun i size -> batch db [create_ ~text:(large size) (path i)])
      sizes
  in
  let get fields =
    all_pages db "listRepoOps" ~items:"ops" ~fields:(in_repo lobby fields)
    >|= List.map List.length
  in
  let%lwt pages = get [] in
  check (list int) "pages of up to 2 MB" [2; 4; 2; 1] pages ;
  let%lwt pages = get [("limit", `Int 3)] in
  check (list int) "or fewer" [2; 3; 3; 1] pages ;
  let%lwt pages = get [("excludeValues", `Bool true)] in
  check (list int) "without values" [9] pages ;
  (* values that aren't there anymore don't count *)
  let%lwt () = batch db (List.init 4 (fun i -> delete_ (path i))) in
  let%lwt pages = get [] in
  check (list int) "after deleting some" [8; 5] pages ;
  Lwt.return_unit

(* archives *)

let sync_port =
  let socket = Unix.socket PF_INET SOCK_STREAM 0 in
  Unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0)) ;
  let port =
    match Unix.getsockname socket with ADDR_INET (_, port) -> port | _ -> 0
  in
  Unix.close socket ; port

type connection = {socket: Lwt_unix.file_descr; input: Lwt_io.input_channel}

(* only this much of a response is on its way to a client that isn't reading *)
let receive_buffer = 32 * 1024

let connect_to_server ?(small = false) () =
  let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
  if small then Lwt_unix.setsockopt_int socket SO_RCVBUF receive_buffer ;
  let%lwt () =
    Lwt_unix.connect socket (ADDR_INET (Unix.inet_addr_loopback, sync_port))
  in
  let input =
    Lwt_io.of_fd ~mode:Lwt_io.input ~close:(fun () -> Lwt.return_unit) socket
  in
  Lwt.return {socket; input}

let send_request {socket; _} headers fields =
  let target =
    Uri.make ~path:"/xrpc/com.atproto.space.getRepo"
      ~query:(List.map (fun (k, v) -> (k, [v])) (query_of fields))
      ()
    |> Uri.to_string
  in
  let request =
    Printf.sprintf "GET %s HTTP/1.1\r\nHost: localhost\r\n%s\r\n" target
      (String.concat ""
         (List.map (fun (k, v) -> Printf.sprintf "%s: %s\r\n" k v) headers) )
  in
  Lwt_unix.write_string socket request 0 (String.length request) >|= ignore

let read_head {input; _} =
  let line () = Lwt_io.read_line input in
  let%lwt status = line () in
  let rec headers acc =
    match%lwt line () with
    | "" ->
        Lwt.return acc
    | line ->
        let i = String.index line ':' in
        headers
          ( ( String.lowercase_ascii (String.sub line 0 i)
            , String.trim (String.sub line (i + 1) (String.length line - i - 1))
            )
          :: acc )
  in
  let%lwt headers = headers [] in
  Lwt.return
    (int_of_string (List.nth (String.split_on_char ' ' status) 1), headers)

(* whatever comes until the end of the response, or the connection *)
let read_body {input; _} headers =
  match List.assoc_opt "content-length" headers with
  | Some length ->
      let body = Bytes.create (int_of_string length) in
      let%lwt () = Lwt_io.read_into_exactly input body 0 (Bytes.length body) in
      Lwt.return (Bytes.to_string body)
  | None ->
      let body = Buffer.create 65536 in
      let rec go () =
        let%lwt size = Lwt_io.read_line input in
        let size = int_of_string ("0x" ^ size) in
        let chunk = Bytes.create size in
        let%lwt () = Lwt_io.read_into_exactly input chunk 0 size in
        let%lwt _ = Lwt_io.read_line input in
        Buffer.add_bytes body chunk ;
        if size > 0 then go () else Lwt.return_unit
      in
      let%lwt () = go () in
      Lwt.return (Buffer.contents body)

let close {socket; _} = Lwt_unix.close socket

let start_server () =
  Lwt.async (fun () ->
      Util.Http.serve ~interface:"127.0.0.1" ~port:sync_port (fun req ->
          Api.Space_.GetRepo.handler {req; db= Option.get !Data_store.pool} ) ) ;
  Lwt_main.run
    (let rec wait () =
       try%lwt Lwt.bind (connect_to_server ()) close
       with Unix.Unix_error (ECONNREFUSED, _, _) ->
         let%lwt () = Lwt_unix.sleep 0.01 in
         wait ()
     in
     wait () )

let my_headers () = auth_headers me ~method_:`GET ~target:""

let download ?(headers = []) ?repo space =
  let%lwt connection = connect_to_server () in
  let%lwt () =
    send_request connection
      (if headers = [] then my_headers () else headers)
      (in_repo ?repo space [])
  in
  let%lwt status, headers = read_head connection in
  let%lwt body = read_body connection headers in
  let%lwt () = close connection in
  Lwt.return (status, headers, body)

(* the metadata of an archive and its records, which have to match *)
let check_archive ?(repo = did) ?expected space body =
  let stream = Lwt_seq.return (Bytes.of_string body) in
  let%lwt meta, pairs = Star.read stream in
  let%lwt pairs = Lwt_seq.to_list pairs in
  let paths = List.map (fun ({key; _} : Star.pair) -> key) pairs in
  check bool "in order" true (List.sort_uniq String.compare paths = paths) ;
  let hash = Lthash.create () in
  let%lwt () =
    Lwt_list.iteri_s
      (fun i ({key; value} : Star.pair) ->
        Lthash.add hash (key ^ "/" ^ Cid.to_string (Cid.create Dcbor value)) ;
        (* it takes a while, and the server needs this thread too *)
        if i mod 20 = 0 then Lwt.pause () else Lwt.return_unit )
      pairs
  in
  let get name = Dag_cbor.String_map.find name meta in
  let rev = match get "rev" with `String rev -> rev | _ -> fail "no rev" in
  check bool "metadata" true
    ( Dag_cbor.String_map.bindings meta
    = List.sort compare
        [ ("$type", `String "atproto-space-repo")
        ; ("ver", `Integer 1L)
        ; ("repo", `String repo)
        ; ("space", `String space)
        ; ("rev", `String rev)
        ; ("data", `Bytes (Lthash.digest hash)) ] ) ;
  Option.iter
    (fun (state : Store.repo) -> check string "rev" state.rev rev)
    expected ;
  Lwt.return (rev, pairs)

let test_small_archives db =
  let%lwt space = create_space db "own" in
  let%lwt () = refuse db "getRepo" (in_repo space []) (400, "RepoNotFound") in
  (* a repo without any records *)
  let%lwt () = put db space "com.example.post/a" >|= ignore in
  let%lwt _ = succeed db "deleteRecord" (at space "com.example.post/a" []) in
  let%lwt expected = get_state space in
  let%lwt status, headers, body = download space in
  check int "status" 200 status ;
  check (option string) "type" (Some "application/vnd.dasl.star")
    (List.assoc_opt "content-type" headers) ;
  check (option string) "not for caches" (Some "private")
    (List.assoc_opt "cache-control" headers) ;
  let%lwt _, pairs = check_archive space ~expected body in
  check int "is empty" 0 (List.length pairs) ;
  (* their order isn't that of their collections *)
  let paths =
    [ "com.example.post/a"
    ; "com.example.post/A"
    ; "com.example.post/~"
    ; "com.example.post/a.b"
    ; "com.example.post/a-b"
    ; "com.example.post.more/a"
    ; "com.example.post-more.x/a"
    ; "com.example.posts/a" ]
  in
  let%lwt () = batch db ~space (List.map create_ paths) in
  let%lwt expected = get_state space in
  let%lwt _, _, body = download space in
  let%lwt _, pairs = check_archive space ~expected body in
  check (list string) "all of them"
    (List.sort String.compare paths)
    (List.map (fun ({key; _} : Star.pair) -> key) pairs) ;
  (* with a mac *)
  let%lwt header, _ = ask_for_mac db Commit () in
  let reader = get_credential ~signing_key:Env.jwt_key space in
  let%lwt status, headers, again =
    download space ~headers:(header :: sign reader)
  in
  check int "a reader's" 200 status ;
  check bool "is the same" true (again = body) ;
  List.iter
    (fun name -> check bool name true (List.mem_assoc name headers))
    ["atproto-space-commit"; "signature"; "signature-input"] ;
  let%lwt status, _, _ = download space ~headers:(sign reader) in
  check int "without a mac" 400 status ;
  Lwt.return_unit

let writes ?(collection = "com.example.post") ?(from = 0) count ~size =
  List.init count (fun i : Store.write ->
      let text = Printf.sprintf "%06d%s" i (String.make size 'x') in
      Create
        { collection
        ; rkey= Printf.sprintf "%06d" (from + i)
        ; value= Mist.Lex.String_map.singleton "text" (`String text) } )

let fill ?(space = lobby) writes =
  let%lwt store = User_store.connect did in
  Store.transact store (fun tx -> Store.apply_writes tx (parsed space) writes)
  >|= ignore

let open_files () = Array.length (Sys.readdir "/dev/fd")

let rec eventually ?(tries = 200) what f =
  if not (f ()) then
    if tries = 0 then fail (what ())
    else
      let%lwt () = Lwt_unix.sleep 0.05 in
      eventually ~tries:(tries - 1) what f
  else Lwt.return_unit

let being_read () =
  Hashtbl.fold (fun _ l n -> List.length l + n) Archive.being_read 0

(* sqlite keeps a file open for each reader, [readers] of them at most, until the
   account has other ones. it can also keep one for each of the two other connections,
   which are replaced sometimes *)
let nothing_left ?(readers = 1) ~files () =
  let%lwt () =
    eventually
      (fun () -> Printf.sprintf "%d are still being read" (being_read ()))
      (fun () -> being_read () = 0)
  in
  let files = files + readers + 2 in
  eventually
    (fun () -> Printf.sprintf "%d files instead of %d" (open_files ()) files)
    (fun () -> open_files () <= files)

let test_page_limits db =
  let check_download count =
    let%lwt expected = get_state lobby in
    let%lwt status, headers, body = download lobby in
    check int "status" 200 status ;
    let%lwt _, pairs = check_archive lobby ~expected body in
    check int "records" count (List.length pairs) ;
    Lwt.return (List.mem_assoc "content-length" headers)
  in
  let%lwt () = fill (writes 999 ~size:10) in
  let%lwt small = check_download 999 in
  check bool "in one piece" true small ;
  let%lwt () = fill (writes 1 ~from:999 ~size:10) in
  let%lwt _ = check_download 1000 in
  (* the second page starts right after the last path of the first *)
  let%lwt () = batch db [create_ "com.example.post/000999-"] in
  let%lwt small = check_download 1001 in
  check bool "in pieces" false small ;
  let%lwt () = fill (writes 1000 ~from:1001 ~size:10) in
  let%lwt _ = check_download 2001 in
  (* also with records that hardly fit on a page *)
  let%lwt () =
    fill
      ~space:(uri ~authority:forum "large")
      (writes 3 ~size:((1024 * 1024) - 100))
  in
  let space = uri ~authority:forum "large" in
  let%lwt expected = get_state space in
  let%lwt _, _, body = download space in
  let%lwt _, pairs = check_archive space ~expected body in
  check int "large ones" 3 (List.length pairs) ;
  Lwt.return_unit

(* starts a download but only reads the beginning *)
let start_download ?(space = lobby) () =
  let%lwt connection = connect_to_server ~small:true () in
  let%lwt () = send_request connection (my_headers ()) (in_repo space []) in
  let%lwt status, headers = read_head connection in
  Lwt.return (connection, status, headers)

let large = 24

let test_snapshots db =
  let files = open_files () in
  let%lwt () = fill (writes large ~size:900_000) in
  let%lwt before = get_state lobby in
  let%lwt connection, status, headers = start_download () in
  check int "status" 200 status ;
  (* the repo changes completely *)
  let%lwt () = put db lobby "com.example.post/z" >|= ignore in
  let%lwt () =
    batch db
      (List.init large (fun i ->
           delete_ (Printf.sprintf "com.example.post/%06d" i) ) )
  in
  let%lwt after = get_state lobby in
  check bool "has changed" true (before.rev <> after.rev) ;
  let%lwt body = read_body connection headers in
  let%lwt _, pairs = check_archive lobby ~expected:before body in
  check int "as it was" large (List.length pairs) ;
  let%lwt () = close connection in
  let%lwt _, _, body = download lobby in
  let%lwt _, pairs = check_archive lobby ~expected:after body in
  check int "as it is" 1 (List.length pairs) ;
  let%lwt () = nothing_left ~files () in
  (* the account is deleted meanwhile *)
  let%lwt () = fill (writes large ~from:100 ~size:900_000) in
  let%lwt expected = get_state lobby in
  let%lwt connection, status, headers = start_download () in
  check int "status" 200 status ;
  let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
  let%lwt body = read_body connection headers in
  let%lwt _ = check_archive lobby ~expected body in
  let%lwt () = close connection in
  let%lwt () = nothing_left ~files () in
  let%lwt status, _, _ = download lobby in
  check bool "is gone" true (status >= 400) ;
  check bool "stays gone" false
    (Sys.file_exists (Util.Constants.user_db_filepath did)) ;
  Lwt.return_unit

let test_reader_limits db =
  let space i = uri ~authority:forum (Printf.sprintf "large-%d" i) in
  let spaces = List.init 4 space in
  let%lwt () =
    Lwt_list.iter_s (fun space -> fill ~space (writes 12 ~size:900_000)) spaces
  in
  let files = open_files () in
  let start n space =
    Lwt_list.map_s (fun _ -> start_download ~space ()) (List.init n Fun.id)
  in
  let check_statuses what expected =
    List.iter2
      (fun expected (_, status, _) -> check int what expected status)
      expected
  in
  let allowed = Fun.const 200 and refused = Fun.const 429 in
  let round () =
    let%lwt first = start 12 (space 0) in
    check_statuses "of one space"
      (List.init 10 allowed @ List.init 2 refused)
      first ;
    let _, _, headers = List.nth first 10 in
    check bool "when to come back" true
      (List.mem_assoc "ratelimit-reset" headers) ;
    (* everything else goes on *)
    let%lwt _ = put db (space 0) "com.example.post/z" in
    let%lwt _ = succeed db "getLatestCommit" (in_repo (space 0) []) in
    let%lwt second = start 11 (space 1) in
    check_statuses "of another" (List.init 10 allowed @ [429]) second ;
    let%lwt third = start 10 (space 2) in
    check_statuses "of a third" (List.init 10 allowed) third ;
    let%lwt fourth = start 1 (space 3) in
    check_statuses "of any other" [429] fourth ;
    (* once one leaves, there's room *)
    let connection, _, _ = List.hd first in
    let%lwt () = close connection in
    let%lwt () =
      eventually
        (fun () -> Printf.sprintf "%d are being read" (being_read ()))
        (fun () -> being_read () = 29)
    in
    let%lwt fifth = start 2 (space 3) in
    check_statuses "one more" [200; 429] fifth ;
    Lwt_list.iter_s
      (fun (connection, _, _) -> close connection)
      (List.tl first @ List.concat [second; third; fourth; fifth])
  in
  let%lwt () = round () in
  let%lwt () = nothing_left ~readers:30 ~files () in
  let%lwt () = round () in
  nothing_left ~readers:30 ~files ()

let wal_size () =
  match Unix.stat (Util.Constants.user_db_filepath did ^ "-wal") with
  | {st_size; _} ->
      st_size
  | exception Unix.Unix_error _ ->
      0

let with_ref ref value f =
  let before = !ref in
  ref := value ;
  Lwt.finalize f (fun () ->
      ref := before ;
      Lwt.return_unit )

let test_wal_limit _ =
  let files = open_files () in
  with_ref Archive.max_wal_size 40_000_000 (fun () ->
      let%lwt () = fill (writes large ~size:900_000) in
      let%lwt connection, status, _ = start_download () in
      check int "the first" 200 status ;
      let more i = fill (writes 24 ~from:(1000 * i) ~size:900_000) in
      let%lwt () = more 1 in
      let%lwt second, status, _ = start_download () in
      check int "before it's too large" 200 status ;
      let%lwt () = more 2 in
      let%lwt () = more 3 in
      check bool "has grown" true (wal_size () > 40_000_000) ;
      let%lwt third, status, _ = start_download () in
      check int "too large" 429 status ;
      let%lwt () = Lwt_list.iter_s close [connection; second; third] in
      let%lwt () =
        eventually
          (fun () -> Printf.sprintf "the wal still has %d bytes" (wal_size ()))
          (fun () -> wal_size () < 1_000_000)
      in
      let%lwt () = nothing_left ~readers:2 ~files () in
      let%lwt expected = get_state lobby in
      let%lwt status, _, body = download lobby in
      check int "again" 200 status ;
      let%lwt _, pairs = check_archive lobby ~expected body in
      check int "all of it" 96 (List.length pairs) ;
      Lwt.return_unit )

(* it stops sending, and what the reader got is recognizably not all of it *)
let test_slow_readers _ =
  let%lwt () = fill (writes large ~size:900_000) in
  let files = open_files () in
  let check_cut_off what =
    let%lwt connection, status, headers = start_download () in
    check int "status" 200 status ;
    let%lwt () =
      eventually
        (fun () -> "it's still being sent")
        (fun () -> being_read () = 0)
    in
    let%lwt body =
      try%lwt read_body connection headers with End_of_file -> Lwt.return ""
    in
    let%lwt () =
      match%lwt check_archive lobby body with
      | _ ->
          fail (what ^ ": looks complete")
      | exception Star.Parse_error _ ->
          Lwt.return_unit
    in
    let%lwt () = close connection in
    nothing_left ~files ()
  in
  let%lwt () =
    with_ref Api.Space_.GetRepo.max_stall 0.3 (fun () ->
        check_cut_off "one that doesn't read" )
  in
  with_ref Api.Space_.GetRepo.max_duration 0. (fun () ->
      check_cut_off "one that takes too long" )

(* writes between everything that's read, by many readers *)
let test_busy db =
  let%lwt () = fill (writes 1200 ~size:1000) in
  let files = open_files () in
  let states = Hashtbl.create 100 in
  let remember () =
    let%lwt state = get_state lobby in
    Hashtbl.replace states state.rev () ;
    Lwt.return_unit
  in
  let%lwt () = remember () in
  let rec write i =
    let path n = Printf.sprintf "com.example.post/%06d" n in
    let%lwt () =
      batch db
        [ update_ ~text:(string_of_int i) (path i)
        ; delete_ (path (1199 - i))
        ; create_ (Printf.sprintf "com.example.like/%d" i) ]
    in
    let%lwt () = remember () in
    if i = 40 then Lwt.return_unit else write (i + 1)
  in
  let writer = write 0 in
  let revs = Hashtbl.create 100 in
  let rec read () =
    let%lwt status, _, body = download lobby in
    check int "status" 200 status ;
    let%lwt rev, _ = check_archive lobby body in
    let%lwt () =
      eventually
        (fun () -> "a rev that it never had")
        (fun () -> Hashtbl.mem states rev)
    in
    Hashtbl.replace revs rev () ;
    if Lwt.is_sleeping writer then read () else Lwt.return_unit
  in
  let%lwt () = Lwt_list.iter_p read (List.init 3 ignore) in
  let%lwt () = writer in
  check bool "it changed in between" true (Hashtbl.length revs > 3) ;
  nothing_left ~readers:3 ~files ()

let () =
  Dream.initialize_log ~enable:false () ;
  start_server () ;
  let test name f = test_case name `Quick (with_db f) in
  run "space sync"
    [ ( "tokens"
      , [ test "delegation tokens" test_delegation
        ; test "credentials" test_authorize
        ; test "refusals" test_authorize_refusals
        ; test "changes meanwhile" test_authorize_races
        ; test "rate limit" test_authorize_limit
        ; test "forgetting old ones" test_forgetting ] )
    ; ( "reading"
      , [ test "access" test_access
        ; test "blobs" test_blobs
        ; test "revoked credentials" test_revocation
        ; test "macs" test_macs
        ; test_case "exposed headers" `Quick test_exposed_headers ] )
    ; ("log", [test "operations" test_ops; test "large values" test_large_ops])
    ; ( "archives"
      , [ test "small" test_small_archives
        ; test "pages" test_page_limits
        ; test "changes meanwhile" test_snapshots
        ; test "readers at once" test_reader_limits
        ; test "wal size" test_wal_limit
        ; test "slow readers" test_slow_readers
        ; test "many at once" test_busy ] ) ]
