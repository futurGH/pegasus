open Alcotest
open Pegasus
open Lwt.Infix
open Space_requests
module Mac = Space.Mac
module Token = Space.Token
module Archive = Space.Archive

let with_db f =
  with_db (fun db ->
      publish_key forum (k256 forum_key) ;
      publish_key reader_did (k256 reader_key) ;
      publish_key did Env.jwt_key ;
      publish_key other_did Env.jwt_key ;
      Hashtbl.reset Rate_limiter.Route.limiters ;
      Hashtbl.reset Auth.Verifiers.space_credentials.buckets ;
      f db )

(* a space that belongs to someone on another server *)
let lobby = uri ~authority:forum "lobby"

(* reading with a credential *)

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
    | Some profile ->
        Lwt.return [accept_signature profile (did_key (new_key ()))]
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

let my_headers () = auth_headers me ~method_:`GET ~target:""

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
      fields (401, "InvalidToken")
  in
  let%lwt () = refuse db "getDelegationToken" [] invalid in
  Lwt_list.iter_s
    (fun space ->
      refuse db "getDelegationToken" [("space", `String space)] invalid )
    [""; "at://" ^ did; lobby ^ "/"; lobby ^ "/" ^ did ^ "/com.example.post/a"]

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
  (* an app that can't be reached *)
  let notify =
    ( "notify"
    , `Assoc
        [("endpoint", `String "https://app.invalid"); ("token", `String "a")] )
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

(* anyone can send tokens that look as if they're from any did *)
let test_lookups _ =
  let module Did = Id_resolver.Did in
  let issuer = "did:web:issuer.invalid" in
  publish_key issuer Env.jwt_key ;
  let first = Option.get (Ttl_cache.String_cache.get Did.cache issuer) in
  let second = {first with also_known_as= Some ["at://b.invalid"]} in
  let third = {first with also_known_as= Some ["at://c.invalid"]} in
  let start_over () =
    Did.forget issuer ;
    check bool "forgotten" true
      ( Ttl_cache.String_cache.get Did.cache issuer = None
      && Ttl_cache.String_cache.get Did.lookups.settled issuer = None )
  in
  start_over () ;
  let lookups = ref 0 in
  let result = ref (Ok first) in
  let look_up did =
    check string "did" issuer did ;
    incr lookups ;
    let result = !result in
    let%lwt () = Lwt_unix.sleep 0.05 in
    Lwt.return result
  in
  let resolve ?skip_cache () = Did.resolve_issuer ?skip_cache ~look_up issuer in
  let expect what ?skip_cache count expected =
    let%lwt found = resolve ?skip_cache () in
    check bool what true (found = expected) ;
    check int (what ^ ": lookups") count !lookups ;
    Lwt.return_unit
  in
  (* one is enough for all of them, and it goes on without those who gave up *)
  let impatient = resolve () in
  let all = List.init 50 (fun i -> resolve ~skip_cache:(i mod 2 = 0) ()) in
  Lwt.cancel impatient ;
  let%lwt found = Lwt.all all in
  check bool "the same" true (List.for_all (( = ) (Ok first)) found) ;
  check int "one lookup" 1 !lookups ;
  check int "nothing is left" 0 (Hashtbl.length Did.lookups.running) ;
  (* a new key counts at once, but it's not looked up again right away *)
  result := Ok second ;
  let%lwt () = expect "cached" 1 (Ok first) in
  let lifetime did =
    Option.get (Ttl_cache.String_cache.ttl_remaining_ms Did.lookups.settled did)
  in
  let%lwt () = expect "just looked up" ~skip_cache:true 1 (Ok first) in
  check bool "for a moment" true (lifetime issuer <= 1000) ;
  Ttl_cache.String_cache.remove Did.lookups.settled issuer ;
  let%lwt () = expect "changed" ~skip_cache:true 2 (Ok second) in
  result := Ok third ;
  let%lwt () = expect "too early" ~skip_cache:true 2 (Ok second) in
  (* what was found meanwhile in some other way is never older *)
  Ttl_cache.String_cache.set Did.cache issuer third ;
  let%lwt () = expect "found elsewhere" ~skip_cache:true 2 (Ok third) in
  check bool "for a while" true (lifetime issuer > 25_000) ;
  Ttl_cache.String_cache.remove Did.lookups.settled issuer ;
  result := Ok first ;
  let%lwt () = expect "later" ~skip_cache:true 3 (Ok first) in
  (* failures *)
  start_over () ;
  result := Error "down" ;
  let%lwt () = expect "failed" 4 (Error "down") in
  let%lwt () = expect "not again" 4 (Error "down") in
  let%lwt () = expect "nor when asked to" ~skip_cache:true 4 (Error "down") in
  check bool "for a few seconds" true (lifetime issuer <= 5000) ;
  Ttl_cache.String_cache.set Did.cache issuer first ;
  let%lwt () = expect "what's known still counts" 4 (Ok first) in
  let%lwt () = expect "unless it's skipped" ~skip_cache:true 4 (Error "down") in
  Ttl_cache.String_cache.remove Did.lookups.settled issuer ;
  result := Ok second ;
  let%lwt () = expect "works again" ~skip_cache:true 5 (Ok second) in
  (* a change while it's looked up. who asked before gets what was there before, but
     that isn't kept, even if it's the last to arrive *)
  start_over () ;
  let answer, answered = Lwt.wait () in
  let ask what =
    let result =
      Lwt.choose
        [ Did.resolve_issuer issuer ~look_up:(fun _ -> answer)
        ; (Lwt_unix.sleep 5. >|= fun () -> Error "no answer") ]
    in
    check bool (what ^ ": running") true (Lwt.is_sleeping result) ;
    result
  in
  let before = ask "before" in
  Did.forget issuer ;
  result := Ok third ;
  let%lwt () = expect "changed meanwhile" 6 (Ok third) in
  Did.forget issuer ;
  let after = resolve () in
  Lwt.wakeup_later answered (Ok first) ;
  let%lwt found = before in
  check bool "what was asked for" true (found = Ok first) ;
  check bool "isn't kept" true
    (Ttl_cache.String_cache.get Did.cache issuer = None) ;
  check int "the other one goes on" 1 (Hashtbl.length Did.lookups.running) ;
  let%lwt () = expect "that one counts" 7 (Ok third) in
  let%lwt found = after in
  check bool "for everyone" true (found = Ok third) ;
  let%lwt () = expect "and is kept" 7 (Ok third) in
  check int "nothing is left behind" 0 (Hashtbl.length Did.lookups.running) ;
  let failing, failed = Lwt.wait () in
  start_over () ;
  let before = Did.resolve_issuer issuer ~look_up:(fun _ -> failing) in
  Did.forget issuer ;
  Lwt.wakeup_later failed (Error "gone") ;
  let%lwt found = before in
  check bool "a failure" true (found = Error "gone") ;
  let%lwt () = expect "isn't kept either" 8 (Ok third) in
  start_over () ; Lwt.return_unit

(* also for credentials that are wrong *)
let test_credential_limit db =
  let%lwt () = put db lobby "com.example.post/a" >|= ignore in
  let reader = get_credential lobby in
  let get ?(auth = sign reader) address =
    request db "listBlobs"
      ~auth:(Headers (("X-Forwarded-For", address) :: auth))
      ~query:(query_of (in_repo lobby []))
  in
  let status response = Dream.status_to_int (Dream.status response) in
  let address = "192.0.2.1" in
  let%lwt first = get address in
  check int "the first" 200 (status first) ;
  let%lwt garbage =
    get address ~auth:[("Authorization", Token.scheme ^ " a")]
  in
  check int "garbage" 401 (status garbage) ;
  let limiter = Auth.Verifiers.space_credentials in
  check int "how many" 3000 limiter.max_points ;
  ( match Rate_limiter.consume limiter ~key:address ~points:2998 with
  | Ok {remaining_points= 0; _} ->
      ()
  | _ ->
      fail "both have to count" ) ;
  let%lwt refused = get address in
  check int "enough" 429 (status refused) ;
  let wait = Dream.header refused "Retry-After" |> Option.map int_of_string in
  check bool "when to come back" true
    (match wait with Some s -> s > 290 && s <= 300 | None -> false) ;
  let%lwt other = get "192.0.2.2" in
  check int "from elsewhere" 200 (status other) ;
  let%lwt own = get address ~auth:(my_headers ()) in
  check int "the account itself" 200 (status own) ;
  Lwt.return_unit

let test_retry_after () =
  List.iter
    (fun (ms, expected) ->
      let response =
        Lwt_main.run
          (Xrpc.rate_limit_response
             { limit= 1
             ; duration_ms= 1000
             ; remaining_points= 0
             ; ms_before_next= ms
             ; consumed_points= 1 } )
      in
      check (option string) (string_of_int ms) (Some expected)
        (Dream.header response "Retry-After") )
    [ (0, "1")
    ; (1, "1")
    ; (1000, "1")
    ; (1001, "2")
    ; (59_999, "60")
    ; (60_000, "60") ]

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
      [ ("Authorization", "", refused "InvalidToken")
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
      (fun (name, fields) -> refuse ~auth db name fields (401, "InvalidToken"))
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
  (* but not for something that isn't there *)
  let own = auth_headers me ~method_:`GET ~target:"" in
  let empty = uri ~authority:forum "empty" in
  let not_asked what ~auth ~headers name fields expected =
    let%lwt found = get ~auth name fields headers >>= error_of in
    check result (name ^ " " ^ what) expected found ;
    Lwt.return_unit
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields, profile) ->
        let in_empty = List.assoc name (reads empty) in
        let missing =
          if name = "getRecord" then (400, "RecordNotFound")
          else (400, "RepoNotFound")
        in
        let headers = [accept_signature profile share] in
        let%lwt () =
          not_asked "in an empty space" name in_empty missing ~headers
            ~auth:(sign (get_credential empty))
        in
        let%lwt () =
          not_asked "in their empty space" name in_empty missing ~headers
            ~auth:own
        in
        let%lwt () =
          not_asked "of someone else" name
            (List.assoc name (reads ~repo:other_did lobby))
            (400, "RepoNotFound") ~headers ~auth:own
        in
        Lwt_list.iter_s
          (fun headers ->
            not_asked "with a bad request" name fields (400, "InvalidSpaceMac")
              ~headers ~auth:(sign reader) )
          [[]; [accept_signature profile "garbage"]] )
      methods
  in
  let%lwt () =
    not_asked "without the record" "getRecord"
      (at lobby "com.example.post/b" [])
      (400, "RecordNotFound") ~auth:(sign reader)
      ~headers:[accept_signature Record share]
  in
  let%lwt () = Lwt_unix.sleep 0.1 in
  let%lwt state = get_kem_request db in
  check bool "nobody asked for a key" true (state = None) ;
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

(* what's counted for a page is what fits on it *)
let test_random_pages _ =
  let%lwt () =
    Lwt_list.iter_s
      (fun batch ->
        List.init 4 (fun i ->
            writes 1 ~from:((batch * 4) + i) ~size:(Random.int 60) )
        |> List.concat |> fill )
      (List.init 10 Fun.id)
  in
  let%lwt store = User_store.connect did in
  let space = parsed lobby in
  let size data = Option.fold data ~none:0 ~some:Bytes.length in
  let expected ~limit ~max_size sizes =
    let rec go count total = function
      | size :: rest
        when count < limit && (count = 0 || total + size <= max_size) ->
          go (count + 1) (total + size) rest
      | rest ->
          (count, rest = [])
    in
    go 0 0 sizes
  in
  Store.read store (fun conn ->
      Lwt_list.iter_s
        (fun _ ->
          let limit = 1 + Random.int 45 in
          let max_size = Random.int 4000 in
          let reverse = Random.bool () in
          let i = Random.int 42 - 1 in
          let cursor =
            if i < 0 then None
            else Some (Printf.sprintf "com.example.post/%06d" i)
          in
          let%lwt all =
            Store.list_records ?cursor ~reverse conn space ~limit:1000
          in
          let%lwt page, is_last =
            Store.list_records_that_fit ?cursor ~reverse conn space ~limit
              ~max_size
          in
          let paths = List.map (fun (r : Store.record) -> r.path) in
          let count, was_last =
            expected ~limit ~max_size
              (List.map (fun (r : Store.record) -> size r.data) all)
          in
          let what =
            Printf.sprintf "limit %d, %d bytes, %s%s" limit max_size
              (Option.value cursor ~default:"start")
              (if reverse then ", reverse" else "")
          in
          check (list string) what
            (paths (List.filteri (fun i _ -> i < count) all))
            (paths page) ;
          check bool (what ^ ": is last") was_last is_last ;
          (* the log has them in the same order *)
          let%lwt all_ops = Store.list_ops conn space ~limit:1000 in
          let after =
            if i < 0 || i >= List.length all_ops then None
            else
              let op : Store.op = List.nth all_ops i in
              Some (op.rev, op.idx)
          in
          let%lwt all = Store.list_ops ?after conn space ~limit:1000 in
          let%lwt page, is_last =
            Store.list_ops_that_fit ?after conn space ~limit ~max_size
          in
          let paths = List.map (fun (op : Store.op) -> op.path) in
          let count, was_last =
            expected ~limit ~max_size
              (List.map (fun (op : Store.op) -> size op.data) all)
          in
          check (list string) ("ops: " ^ what)
            (paths (List.filteri (fun i _ -> i < count) all))
            (paths page) ;
          check bool ("ops: " ^ what ^ ": is last") was_last is_last ;
          Lwt.return_unit )
        (List.init 300 Fun.id) )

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

(* whatever comes until the end of the response, or the connection. with [pause], it
   waits once it has that much *)
let read_body ?pause {input; _} headers =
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
        let%lwt () =
          match pause with
          | Some (size, resumed) when Buffer.length body > size ->
              resumed
          | _ ->
              Lwt.return_unit
        in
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

let open_files () = Array.length (Sys.readdir "/dev/fd")

let rec eventually ?(tries = 200) what f =
  if not (f ()) then
    if tries = 0 then fail (what ())
    else
      let%lwt () = Lwt_unix.sleep 0.05 in
      eventually ~tries:(tries - 1) what f
  else Lwt.return_unit

let being_read () =
  Hashtbl.fold (fun _ l n -> List.length l + n) Archive.readers 0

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

(* starts a download but only reads the beginning. that's the account's own, or that of
   someone at [address], or of whoever sends [headers] *)
let start_download ?address ?headers ?(space = lobby) () =
  let%lwt headers =
    match (headers, address) with
    | Some headers, _ ->
        Lwt.return headers
    | None, None ->
        Lwt.return (my_headers ())
    | None, Some address ->
        let%lwt mac, _ = ask_for_mac (Option.get !Data_store.pool) Commit () in
        Lwt.return
          (("X-Forwarded-For", address) :: mac :: sign (get_credential space))
  in
  let%lwt connection = connect_to_server ~small:true () in
  let%lwt () = send_request connection headers (in_repo space []) in
  let%lwt status, headers = read_head connection in
  Lwt.return (connection, status, headers)

(* the response ends in the middle, so the reader can tell *)
let check_cut_off what (connection, status, headers) =
  check int what 200 status ;
  let%lwt () =
    match%lwt read_body connection headers with
    | _ ->
        fail (what ^ ": looks complete")
    | exception (End_of_file | Unix.Unix_error (ECONNRESET, _, _)) ->
        Lwt.return_unit
  in
  close connection

let check_complete ?(space = lobby) what count (connection, status, headers) =
  check int what 200 status ;
  let%lwt body = read_body connection headers in
  let%lwt _, pairs = check_archive space body in
  check int what count (List.length pairs) ;
  close connection

let with_ref ref value f =
  let before = !ref in
  ref := value ;
  Lwt.finalize f (fun () ->
      ref := before ;
      Lwt.return_unit )

(* larger than what's on its way to a reader that doesn't read *)
let large = 24

let test_snapshots _ =
  let files = open_files () in
  let%lwt () = fill (writes large ~size:900_000) in
  let%lwt before = get_state lobby in
  let%lwt connection, status, headers = start_download () in
  check int "status" 200 status ;
  (* the repo changes completely *)
  let%lwt () = fill (writes 1 ~from:1000 ~size:10) in
  let%lwt store = User_store.connect did in
  let%lwt _ =
    Store.transact store (fun tx ->
        Store.apply_writes tx (parsed lobby)
          (List.init large (fun i : Store.write ->
               Delete
                 {collection= "com.example.post"; rkey= Printf.sprintf "%06d" i} )
          ) )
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
  nothing_left ~files ()

(* nobody else gets the rest after that *)
let test_inactive_accounts db =
  let files = open_files () in
  let%lwt () = fill (writes large ~size:900_000) in
  let start () =
    let%lwt own = start_download () in
    let%lwt other = start_download ~address:"192.0.2.1" () in
    Lwt.return [("their own", own); ("someone else's", other)]
  in
  let check_cut_off = List.map (fun (what, d) -> check_cut_off what d) in
  with_ref Archive.check_interval 0. (fun () ->
      let%lwt downloads = start () in
      let%lwt () = Data_store.deactivate_actor did db in
      (* the account itself may need it to move *)
      let own, others =
        List.partition (fun (what, _) -> what = "their own") downloads
      in
      let%lwt () = Lwt.join (check_cut_off others) in
      let%lwt () =
        Lwt_list.iter_s
          (fun (what, download) -> check_complete what large download)
          own
      in
      let%lwt () = nothing_left ~readers:2 ~files () in
      let%lwt () = Data_store.activate_actor did db in
      let%lwt downloads = start () in
      let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
      let%lwt () = Lwt.join (check_cut_off downloads) in
      let%lwt () = nothing_left ~readers:2 ~files () in
      let%lwt status, _, _ = download lobby in
      check bool "is gone" true (status >= 400) ;
      check bool "stays gone" false
        (Sys.file_exists (Util.Constants.user_db_filepath did)) ;
      Lwt.return_unit )

let test_reader_limits db =
  let space i = uri ~authority:forum (Printf.sprintf "large-%d" i) in
  let%lwt () =
    Lwt_list.iter_s
      (fun i -> fill ~space:(space i) (writes 12 ~size:900_000))
      [0; 1; 2; 3]
  in
  let files = open_files () in
  let address n = Printf.sprintf "192.0.2.%d" n in
  let start what ?from ?(count = 1) i expected =
    let%lwt downloads =
      Lwt_list.map_s
        (fun n ->
          let address = Option.map (fun from -> address (from + n)) from in
          start_download ?address ~space:(space i) () )
        (List.init count Fun.id)
    in
    List.iter
      (fun (_, status, headers) ->
        check int what expected status ;
        if status = 429 then (
          let time name = int_of_string (List.assoc name headers) in
          let wait = time "retry-after" in
          check bool "when to come back" true (wait >= 1 && wait <= 60) ;
          check bool "is the same" true
            ( abs
                ( time "ratelimit-reset" - wait
                - Float.to_int (Unix.gettimeofday ()) )
            <= 2 ) ) )
      downloads ;
    Lwt.return downloads
  in
  let round () =
    let%lwt three =
      Lwt_list.map_s
        (fun i -> start "from the same address" ~from:1 i 200)
        [0; 0; 1]
    in
    let%lwt refused =
      Lwt_list.map_s
        (fun i -> start "one more from there" ~from:1 i 429)
        [0; 1; 2]
    in
    let%lwt eight = start "from elsewhere" ~from:2 ~count:8 0 200 in
    let%lwt more = start "too many for the space" ~from:10 ~count:2 0 429 in
    let%lwt nine = start "of another" ~from:10 ~count:9 1 200 in
    let%lwt ten = start "of a third" ~from:20 ~count:10 2 200 in
    let%lwt last = start "of any other" ~from:30 3 429 in
    (* the account itself has its own *)
    let%lwt own = start "their own" ~count:10 0 200 in
    let%lwt own_more = start "too many of their own" 3 429 in
    (* everything else goes on *)
    let%lwt _ = put db (space 0) "com.example.post/z" in
    let%lwt _ = succeed db "getLatestCommit" (in_repo (space 0) []) in
    (* once one leaves, there's room *)
    let first, _, _ = List.hd eight in
    let%lwt () = close first in
    let%lwt () =
      eventually
        (fun () -> Printf.sprintf "%d are being read" (being_read ()))
        (fun () -> being_read () = 39)
    in
    let%lwt again = start "one more" ~from:30 3 200 in
    let%lwt last_again = start "but not two" ~from:31 3 429 in
    Lwt_list.iter_s
      (fun (connection, _, _) -> close connection)
      (List.concat
         ( three @ refused
         @ [ List.tl eight
           ; more
           ; nine
           ; ten
           ; last
           ; own
           ; own_more
           ; again
           ; last_again ] ) )
  in
  let%lwt () = round () in
  let%lwt () = nothing_left ~readers:40 ~files () in
  let%lwt () = round () in
  nothing_left ~readers:40 ~files ()

let sent did =
  List.map (fun (r : Archive.reader) -> r.sent) (Archive.readers_of did)

(* until nobody gets more, because they aren't reading *)
let rec wait_until_stalled () =
  let before = sent did in
  let%lwt () = Lwt_unix.sleep 0.2 in
  if sent did = before then Lwt.return_unit else wait_until_stalled ()

(* as if everyone had been slow for a while *)
let with_slow_readers f =
  with_ref Archive.min_time 0. (fun () ->
      with_ref Archive.min_speed Float.infinity f )

let test_making_room _ =
  let%lwt () = fill (writes large ~size:900_000) in
  let files = open_files () in
  let start address = start_download ~address () in
  let%lwt first = start "192.0.2.1" in
  let%lwt second = start "192.0.2.1" in
  let%lwt third = start "192.0.2.1" in
  (* one that isn't slow is never ended *)
  let refused what =
    let%lwt connection, status, _ = start "192.0.2.1" in
    check int what 429 status ; close connection
  in
  let%lwt () = refused "they're all new" in
  let%lwt () =
    with_ref Archive.min_time 0. (fun () ->
        with_ref Archive.min_speed 0. (fun () -> refused "they're all fast") )
  in
  let%lwt () =
    with_ref Archive.min_speed Float.infinity (fun () ->
        refused "they haven't had enough time" )
  in
  (* these two read more than the other one, and then wait *)
  let resumed, resume = Lwt.wait () in
  let read what (connection, status, headers) =
    let%lwt body = read_body ~pause:(8_000_000, resumed) connection headers in
    let%lwt _, pairs = check_archive lobby body in
    check (pair int int) what (200, large) (status, List.length pairs) ;
    close connection
  in
  let faster = Lwt.join [read "the first" first; read "the third" third] in
  let%lwt () =
    eventually
      (fun () -> "they aren't reading")
      (fun () ->
        List.length (List.filter (fun n -> n > 8_000_000) (sent did)) = 2 )
  in
  let%lwt fourth = with_slow_readers (fun () -> start "192.0.2.1") in
  let%lwt () = check_cut_off "the slowest one" second in
  Lwt.wakeup_later resume () ;
  let%lwt () = faster in
  let%lwt () = check_complete "the new one" large fourth in
  let%lwt () = nothing_left ~readers:4 ~files () in
  (* the account can only take the place of its own *)
  let%lwt other = start "192.0.2.1" in
  let%lwt own =
    Lwt_list.map_s (fun _ -> start_download ()) (List.init 10 Fun.id)
  in
  let%lwt eleventh = with_slow_readers (fun () -> start_download ()) in
  let left () =
    List.filter
      (fun (r : Archive.reader) -> r.address = None)
      (Archive.readers_of did)
    |> List.length
  in
  let%lwt () =
    eventually (fun () -> "still too many") (fun () -> left () = 10)
  in
  (* nor can others take the account's *)
  let%lwt others =
    with_slow_readers (fun () ->
        Lwt_list.map_s
          (fun n -> start (Printf.sprintf "192.0.2.%d" n))
          (List.init 10 (( + ) 2)) )
  in
  check int "all of its own are left" 10 (left ()) ;
  let%lwt () = check_cut_off "someone else's" other in
  let%lwt () = check_complete "another one's" large (List.hd others) in
  let%lwt () = check_complete "the newest one of its own" large eleventh in
  let%lwt () =
    Lwt_list.iter_s
      (fun (connection, _, _) -> close connection)
      (own @ List.tl others)
  in
  nothing_left ~readers:21 ~files ()

(* like when all of them are stuck right at the beginning *)
let test_equally_slow _ =
  let add address =
    let%lwt () = Lwt_unix.sleep 0.01 in
    Lwt.return
      (Archive.add_reader ~did ~address:(Some address)
         ~check_access:(fun () -> Lwt.return_unit)
         (parsed lobby) )
  in
  let addresses = ["192.0.2.1"; "192.0.2.1"; "192.0.2.1"] in
  let%lwt first = Lwt_list.map_s add addresses in
  let%lwt more = with_slow_readers (fun () -> Lwt_list.map_s add addresses) in
  check (list bool) "the oldest ones make room"
    [false; false; false; true; true; true]
    (List.map Archive.is_reading (first @ more)) ;
  let%lwt last = with_slow_readers (fun () -> add "192.0.2.1") in
  check (list bool) "one at a time" [false; true; true; true]
    (List.map Archive.is_reading (more @ [last])) ;
  List.iter Archive.remove_reader (last :: (first @ more)) ;
  check int "nothing is left" 0 (being_read ()) ;
  Lwt.return_unit

let wal_size () =
  match Unix.stat (Util.Constants.user_db_filepath did ^ "-wal") with
  | {st_size; _} ->
      st_size
  | exception Unix.Unix_error _ ->
      0

let test_wal_limit _ =
  let files = open_files () in
  let more =
    let n = ref 0 in
    fun () ->
      incr n ;
      fill (writes 24 ~from:(1000 * !n) ~size:900_000)
  in
  let status (_, status, _) = status in
  let close (connection, _, _) = close connection in
  let emptied () =
    eventually
      (fun () -> Printf.sprintf "the wal still has %d bytes" (wal_size ()))
      (fun () -> wal_size () < 1_000_000)
  in
  let start n = start_download ~address:(Printf.sprintf "192.0.2.%d" n) () in
  let grow () =
    let%lwt () = Lwt_list.iter_s more [(); ()] in
    check bool "has grown" true (wal_size () > 40_000_000) ;
    Lwt.return_unit
  in
  with_ref Archive.max_wal_size 40_000_000 (fun () ->
      let%lwt () = more () in
      let%lwt first = start 1 in
      let%lwt () = more () in
      let%lwt second = start 2 in
      check int "before it's too large" 200 (status second) ;
      let%lwt () = grow () in
      let%lwt third = start 3 in
      check int "too large" 429 (status third) ;
      let%lwt own = start_download () in
      check int "not for the account itself" 200 (status own) ;
      let%lwt () = wait_until_stalled () in
      (* also if the others are slow, since the account's own can't be ended *)
      let%lwt fourth = with_slow_readers (fun () -> start 4) in
      check int "still too large" 429 (status fourth) ;
      (* it's emptied when the last one leaves *)
      let%lwt () = Lwt_list.iter_s close [first; second; third; fourth; own] in
      let%lwt () = emptied () in
      let%lwt () = nothing_left ~readers:3 ~files () in
      (* or if all of them were slow *)
      let%lwt first = start 1 in
      let%lwt second = start 2 in
      let%lwt () = grow () in
      let%lwt next =
        with_slow_readers (fun () -> Lwt_list.map_p start [3; 4; 5])
      in
      check bool "has been emptied" true (wal_size () < 1_000_000) ;
      let%lwt () = check_cut_off "the first" first in
      let%lwt () = check_cut_off "the second" second in
      List.iter (fun d -> check int "all of them" 200 (status d)) next ;
      let%lwt () = check_complete "the next one" 144 (List.hd next) in
      let%lwt () = Lwt_list.iter_s close (List.tl next) in
      (* the account ends its own ones too *)
      let%lwt first = start 1 in
      let%lwt own = start_download () in
      let%lwt () = grow () in
      let%lwt next = with_slow_readers (fun () -> start_download ()) in
      check bool "has been emptied" true (wal_size () < 1_000_000) ;
      let%lwt () = check_cut_off "someone else's" first in
      let%lwt () = check_cut_off "their own" own in
      let%lwt () = check_complete "the new one" 192 next in
      (* slow ones don't go on, even if nobody else wants to read *)
      let%lwt own = start_download () in
      let%lwt () = grow () in
      let%lwt () =
        with_slow_readers (fun () -> check_cut_off "a slow one" own)
      in
      let%lwt () = emptied () in
      nothing_left ~readers:5 ~files () )

(* it stops sending *)
let test_slow_readers _ =
  let%lwt () = fill (writes large ~size:900_000) in
  let files = open_files () in
  let check what =
    let%lwt download = start_download () in
    let%lwt () =
      eventually
        (fun () -> "it's still being sent")
        (fun () -> being_read () = 0)
    in
    let%lwt () = check_cut_off what download in
    nothing_left ~files ()
  in
  let%lwt () =
    with_ref Archive.max_stall 0.3 (fun () -> check "one that doesn't read")
  in
  with_ref Archive.max_duration 0. (fun () ->
      match%lwt start_download () with
      | _ ->
          fail "one that takes too long: has started"
      | exception End_of_file ->
          nothing_left ~files () )

(* a few at a time, in the order in which they came *)
let test_turns _ =
  let turns = Hashtbl.create 16 in
  let started = ref [] in
  let start address name =
    let finished, finish = Lwt.wait () in
    Hashtbl.replace turns name finish ;
    Space.Turns.with_turn ~did ~address (fun () ->
        started := name :: !started ;
        finished )
  in
  let finish name =
    Lwt.wakeup_later (Hashtbl.find turns name) () ;
    Lwt.pause ()
  in
  let check_started what expected =
    check (list string) what expected (List.rev !started) ;
    started := []
  in
  let all =
    List.map
      (fun (address, name) -> start address name)
      [ ("a", "a1")
      ; ("a", "a2")
      ; ("a", "a3")
      ; ("a", "a4")
      ; ("b", "b1")
      ; ("c", "c1")
      ; ("c", "c2")
      ; ("d", "d1") ]
  in
  let other =
    Space.Turns.with_turn ~did:other_did ~address:"a" (fun () ->
        Lwt.return_unit )
  in
  let%lwt () = Lwt.pause () in
  check_started "four, and two from each address" ["a1"; "a2"; "b1"; "c1"] ;
  let%lwt () = other in
  let%lwt () = finish "b1" in
  check_started "the first one that may" ["c2"] ;
  let%lwt () = finish "a2" in
  check_started "the next one from there" ["a3"] ;
  (* also if one fails *)
  Lwt.wakeup_later_exn (Hashtbl.find turns "c1") Exit ;
  let%lwt () = Lwt.pause () in
  check_started "after a failure" ["d1"] ;
  let%lwt () = Lwt_list.iter_s finish ["a1"; "a3"; "a4"; "c2"; "d1"] in
  check_started "the last one" ["a4"] ;
  let%lwt results =
    Lwt_list.map_s
      (fun p -> Lwt.map Result.is_ok (Lwt_result.catch (fun () -> p)))
      all
  in
  check (list bool) "results"
    [true; true; true; true; true; false; true; true]
    results ;
  (* only so many can wait *)
  let many = List.init 102 (fun i -> start "a" ("a" ^ string_of_int i)) in
  let refused () =
    match start "a" "too many" with
    | _ ->
        false
    | exception Rate_limiter.Rate_limit_exceeded {ms_before_next; _} ->
        ms_before_next > 0
  in
  check bool "too many" true (refused ()) ;
  let elsewhere = start "b" "b1" in
  check bool "not from there" true (List.mem "b1" !started) ;
  let%lwt () = finish "a0" in
  let last = start "a" "a102" in
  check bool "too many again" true (refused ()) ;
  Hashtbl.iter
    (fun _ finish ->
      try Lwt.wakeup_later finish () with Invalid_argument _ -> () )
    turns ;
  let%lwt () = Lwt.join (last :: elsewhere :: many) in
  check int "nothing is left" 0 (Hashtbl.length Space.Turns.accounts) ;
  Lwt.return_unit

(* the account doesn't have to wait for everyone else's *)
let test_bursts db =
  let%lwt () = fill (writes 40 ~size:20_000) in
  let reader = get_credential lobby in
  let finished = ref 0 in
  let statuses = Hashtbl.create 2 in
  let burst name =
    List.concat_map
      (fun address ->
        List.init 60 (fun _ ->
            let%lwt response =
              read ~reader db name (in_repo lobby [])
                ~headers:
                  [("X-Forwarded-For", Printf.sprintf "192.0.2.%d" address)]
            in
            let%lwt _ = Dream.body response in
            let status = Dream.status_to_int (Dream.status response) in
            let count = Hashtbl.find_opt statuses status in
            Hashtbl.replace statuses status (1 + Option.value count ~default:0) ;
            incr finished ;
            Lwt.return_unit ) )
      [1; 2; 3]
    |> Lwt.join
  in
  Lwt_list.iter_s
    (fun name ->
      finished := 0 ;
      let reads = burst name in
      let%lwt () =
        eventually (fun () -> "nobody's reading") (fun () -> !finished > 0)
      in
      let before = !finished in
      let%lwt _ = put db lobby "com.example.post/z" in
      check bool
        (Printf.sprintf "%s: %d reads before a write" name (!finished - before))
        true
        (!finished - before < 40) ;
      reads )
    ["listRecords"; "listRepoOps"; "getRepo"]
  >|= fun () ->
  check
    (list (pair int int))
    "all of them get it"
    [(200, 540)]
    (List.of_seq (Hashtbl.to_seq statuses))

(* records that are read again while they're sent *)

let big = "com.example.big/a"

let put_big ?(letter = 'x') ?(size = 900_000) db path =
  put db lobby path ~value:(record (String.make size letter))

let whole_or_none body = try Some (Json.from_string body) with _ -> None

(* others take all the turns there are for large responses, until they're told to stop *)
let hold_turns () =
  let turns =
    List.init Record_response.turns.max (fun i ->
        Util.Turns.create_turn Record_response.turns
          ~owner:(Printf.sprintf "someone %d" i) )
  in
  let%lwt () = Lwt_list.iter_s Util.Turns.start turns in
  Lwt.return (fun () -> List.iter Util.Turns.stop turns)

let no_turns_left () =
  check int "nobody has a turn" 0 (List.length Record_response.turns.running) ;
  check int "nobody waits" 0 (List.length Record_response.turns.waiting) ;
  check int "nobody reads" 0 (Hashtbl.length Space.Turns.accounts)

let test_large_records db =
  let sizes =
    [400_000; 500_000; 5; 40_000; 90_000; 200_000; 600_000; 400_000]
  in
  let paths =
    List.mapi
      (fun i size -> (Printf.sprintf "com.example.big/%d" i, size))
      sizes
  in
  let%lwt () =
    Lwt_list.iter_s (fun (path, size) -> put_big db path ~size >|= ignore) paths
  in
  let reader = get_credential lobby in
  let%lwt records =
    Lwt_list.map_s
      (fun (path, size) ->
        let expected ~secret request =
          let uri = Printf.sprintf "%s/%s/%s" lobby did path in
          let data =
            Mist.Lex.to_cbor_block
              (`LexMap
                 ( Mist.Lex.repo_record_of_yojson
                     (`Assoc
                        [ ("$type", `String "com.example.big")
                        ; ("text", `String (String.make size 'x')) ] )
                 |> Result.get_ok ) )
          in
          Mac.record_headers ~secret request ~uri ~cid:(fst data)
        in
        let%lwt header, verify = ask_for_mac db Record () in
        let%lwt response =
          request db "getRecord"
            ~auth:(Headers (header :: sign reader))
            ~query:(query_of (at lobby path []))
        in
        check int path 200 (Dream.status_to_int (Dream.status response)) ;
        verify response expected ;
        check (option string) "private" (Some "private")
          (Dream.header response "Cache-Control") ;
        let%lwt body = Dream.body response in
        let value = member "value" (Json.from_string body) in
        check int path size (String.length (text "text" value)) ;
        Lwt.return (path, value) )
      paths
  in
  let get_value kind page path =
    List.find
      (fun item -> text "collection" item ^ "/" ^ text "rkey" item = path)
      Json.Util.(to_list (member kind page))
    |> member "value"
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, kind, order) ->
        (* all of them are 2.2 MB, which doesn't fit without one of 400 KB *)
        let first, last =
          let paths = List.map fst paths |> List.sort order in
          (List.filteri (fun i _ -> i < 7) paths, List.nth paths 7)
        in
        let%lwt response = read ~reader db name (in_repo lobby []) in
        let%lwt body = Dream.body response in
        let page = Json.from_string body in
        check int (name ^ ": how many") 7
          (List.length Json.Util.(to_list (member kind page))) ;
        List.iter
          (fun path ->
            check bool
              (name ^ " " ^ path)
              true
              (get_value kind page path = List.assoc path records) )
          first ;
        let cursor = ("cursor", member "cursor" page) in
        let%lwt page = succeed db name (in_repo lobby [cursor]) in
        check bool (name ^ ": the last one") true
          (get_value kind page last = List.assoc last records) ;
        check bool "that's all" true (member "cursor" page = `Null) ;
        Lwt.return_unit )
      [ ("listRecords", "records", fun a b -> compare b a)
      ; ("listRepoOps", "ops", compare) ]
  in
  no_turns_left () ; Lwt.return_unit

(* only the latest version is there, so nothing is read for the others *)
let test_replaced_versions db =
  let%lwt () =
    Lwt_list.iter_s
      (fun letter -> put_big db big ~letter >|= ignore)
      ['a'; 'b'; 'c'; 'd']
  in
  let%lwt _ = succeed db "deleteRecord" (at lobby big []) in
  let%lwt () = put_big db big ~letter:'e' >|= ignore in
  let%lwt page = get_ops db in
  check (list string) "values"
    ["-"; "-"; "-"; "-"; "-"; "e"]
    (List.map
       (fun op ->
         match member "value" op with
         | `Null ->
             "-"
         | value ->
             String.sub (text "text" value) 0 1 )
       (ops_of page) ) ;
  let%lwt store = User_store.connect did in
  let%lwt found =
    Store.read store (fun conn ->
        let%lwt ops = Store.list_ops conn (parsed lobby) ~limit:10 in
        Store.read_records conn (parsed lobby)
          (List.map
             (fun ({path; cid; _} : Store.op) ->
               Option.map (fun _ -> (path, cid)) cid )
             ops )
          ~max_size:1_000_000 )
  in
  check (list bool) "only one of them"
    [false; false; false; false; false; true]
    (List.map
       (function User_store.Types.Stored _ -> true | _ -> false)
       found ) ;
  no_turns_left () ;
  Lwt.return_unit

(* whether the connection is closed instead of ending the response like a complete one *)
let is_cut_off response =
  match Dream.field response Util.Http.response_failed with
  | Some failed ->
      not (Lwt.is_sleeping failed)
  | None ->
      false

let test_changes_while_sending db =
  let%lwt () = put_big db big >|= ignore in
  let reader = get_credential lobby in
  let start name fields =
    let%lwt response = read ~reader db name fields in
    check int name 200 (Dream.status_to_int (Dream.status response)) ;
    Lwt.return response
  in
  let methods =
    [ ("getRecord", at lobby big [])
    ; ("listRecords", in_repo lobby [])
    ; ("listRepoOps", in_repo lobby []) ]
  in
  let whole response =
    let%lwt body = Dream.body response >|= whole_or_none in
    check bool "is cut off" (body = None) (is_cut_off response) ;
    Lwt.return body
  in
  (* nobody can get half of one version and half of another, or go on once the account is
     deactivated *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields) ->
        let%lwt response = start name fields in
        let%lwt () = Lwt_unix.sleep 0.2 in
        no_turns_left () ;
        let%lwt body = whole response in
        check bool (name ^ " can wait") true (Option.is_some body) ;
        let%lwt response = start name fields in
        let%lwt () = Lwt_unix.sleep 0.2 in
        let%lwt () = put_big db big ~letter:'y' >|= ignore in
        let%lwt body = whole response in
        check bool (name ^ " breaks off") true (body = None) ;
        let%lwt () = put_big db big >|= ignore in
        let%lwt response = start name fields in
        let%lwt () = Lwt_unix.sleep 0.2 in
        let%lwt () = Data_store.deactivate_actor did db in
        let%lwt body = whole response in
        check bool (name ^ " ends") true (body = None) ;
        let%lwt () = Data_store.activate_actor did db in
        no_turns_left () ; Lwt.return_unit )
      methods
  in
  (* before anything was sent, there's nothing that could be wrong *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields) ->
        let%lwt let_go = hold_turns () in
        let reading = start name fields in
        let%lwt () = Lwt_unix.sleep 0.05 in
        check bool (name ^ " waits") true (Lwt.is_sleeping reading) ;
        let%lwt () = put_big db big ~letter:'z' >|= ignore in
        let_go () ;
        let%lwt response = reading in
        let%lwt body = whole response in
        let body = Json.to_string (Option.get body) in
        let has letter =
          Util.str_contains body ~affix:(String.make 100 letter)
        in
        check (pair bool bool)
          (name ^ " has the new one")
          (false, name <> "listRepoOps")
          (has 'x', has 'z') ;
        let%lwt () = put_big db big >|= ignore in
        Lwt.return_unit )
      methods
  in
  let%lwt let_go = hold_turns () in
  let reading = read ~reader db "getRecord" (at lobby big []) in
  let%lwt () = Lwt_unix.sleep 0.05 in
  let%lwt _ = succeed db "deleteRecord" (at lobby big []) in
  let_go () ;
  let%lwt found = Lwt.bind reading error_of in
  check result "deleted" (400, "RecordNotFound") found ;
  no_turns_left () ;
  Lwt.return_unit

(* a page or a download ends together with the access that it was requested with, but it
   goes on if only its token isn't the current one anymore *)
let test_access_ends db =
  let wait_until time = Lwt_unix.sleep (time -. Unix.gettimeofday ()) in
  let jti token =
    let _, payload = Result.get_ok (Jwt.decode_jwt token) in
    text "jti" payload
  in
  let revoked () =
    let reader = get_credential lobby in
    let revoke () =
      Data_store.revoke_space_credentials ~space:lobby
        ~until:(Util.Time.now_s () + 3600)
        [jti reader.credential]
        db
    in
    (Fun.const (sign reader), revoke)
  in
  let expired () =
    let now = Util.Time.now_s () and key = new_key () in
    let credential =
      Jwt.sign_jwt
        ~typ:Token.(typ Credential)
        ~kid:"#atproto" ~signing_key:(k256 forum_key)
        (`Assoc
           [ ("iss", `String forum)
           ; ("sub", `String lobby)
           ; ("cnf", `Assoc [("kid", `String (did_key key))])
           ; ("iat", `Int (now - 60)) (* clocks can be 5 s apart *)
           ; ("exp", `Int (now - 3))
           ; ("jti", `String "expires soon") ] )
    in
    ( Fun.const (sign {credential; key})
    , fun () -> wait_until (Float.of_int (now + 2)) )
  in
  let new_password () =
    ( Fun.const (my_headers ())
    , fun () -> Data_store.update_password ~did ~password:"another one" db )
  in
  (* also takes back the token that a page was requested with *)
  let refreshed () =
    let access, refresh = Jwt.generate_jwt did in
    let bearer token = [("Authorization", "Bearer " ^ token)] in
    ( Fun.const (bearer access)
    , fun () ->
        let%lwt response =
          Api.Server.RefreshSession.handler
            {req= Dream.request ~headers:(bearer refresh) ""; db}
        in
        check int "refreshed" 200 (Dream.status_to_int (Dream.status response)) ;
        Lwt.return_unit )
  in
  let token_expired () =
    let now = Util.Time.now_s () in
    let token =
      Jwt.sign_jwt ~typ:"at+jwt" ~signing_key:Env.jwt_key
        (`Assoc
           [ ("scope", `String "com.atproto.access")
           ; ("aud", `String Env.did)
           ; ("sub", `String did)
           ; ("iat", `Int now)
           ; ("exp", `Int (now + 2))
           ; ("jti", `String "expires soon") ] )
    in
    ( Fun.const [("Authorization", "Bearer " ^ token)]
    , fun () -> wait_until (Float.of_int (now + 3)) )
  in
  let scope =
    Printf.sprintf "space:%s?authority=*&action=read_self" space_type
  in
  let app ?claims change =
    ( (fun target -> auth_headers (App scope) ?claims ~method_:`GET ~target)
    , change )
  in
  let sign_out_apps () =
    (* tokens only have whole seconds *)
    let%lwt () = Lwt_unix.sleep 1.1 in
    Oauth.Dpop.revoke_tokens_for_did did ;
    Lwt.return_unit
  in
  let app_with_session ?(claims = []) id change =
    let now = Util.Time.now_ms () in
    let later = now + Util.Time.hour in
    let%lwt () =
      Oauth.Queries.insert_oauth_token db
        { session_id= id
        ; refresh_token= id
        ; client_id= id
        ; did
        ; dpop_jkt= jwk_thumbprint
        ; client_auth= None
        ; scope= "atproto " ^ scope
        ; created_at= now
        ; last_refreshed_at= now
        ; session_expires_at= later
        ; expires_at= later
        ; last_ip= "127.0.0.1"
        ; last_user_agent= None }
    in
    Lwt.return (app ~claims:(("sid", `String id) :: claims) change)
  in
  let change_session id change () =
    Util.Sqlite.use_pool db (fun conn ->
        Migrations.execute_raw conn
          (Printf.sprintf "UPDATE oauth_tokens SET %s WHERE session_id = '%s'"
             change id ) )
  in
  let app_token_expired () =
    let now = Util.Time.now_s () in
    app_with_session "expired"
      ~claims:[("exp", `Int (now + 2))]
      (fun () -> wait_until (Float.of_int (now + 3)))
  in
  let app_refreshed () =
    app_with_session "refreshed"
      (change_session "refreshed" "refresh_token = 'the next one'")
  in
  let other_app_signed_out () = app_with_session "other" sign_out_apps in
  let app_signed_out () =
    app_with_session "signed-out" (fun () ->
        Oauth.Queries.delete_oauth_tokens_by_client db ~did
          ~client_id:"signed-out" )
  in
  let less_scope () =
    app_with_session "scope" (change_session "scope" "scope = 'atproto'")
  in
  let%lwt () = put_big db big >|= ignore in
  let%lwt () =
    fill (writes ~collection:"com.example.like" large ~size:900_000)
  in
  with_ref Archive.check_interval 0.
  @@ fun () ->
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, goes_on, prepare) ->
        let%lwt headers, change = prepare () in
        let headers_for method_ =
          let%lwt mac =
            match profile_of method_ with
            | Some profile ->
                Lwt.map
                  (fun (header, _) -> [header])
                  (ask_for_mac db profile ())
            | None ->
                Lwt.return []
          in
          Lwt.return (mac @ headers ("/xrpc/com.atproto.space." ^ method_))
        in
        let start (method_, fields) =
          let%lwt headers = headers_for method_ in
          let%lwt response =
            request ~auth:(Headers headers) ~query:(query_of fields) db method_
          in
          check int
            (name ^ ": " ^ method_)
            200
            (Dream.status_to_int (Dream.status response)) ;
          Lwt.return (method_, response)
        in
        let methods =
          [ ("getRecord", at lobby big [])
          ; ("listRecords", in_repo lobby [])
          ; ("listRepoOps", in_repo lobby []) ]
        in
        let finish expected (method_, response) =
          let%lwt body = Dream.body response in
          check bool
            (Printf.sprintf "%s: all of %s" name method_)
            expected
            (Option.is_some (whole_or_none body)) ;
          check bool
            (Printf.sprintf "%s: %s is cut off" name method_)
            (not expected) (is_cut_off response) ;
          Lwt.return_unit
        in
        let%lwt responses = Lwt_list.map_s start methods in
        let%lwt () = Lwt_unix.sleep 0.15 in
        no_turns_left () ;
        let%lwt () = Lwt_list.iter_s (finish true) responses in
        let%lwt responses = Lwt_list.map_s start methods in
        let%lwt headers = headers_for "getRepo" in
        let%lwt download = start_download ~headers () in
        let%lwt () = Lwt_unix.sleep 0.15 in
        no_turns_left () ;
        let%lwt () = change () in
        let%lwt () = Lwt_list.iter_s (finish goes_on) responses in
        no_turns_left () ;
        let what = name ^ ": getRepo" in
        if goes_on then check_complete what (large + 1) download
        else check_cut_off what download )
      [ ("app's token expired", true, app_token_expired)
      ; ("app refreshed", true, app_refreshed)
      ; ("other app signed out", true, other_app_signed_out)
      ; ("refreshed", true, fun () -> Lwt.return (refreshed ()))
      ; ("token expired", true, fun () -> Lwt.return (token_expired ()))
      ; ("revoked", false, fun () -> Lwt.return (revoked ()))
      ; ("expired", false, fun () -> Lwt.return (expired ()))
      ; ("app signed out", false, app_signed_out)
      ; ("less scope", false, less_scope)
      ; ( "app without a session"
        , false
        , fun () -> Lwt.return (app sign_out_apps) )
      ; ("new password", false, fun () -> Lwt.return (new_password ())) ]
  in
  Hashtbl.remove Oauth.Dpop.revocation_cache did ;
  Lwt.return_unit

(* a record that can't be read doesn't keep anyone from the other ones *)
let test_too_large db =
  let paths = List.map (( ^ ) "com.example.post/") ["a"; "b"; "c"] in
  let%lwt () =
    Lwt_list.iter_s (fun path -> put db lobby path >|= ignore) paths
  in
  let%lwt store = User_store.connect did in
  let%lwt () =
    Util.Sqlite.use_pool store.db (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        C.exec
          Caqti_request.Infix.(
            Caqti_type.(int ->. unit)
              ~oneshot:true
              "UPDATE space_record SET data = zeroblob(?) WHERE path LIKE '%/b'" )
          (User_store.max_record_size + 1) )
  in
  (* what has a value on all of the pages *)
  let rec read_all ?(cursor = []) name kind =
    let%lwt page = succeed db name (in_repo lobby cursor) in
    let items =
      List.map
        (fun item -> (text "rkey" item, member "value" item <> `Null))
        Json.Util.(to_list (member kind page))
    in
    match member "cursor" page with
    | `Null ->
        Lwt.return items
    | cursor ->
        read_all ~cursor:[("cursor", cursor)] name kind
        |> Lwt.map (List.append items)
  in
  let expect = check (list (pair string bool)) in
  let%lwt found = read_all "listRecords" "records" in
  expect "listRecords" [("c", true); ("a", true)] found ;
  let%lwt found = read_all "listRepoOps" "ops" in
  expect "listRepoOps" [("a", true); ("b", false); ("c", true)] found ;
  let%lwt response =
    request ~auth:me db "getRecord"
      ~query:(query_of (at lobby "com.example.post/b" []))
  in
  let%lwt found = error_of response in
  check result "getRecord" (500, "InternalServerError") found ;
  no_turns_left () ;
  Lwt.return_unit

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
        ; test "looking up issuers" test_lookups
        ; test "forgetting old ones" test_forgetting ] )
    ; ( "reading"
      , [ test "access" test_access
        ; test "blobs" test_blobs
        ; test "revoked credentials" test_revocation
        ; test "rate limit" test_credential_limit
        ; test_case "when to try again" `Quick test_retry_after
        ; test "macs" test_macs
        ; test_case "exposed headers" `Quick test_exposed_headers ] )
    ; ( "log"
      , [ test "operations" test_ops
        ; test "large values" test_large_ops
        ; test "random pages" test_random_pages ] )
    ; ( "archives"
      , [ test "small" test_small_archives
        ; test "pages" test_page_limits
        ; test "changes meanwhile" test_snapshots
        ; test "inactive accounts" test_inactive_accounts
        ; test "readers at once" test_reader_limits
        ; test "making room" test_making_room
        ; test "equally slow readers" test_equally_slow
        ; test "wal size" test_wal_limit
        ; test "slow readers" test_slow_readers
        ; test "many at once" test_busy ] )
    ; ("turns", [test "at once" test_turns; test "many readers" test_bursts])
    ; ( "large records"
      , [ test "pages" test_large_records
        ; test "replaced versions" test_replaced_versions
        ; test "changes meanwhile" test_changes_while_sending
        ; test "access that ends" test_access_ends
        ; test "too large" test_too_large ] ) ]
