(* accounts that move to or from this server with a tool that isn't part of it *)

open Alcotest
open Pegasus
open Lwt.Infix
module Json = Yojson.Safe

(* nothing can be found out about it, and no test may ask a real server *)
let did = "did:web:outsidemovetest.invalid"

let () =
  List.iter
    (fun name ->
      Rate_limiter.Shared.register ~name ~duration_ms:Util.Time.day ~points:1000 )
    ["repo-write-hour"; "repo-write-day"]

let old_key =
  (fst (Kleidos.K256.generate_keypair ()), (module Kleidos.K256 : Kleidos.CURVE))

let document ?(id = did) ?(endpoint = "https://old.invalid") key =
  let did_key = Kleidos.(pubkey_to_did_key (derive_pubkey key)) in
  `Assoc
    [ ("id", `String id)
    ; ( "verificationMethod"
      , `List
          [ `Assoc
              [ ("id", `String (id ^ "#atproto"))
              ; ("type", `String "Multikey")
              ; ("controller", `String id)
              ; ( "publicKeyMultibase"
                , `String (String.sub did_key 8 (String.length did_key - 8)) )
              ] ] )
    ; ( "service"
      , `List
          [ `Assoc
              [ ("id", `String "#atproto_pds")
              ; ("type", `String "AtprotoPersonalDataServer")
              ; ("serviceEndpoint", `String endpoint) ] ] ) ]
  |> Id_resolver.Did.Document.of_yojson |> Result.get_ok

let with_db f () =
  let path = Filename.temp_file "pegasus-outside-moves-test" ".db" in
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     Lwt.finalize
       (fun () ->
         let%lwt () = Migrations.run_migrations Data_store db in
         Data_store.pool := Some db ;
         f db )
       (fun () ->
         let%lwt () =
           match Hashtbl.find_opt User_store.pool_cache did with
           | Some {db; _} ->
               Caqti_lwt_unix.Pool.drain db
           | None ->
               Lwt.return_unit
         in
         Hashtbl.remove User_store.pool_cache did ;
         Data_store.pool := None ;
         let%lwt () = Caqti_lwt_unix.Pool.drain db in
         List.iter
           (fun file ->
             List.iter
               (fun suffix ->
                 try Sys.remove (file ^ suffix) with Sys_error _ -> () )
               [""; "-wal"; "-shm"] )
           [path; Util.Constants.user_db_filepath did] ;
         Lwt.return_unit ) )

type request = {nsid: string; query: (string * string) list; body: Json.t option}

let get ?(query = []) nsid = {nsid; query; body= None}

let post ?(body = `Null) nsid = {nsid; query= []; body= Some body}

let send ?token ?(headers = []) db {nsid; query; body} handler =
  let target =
    Uri.make ~path:("/xrpc/" ^ nsid)
      ~query:(List.map (fun (k, v) -> (k, [v])) query)
      ()
    |> Uri.to_string
  in
  let headers =
    ( match token with
      | Some token ->
          [("Authorization", "Bearer " ^ token)]
      | None ->
          [] )
    @ ( match body with
      | Some (`Assoc _) ->
          [("Content-Type", "application/json")]
      | Some (`String _) ->
          [("Content-Type", "text/plain")]
      | _ ->
          [] )
    @ headers
  in
  let method_ = if body = None then `GET else `POST in
  let body =
    match body with
    | None | Some `Null ->
        ""
    | Some (`String text) ->
        text
    | Some json ->
        Json.to_string json
  in
  let%lwt response =
    handler ({req= Dream.request ~method_ ~target ~headers body; db} : Xrpc.init)
  in
  let%lwt body = Dream.body response in
  Lwt.return
    ( Dream.status_to_int (Dream.status response)
    , if body = "" then `Null else Json.from_string body )

let text name json = Json.Util.(to_string (member name json))

let error json =
  match json with
  | `Assoc _ -> (
    match Json.Util.member "error" json with `String e -> e | _ -> "" )
  | _ ->
      ""

let succeed ?token db request handler =
  let%lwt status, json = send ?token db request handler in
  if status <> 200 then
    failf "%s failed with %d: %s" request.nsid status (Json.to_string json) ;
  Lwt.return json

let refuse ?token ?headers db request handler expected =
  let%lwt status, json = send ?token ?headers db request handler in
  check (pair int string) request.nsid expected (status, error json) ;
  Lwt.return_unit

let create_account_nsid = "com.atproto.server.createAccount"

let create db =
  Ttl_cache.String_cache.set Id_resolver.Did.cache did (document old_key) ;
  let%lwt invite_code =
    Api.Server.CreateInviteCode.create_invite_code ~db ~did:"admin" ~use_count:1
  in
  succeed db
    ~token:
      (Jwt.generate_service_jwt ~did ~aud:Env.did ~lxm:create_account_nsid
         ~signing_key:old_key )
    (post create_account_nsid
       ~body:
         (`Assoc
            [ ("handle", `String "moving.invalid")
            ; ("email", `String "moving@example.invalid")
            ; ("password", `String "test-only")
            ; ("inviteCode", `String invite_code)
            ; ("did", `String did) ] ) )
    Api.Server.CreateAccount.handler

let actor db = Data_store.get_actor_by_identifier did db >|= Option.get

let events db =
  Data_store.list_firehose_since db ~since:0 ~limit:100
  >|= List.map (fun ({t; _} : Data_store.Types.firehose_event) -> t)

(* what's needed to move, and then what isn't. returns new tokens *)
let check_access db ~token ~refresh_token =
  let accept request handler = succeed ~token db request handler >|= ignore in
  let refuse_ request handler =
    refuse ~token db request handler (400, "AccountDeactivated")
  in
  let open Api in
  let%lwt session =
    succeed ~token db
      (get "com.atproto.server.getSession")
      Server.GetSession.handler
  in
  check bool "says that it isn't active" true
    (Json.Util.member "active" session = `Bool false) ;
  check string "why" "deactivated" (text "status" session) ;
  let%lwt () =
    accept
      (get "com.atproto.repo.listMissingBlobs")
      Repo.ListMissingBlobs.handler
  in
  let%lwt uploaded =
    succeed ~token db
      (post "com.atproto.repo.uploadBlob" ~body:(`String "a blob"))
      Repo.UploadBlob.handler
  in
  check bool "blob" true (Json.Util.member "blob" uploaded <> `Null) ;
  let%lwt () =
    accept
      (get "app.bsky.actor.getPreferences")
      Proxy.AppBskyActorGetPreferences.handler
  in
  let%lwt () =
    accept
      (post "app.bsky.actor.putPreferences"
         ~body:(`Assoc [("preferences", `List [])]) )
      Proxy.AppBskyActorPutPreferences.handler
  in
  let%lwt credentials =
    succeed ~token db
      (get "com.atproto.identity.getRecommendedDidCredentials")
      Identity.GetRecommendedDidCredentials.handler
  in
  let%lwt {signing_key; _} = actor db in
  check string "its new key"
    (Plc.did_key_of_multikey signing_key)
    (text "atproto" (Json.Util.member "verificationMethods" credentials)) ;
  let service_auth lxm =
    get "com.atproto.server.getServiceAuth"
      ~query:[("aud", "did:web:new.invalid"); ("lxm", lxm)]
  in
  (* the next server wants to know that it's really this account *)
  let%lwt () =
    accept (service_auth create_account_nsid) Server.GetServiceAuth.handler
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (request, handler) -> refuse_ request handler)
      [ (service_auth "app.bsky.feed.getTimeline", Server.GetServiceAuth.handler)
      ; ( get "com.atproto.server.getServiceAuth"
            ~query:[("aud", "did:web:new.invalid")]
        , Server.GetServiceAuth.handler )
      ; ( post "com.atproto.repo.createRecord"
            ~body:
              (`Assoc
                 [ ("repo", `String did)
                 ; ("collection", `String "com.example.post")
                 ; ("record", `Assoc [("text", `String "hi")]) ] )
        , Repo.CreateRecord.handler )
      ; ( post "com.atproto.repo.deleteRecord"
            ~body:
              (`Assoc
                 [ ("repo", `String did)
                 ; ("collection", `String "com.example.post")
                 ; ("rkey", `String "a") ] )
        , Repo.DeleteRecord.handler )
      ; ( post "com.atproto.identity.updateHandle"
            ~body:(`Assoc [("handle", `String "another.invalid")])
        , Identity.UpdateHandle.handler )
      ; ( post "com.atproto.server.requestEmailUpdate"
        , Server.RequestEmailUpdate.handler ) ]
  in
  (* another service has its own idea of what an account can do *)
  let%lwt () =
    refuse ~token db
      ~headers:[("atproto-proxy", "did:web:app.invalid#bsky_appview")]
      (get "app.bsky.actor.getPreferences")
      Proxy.AppBskyActorGetPreferences.handler
      (400, "AccountDeactivated")
  in
  (* what isn't passed on doesn't need to know about that *)
  let%lwt status, _ =
    send ~token db
      ~headers:[("atproto-proxy", "did:web:app.invalid#bsky_appview")]
      (get "com.atproto.server.getSession")
      Server.GetSession.handler
  in
  check int "with a header for another service" 200 status ;
  let%lwt refreshed =
    succeed ~token:refresh_token db
      (post "com.atproto.server.refreshSession")
      Server.RefreshSession.handler
  in
  check string "refreshed" did (text "did" refreshed) ;
  Lwt.return (text "accessJwt" refreshed, text "refreshJwt" refreshed)

let test_moving_here db =
  let%lwt created = create db in
  check string "the same did" did (text "did" created) ;
  let%lwt {deactivated_at; _} = actor db in
  check bool "isn't active yet" true (deactivated_at <> None) ;
  let%lwt token, _ =
    check_access db ~token:(text "accessJwt" created)
      ~refresh_token:(text "refreshJwt" created)
  in
  (* relays would think that it has already moved, and lost everything *)
  let%lwt found = events db in
  check (list string) "nobody has heard of it" [] found ;
  (* [resolve] is how others see it *)
  let check_identity what document expected =
    let%lwt found =
      Api.Server.ActivateAccount.check_identity ~did db ~resolve:(fun found ->
          check string "looks up" did found ;
          Lwt.return document )
    in
    check bool what true (found = expected) ;
    Lwt.return_unit
  in
  let%lwt {signing_key; _} = actor db in
  let key = Kleidos.parse_multikey_str signing_key in
  let here = Env.host_endpoint in
  let%lwt () =
    check_identity "on the old server" (Ok (document old_key)) (Error Elsewhere)
  in
  let%lwt () =
    check_identity "on the old server with the new key"
      (Ok (document key))
      (Error Elsewhere)
  in
  let%lwt () =
    check_identity "with the old key"
      (Ok (document ~endpoint:here old_key))
      (Error Other_key)
  in
  let%lwt () =
    check_identity "can't be looked up" (Error "no answer")
      (Error (Unknown "no answer"))
  in
  let%lwt () =
    check_identity "here" (Ok (document ~endpoint:here key)) (Ok ())
  in
  let%lwt () =
    check_identity "here, written differently"
      (Ok (document ~endpoint:(here ^ "/") key))
      (Ok ())
  in
  (* the handler asks a server that isn't there *)
  let%lwt () =
    refuse ~token db
      (post "com.atproto.server.activateAccount")
      Api.Server.ActivateAccount.handler
      (500, "InternalServerError")
  in
  let%lwt status =
    succeed ~token db
      (get "com.atproto.server.checkAccountStatus")
      Api.Server.CheckAccountStatus.handler
  in
  check bool "can't be activated yet" true
    ( Json.Util.member "validDid" status = `Bool false
    && Json.Util.member "activated" status = `Bool false ) ;
  let%lwt {deactivated_at; _} = actor db in
  check bool "still isn't active" true (deactivated_at <> None) ;
  let%lwt activated = Api.Server.ActivateAccount.activate_account ~did db in
  check bool "activated" true (activated = Ok ()) ;
  let%lwt found = events db in
  check (list string) "now relays are told"
    ["#account"; "#identity"; "#sync"]
    found ;
  let%lwt _ =
    succeed ~token db
      (post "com.atproto.repo.createRecord"
         ~body:
           (`Assoc
              [ ("repo", `String did)
              ; ("collection", `String "com.example.post")
              ; ("validate", `Bool false)
              ; ("record", `Assoc [("text", `String "hi")]) ] ) )
      Api.Repo.CreateRecord.handler
  in
  Lwt.return_unit

(* the account was active here, and everything was copied. whoever moved it may still need
   something afterwards *)
let test_moving_away db =
  let%lwt () =
    Data_store.create_actor db ~did ~handle:"leaving.invalid"
      ~email:"leaving@example.invalid" ~password:"test-only"
      ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
      ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  let%lwt _ = User_store.connect ~create:true did in
  let%lwt repo = Repository.load ~create:true did in
  let%lwt _ = Repository.put_initial_commit repo in
  let token, refresh_token = Jwt.generate_jwt did in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt token, refresh_token = check_access db ~token ~refresh_token in
  (* the website's cookie is only for the website *)
  let%lwt response =
    Dream.request ~method_:`GET ~target:"/xrpc/com.atproto.server.getSession" ""
    |> Dream.set_secret "test-only"
       @@ Dream.cookie_sessions
       @@ fun req ->
       let%lwt () = Pegasus.Session.log_in_did req did in
       Api.Server.GetSession.handler ({req; db} : Xrpc.init)
  in
  check int "with the website's cookie" 401
    (Dream.status_to_int (Dream.status response)) ;
  let%lwt () =
    succeed ~token:refresh_token db
      (post "com.atproto.server.deleteSession")
      Api.Server.DeleteSession.handler
    >|= ignore
  in
  (* nothing works for an account that's gone *)
  let%lwt () = Data_store.delete_actor did db in
  let%lwt status, _ =
    send ~token db
      (get "com.atproto.server.getSession")
      Api.Server.GetSession.handler
  in
  check int "deleted" 400 status ;
  Lwt.return_unit

(* a tool stopped in the middle of a move, and has to start over *)
let test_unfinished db =
  let%lwt created = create db in
  let token = text "accessJwt" created in
  let start_again () =
    Ttl_cache.String_cache.set Id_resolver.Did.cache did (document old_key) ;
    send db
      ~token:
        (Jwt.generate_service_jwt ~did ~aud:Env.did ~lxm:create_account_nsid
           ~signing_key:old_key )
      (post create_account_nsid
         ~body:
           (`Assoc
              [ ("handle", `String "moving.invalid")
              ; ("email", `String "someone-else@example.invalid")
              ; ("password", `String "another")
              ; ("did", `String did) ] ) )
      Api.Server.CreateAccount.handler
  in
  let%lwt status, _ = start_again () in
  check int "it's there already" 400 status ;
  let%lwt {email; _} = actor db in
  check string "is still the same" "moving@example.invalid" email ;
  let%lwt () =
    succeed ~token db
      (post "com.atproto.server.requestAccountDelete")
      Api.Server.RequestAccountDelete.handler
    >|= ignore
  in
  let%lwt code =
    Util.Sqlite.use_pool db (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        C.find
          Caqti_request.Infix.(
            Caqti_type.(string ->! string)
              "SELECT code FROM email_codes WHERE did = ? AND purpose = \
               'delete_account'" )
          did )
  in
  let%lwt _ =
    succeed db
      (post "com.atproto.server.deleteAccount"
         ~body:
           (`Assoc
              [ ("did", `String did)
              ; ("password", `String "test-only")
              ; ("token", `String code) ] ) )
      Api.Server.DeleteAccount.handler
  in
  let%lwt found = Data_store.get_actor_by_identifier did db in
  check bool "is gone" true (found = None) ;
  let%lwt created = create db in
  check string "starts over" did (text "did" created) ;
  Lwt.return_unit

let () =
  let test name f = test_case name `Quick (with_db f) in
  run "outside moves"
    [ ( "accounts"
      , [ test "moving here" test_moving_here
        ; test "moving away" test_moving_away
        ; test "starting over" test_unfinished ] ) ]
