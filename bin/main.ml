open Pegasus
open Dream

(* reading from a database takes up a thread until it's done, so when the disk is
   slow, lwt's default of 4 isn't enough for everyone *)
let () = Lwt_preemptive.init 0 20 ignore

let () =
  Rate_limiter.Shared.register ~name:"repo-write-hour"
    ~duration_ms:Util.Time.hour ~points:5000 ;
  Rate_limiter.Shared.register ~name:"repo-write-day" ~duration_ms:Util.Time.day
    ~points:35000 ;
  Rate_limiter.Shared.register ~name:"space-write-hour"
    ~duration_ms:Util.Time.hour ~points:5000 ;
  Rate_limiter.Shared.register ~name:"space-write-day"
    ~duration_ms:Util.Time.day ~points:35000 ;
  (* for keeping people out of a space, which still has to work once the others are
     used up *)
  Rate_limiter.Shared.register ~name:"space-exclusion-hour"
    ~duration_ms:Util.Time.hour ~points:5000 ;
  Rate_limiter.Shared.register ~name:"space-exclusion-day"
    ~duration_ms:Util.Time.day ~points:35000 ;
  Rate_limiter.Shared.register ~name:"space-import-hour"
    ~duration_ms:Util.Time.hour ~points:5000 ;
  Rate_limiter.Shared.register ~name:"space-import-day"
    ~duration_ms:Util.Time.day ~points:35000

let handlers =
  [ (* meta *)
    (get, "/", Api.Root.handler)
  ; (get, "/robots.txt", Api.Robots.handler)
  ; (get, "/xrpc/_health", Api.Health.handler)
  ; (get, "/.well-known/did.json", Api.Well_known.did_json)
  ; ( get
    , "/.well-known/oauth-protected-resource"
    , Api.Well_known.oauth_protected_resource )
  ; ( get
    , "/.well-known/oauth-authorization-server"
    , Api.Well_known.oauth_authorization_server )
  ; (get, "/.well-known/atproto-did", Api.Well_known.atproto_did)
  ; (options, "/xrpc/**", Xrpc.handler (fun _ -> Dream.empty `No_Content))
  ; (* oauth *)
    (options, "/oauth/par", Xrpc.handler (fun _ -> Dream.empty `No_Content))
  ; (post, "/oauth/par", Api.Oauth_.Par.post_handler)
  ; (get, "/oauth/authorize", Api.Oauth_.Authorize.get_handler)
  ; (post, "/oauth/authorize", Api.Oauth_.Authorize.post_handler)
  ; ( get
    , Api.Oauth_.Authorize.redirect_path
    , Api.Oauth_.Authorize.redirect_handler )
  ; (options, "/oauth/token", Xrpc.handler (fun _ -> Dream.empty `No_Content))
  ; (post, "/oauth/token", Api.Oauth_.Token.post_handler)
  ; (* account ui *)
    (get, "/account", Api.Account_.Index.get_handler)
  ; (post, "/account", Api.Account_.Index.post_handler)
  ; (get, "/account/security", Api.Account_.Security.Index.get_handler)
  ; (post, "/account/security", Api.Account_.Security.Index.post_handler)
  ; ( get
    , "/account/security/backup-codes"
    , Api.Account_.Security.Security_backup_codes.count_handler )
  ; ( post
    , "/account/security/backup-codes/regenerate"
    , Api.Account_.Security.Security_backup_codes.regenerate_handler )
  ; ( get
    , "/account/security/totp/setup"
    , Api.Account_.Security.Security_totp.setup_handler )
  ; ( post
    , "/account/security/totp/verify"
    , Api.Account_.Security.Security_totp.verify_handler )
  ; ( post
    , "/account/security/totp/disable"
    , Api.Account_.Security.Security_totp.disable_handler )
  ; ( get
    , "/account/security/keys"
    , Api.Account_.Security.Security_keys.list_handler )
  ; ( post
    , "/account/security/keys/setup"
    , Api.Account_.Security.Security_keys.setup_handler )
  ; ( post
    , "/account/security/keys/:id/verify"
    , Api.Account_.Security.Security_keys.verify_handler )
  ; ( post
    , "/account/security/keys/:id/resync"
    , Api.Account_.Security.Security_keys.resync_handler )
  ; ( delete
    , "/account/security/keys/:id"
    , Api.Account_.Security.Security_keys.delete_handler )
  ; (get, "/account/permissions", Api.Account_.Permissions.get_handler)
  ; (post, "/account/permissions", Api.Account_.Permissions.post_handler)
  ; (get, "/account/identity", Api.Account_.Identity.get_handler)
  ; (post, "/account/identity", Api.Account_.Identity.post_handler)
  ; (get, "/account/login", Api.Account_.Login.get_handler)
  ; (post, "/account/login", Api.Account_.Login.post_handler)
  ; (get, "/account/signup", Api.Account_.Signup.get_handler)
  ; (post, "/account/signup", Api.Account_.Signup.post_handler)
  ; ( get
    , "/account/signup/check-handle"
    , Api.Account_.Signup.check_handle_handler )
  ; (get, "/account/migrate", Api.Account_.Migrate.get_handler)
  ; (post, "/account/migrate", Api.Account_.Migrate.post_handler)
  ; (post, "/account/switch", Api.Account_.Login.switch_account_handler)
  ; (get, "/account/logout", Api.Account_.Logout.handler)
  ; (get, "/account/reset", Api.Account_.Password_reset.get_handler)
  ; (post, "/account/reset", Api.Account_.Password_reset.post_handler)
  ; (* passkey management (authed) *)
    (get, "/account/passkeys", Api.Account_.Passkeys.list_handler)
  ; ( get
    , "/account/passkeys/register/options"
    , Api.Account_.Passkeys.register_options_handler )
  ; ( post
    , "/account/passkeys/register/verify"
    , Api.Account_.Passkeys.register_verify_handler )
  ; (delete, "/account/passkeys/:id", Api.Account_.Passkeys.delete_handler)
  ; (post, "/account/passkeys/:id/rename", Api.Account_.Passkeys.rename_handler)
  ; (* passkey login (unauthed) *)
    ( get
    , "/account/passkeys/login/options"
    , Api.Account_.Passkeys.login_options_handler )
  ; ( post
    , "/account/passkeys/login/verify"
    , Api.Account_.Passkeys.login_verify_handler )
  ; (* admin ui *)
    (get, "/admin", Api.Admin_.Index.handler)
  ; (get, "/admin/login", Api.Admin_.Login.get_handler)
  ; (post, "/admin/login", Api.Admin_.Login.post_handler)
  ; (get, "/admin/users", Api.Admin_.Users.get_handler)
  ; (post, "/admin/users", Api.Admin_.Users.post_handler)
  ; (get, "/admin/invites", Api.Admin_.Invites.get_handler)
  ; (post, "/admin/invites", Api.Admin_.Invites.post_handler)
  ; (get, "/admin/blobs", Api.Admin_.Blobs.get_handler)
  ; (post, "/admin/blobs", Api.Admin_.Blobs.post_handler)
  ; (get, "/admin/blobs/view", Api.Admin_.Blobs.view_handler)
  ; (* unauthed *)
    ( get
    , "/xrpc/com.atproto.server.describeServer"
    , Api.Server.DescribeServer.handler )
  ; (get, "/xrpc/com.atproto.repo.describeRepo", Api.Repo.DescribeRepo.handler)
  ; ( get
    , "/xrpc/com.atproto.identity.resolveHandle"
    , Api.Identity.ResolveHandle.handler )
  ; (* admin *)
    ( post
    , "/xrpc/com.atproto.admin.deleteAccount"
    , Api.Admin.DeleteAccount.handler )
  ; ( get
    , "/xrpc/com.atproto.admin.getAccountInfo"
    , Api.Admin.GetAccountInfo.handler )
  ; ( get
    , "/xrpc/com.atproto.admin.getAccountInfos"
    , Api.Admin.GetAccountInfos.handler )
  ; ( get
    , "/xrpc/com.atproto.admin.getInviteCodes"
    , Api.Admin.GetInviteCodes.handler )
  ; (post, "/xrpc/com.atproto.admin.sendEmail", Api.Admin.SendEmail.handler)
  ; ( post
    , "/xrpc/com.atproto.admin.updateAccountEmail"
    , Api.Admin.UpdateAccountEmail.handler )
  ; ( post
    , "/xrpc/com.atproto.admin.updateAccountHandle"
    , Api.Admin.UpdateAccountHandle.handler )
  ; (* account management *)
    ( post
    , "/xrpc/com.atproto.server.createInviteCode"
    , Api.Server.CreateInviteCode.handler )
  ; ( post
    , "/xrpc/com.atproto.server.createInviteCodes"
    , Api.Server.CreateInviteCodes.handler )
  ; ( post
    , "/xrpc/com.atproto.server.createAccount"
    , Api.Server.CreateAccount.handler )
  ; ( post
    , "/xrpc/com.atproto.server.createSession"
    , Api.Server.CreateSession.handler )
  ; (get, "/xrpc/com.atproto.server.getSession", Api.Server.GetSession.handler)
  ; ( post
    , "/xrpc/com.atproto.server.refreshSession"
    , Api.Server.RefreshSession.handler )
  ; ( post
    , "/xrpc/com.atproto.server.deleteSession"
    , Api.Server.DeleteSession.handler )
  ; ( get
    , "/xrpc/com.atproto.server.getServiceAuth"
    , Api.Server.GetServiceAuth.handler )
  ; ( get
    , "/xrpc/com.atproto.server.checkAccountStatus"
    , Api.Server.CheckAccountStatus.handler )
  ; ( post
    , "/xrpc/com.atproto.server.activateAccount"
    , Api.Server.ActivateAccount.handler )
  ; ( post
    , "/xrpc/com.atproto.server.requestEmailConfirmation"
    , Api.Server.RequestEmailConfirmation.handler )
  ; ( post
    , "/xrpc/com.atproto.server.requestEmailUpdate"
    , Api.Server.RequestEmailUpdate.handler )
  ; ( post
    , "/xrpc/com.atproto.server.confirmEmail"
    , Api.Server.ConfirmEmail.handler )
  ; ( post
    , "/xrpc/com.atproto.server.requestPasswordReset"
    , Api.Server.RequestPasswordReset.handler )
  ; ( post
    , "/xrpc/com.atproto.server.resetPassword"
    , Api.Server.ResetPassword.handler )
  ; ( post
    , "/xrpc/com.atproto.server.reserveSigningKey"
    , Api.Server.ReserveSigningKey.handler )
  ; ( post
    , "/xrpc/com.atproto.server.reserveKemKey"
    , Api.Server.ReserveKemKey.handler )
  ; ( post
    , "/xrpc/com.atproto.server.requestAccountDelete"
    , Api.Server.RequestAccountDelete.handler )
  ; ( post
    , "/xrpc/com.atproto.server.deleteAccount"
    , Api.Server.DeleteAccount.handler )
  ; ( post
    , "/xrpc/com.atproto.server.deactivateAccount"
    , Api.Server.DeactivateAccount.handler )
  ; ( get
    , "/xrpc/com.atproto.repo.listMissingBlobs"
    , Api.Repo.ListMissingBlobs.handler )
  ; ( post
    , "/xrpc/com.atproto.identity.updateHandle"
    , Api.Identity.UpdateHandle.handler )
  ; ( post
    , "/xrpc/com.atproto.server.updateEmail"
    , Api.Server.UpdateEmail.handler )
  ; (* plc *)
    ( get
    , "/xrpc/com.atproto.identity.getRecommendedDidCredentials"
    , Api.Identity.GetRecommendedDidCredentials.handler )
  ; ( post
    , "/xrpc/com.atproto.identity.requestPlcOperationSignature"
    , Api.Identity.RequestPlcOperationSignature.handler )
  ; ( post
    , "/xrpc/com.atproto.identity.signPlcOperation"
    , Api.Identity.SignPlcOperation.handler )
  ; ( post
    , "/xrpc/com.atproto.identity.submitPlcOperation"
    , Api.Identity.SubmitPlcOperation.handler )
  ; (* repo *)
    (post, "/xrpc/com.atproto.repo.applyWrites", Api.Repo.ApplyWrites.handler)
  ; (post, "/xrpc/com.atproto.repo.createRecord", Api.Repo.CreateRecord.handler)
  ; (post, "/xrpc/com.atproto.repo.putRecord", Api.Repo.PutRecord.handler)
  ; (get, "/xrpc/com.atproto.repo.getRecord", Api.Repo.GetRecord.handler)
  ; (get, "/xrpc/com.atproto.repo.listRecords", Api.Repo.ListRecords.handler)
  ; (post, "/xrpc/com.atproto.repo.deleteRecord", Api.Repo.DeleteRecord.handler)
  ; (post, "/xrpc/com.atproto.repo.uploadBlob", Api.Repo.UploadBlob.handler)
  ; (post, "/xrpc/com.atproto.repo.importRepo", Api.Repo.ImportRepo.handler)
  ; (* sync *)
    (get, "/xrpc/com.atproto.sync.getRepo", Api.Sync.GetRepo.handler)
  ; (get, "/xrpc/com.atproto.sync.getRepoStatus", Api.Sync.GetRepoStatus.handler)
  ; ( get
    , "/xrpc/com.atproto.sync.getLatestCommit"
    , Api.Sync.GetLatestCommit.handler )
  ; (get, "/xrpc/com.atproto.sync.listRepos", Api.Sync.ListRepos.handler)
  ; (get, "/xrpc/com.atproto.sync.getRecord", Api.Sync.GetRecord.handler)
  ; (get, "/xrpc/com.atproto.sync.getBlocks", Api.Sync.GetBlocks.handler)
  ; (get, "/xrpc/com.atproto.sync.getBlob", Api.Sync.GetBlob.handler)
  ; (get, "/xrpc/com.atproto.sync.listBlobs", Api.Sync.ListBlobs.handler)
  ; ( get
    , "/xrpc/com.atproto.sync.subscribeRepos"
    , Api.Sync.SubscribeRepos.handler )
  ; (* spaces *)
    (post, "/xrpc/com.atproto.space.createSpace", Api.Space_.CreateSpace.handler)
  ; (post, "/xrpc/com.atproto.space.updateSpace", Api.Space_.UpdateSpace.handler)
  ; (post, "/xrpc/com.atproto.space.deleteSpace", Api.Space_.DeleteSpace.handler)
  ; (get, "/xrpc/com.atproto.space.getSpace", Api.Space_.GetSpace.handler)
  ; (get, "/xrpc/com.atproto.space.listSpaces", Api.Space_.ListSpaces.handler)
  ; ( post
    , "/xrpc/com.atproto.space.createRecord"
    , Api.Space_.CreateRecord.handler )
  ; (post, "/xrpc/com.atproto.space.putRecord", Api.Space_.PutRecord.handler)
  ; ( post
    , "/xrpc/com.atproto.space.deleteRecord"
    , Api.Space_.DeleteRecord.handler )
  ; (post, "/xrpc/com.atproto.space.applyWrites", Api.Space_.ApplyWrites.handler)
  ; ( post
    , "/xrpc/com.atproto.space.clearRecords"
    , Api.Space_.ClearRecords.handler )
  ; (get, "/xrpc/com.atproto.space.getRecord", Api.Space_.GetRecord.handler)
  ; (get, "/xrpc/com.atproto.space.listRecords", Api.Space_.ListRecords.handler)
  ; (get, "/xrpc/com.atproto.space.getBlob", Api.Space_.GetBlob.handler)
  ; (get, "/xrpc/com.atproto.space.listBlobs", Api.Space_.ListBlobs.handler)
  ; ( get
    , "/xrpc/com.atproto.space.getLatestCommit"
    , Api.Space_.GetLatestCommit.handler )
  ; (get, "/xrpc/com.atproto.space.listRepoOps", Api.Space_.ListRepoOps.handler)
  ; (get, "/xrpc/com.atproto.space.getRepo", Api.Space_.GetRepo.handler)
  ; (post, "/xrpc/com.atproto.space.importRepo", Api.Space_.ImportRepo.handler)
  ; ( get
    , "/xrpc/com.atproto.space.exportSpaceMeta"
    , Api.Space_.ExportSpaceMeta.handler )
  ; ( post
    , "/xrpc/com.atproto.space.importSpaceMeta"
    , Api.Space_.ImportSpaceMeta.handler )
  ; ( get
    , "/xrpc/com.atproto.space.getDelegationToken"
    , Api.Space_.GetDelegationToken.handler )
  ; ( post
    , "/xrpc/com.atproto.space.authorizeSpaceSync"
    , Api.Space_.AuthorizeSpaceSync.handler )
  ; (get, "/xrpc/com.atproto.space.listWriters", Api.Space_.ListWriters.handler)
  ; ( post
    , "/xrpc/com.atproto.space.removeWriter"
    , Api.Space_.RemoveWriter.handler )
  ; ( post
    , "/xrpc/com.atproto.space.notifyRepoUpdate"
    , Api.Space_.NotifyRepoUpdate.handler )
  ; ( post
    , "/xrpc/com.atproto.space.notifyCredentialsRevoked"
    , Api.Space_.NotifyCredentialsRevoked.handler )
  ; ( post
    , "/xrpc/com.atproto.memberspace.putMembers"
    , Api.Memberspace.PutMembers.handler )
  ; ( post
    , "/xrpc/com.atproto.memberspace.removeMembers"
    , Api.Memberspace.RemoveMembers.handler )
  ; ( get
    , "/xrpc/com.atproto.memberspace.listMembers"
    , Api.Memberspace.ListMembers.handler )
  ; (* misc *)
    ( get
    , "/xrpc/app.bsky.actor.getPreferences"
    , Api.Proxy.AppBskyActorGetPreferences.handler )
  ; ( post
    , "/xrpc/app.bsky.actor.putPreferences"
    , Api.Proxy.AppBskyActorPutPreferences.handler )
  ; (get, "/xrpc/app.bsky.feed.getFeed", Api.Proxy.AppBskyFeedGetFeed.handler)
  ]

let public_loader _root path _request =
  match Public.read path with
  | None ->
      Dream.empty `Not_Found
  | Some asset ->
      let max_age =
        match Filename.extension path with
        | ".woff" | ".woff2" | ".ico" ->
            31536000
        | _ ->
            86400
      in
      Dream.respond
        ~headers:[("Cache-Control", Printf.sprintf "public, max-age=%d" max_age)]
        asset

let static_routes =
  [Dream.get "/public/**" (Dream.static ~loader:public_loader "")]

let () =
  List.iter
    (fun (url, path) ->
      match Public.read path with
      | Some asset ->
          url :=
            Printf.sprintf "/public/%s?v=%s" path
              (String.sub (Digest.to_hex (Digest.string asset)) 0 12)
      | None ->
          () )
    [(Util.Html.client_script, "client.js"); (Util.Html.stylesheet, "index.css")]

let serve () =
  Printexc.record_backtrace true ;
  Printexc.register_printer Errors.printer ;
  Dream.initialize_log ~level:Env.log_level () ;
  List.iter (fun src ->
      match Logs.Src.name src with
      (* useless noise on debug level *)
      | "cohttp.lwt.io" | "cohttp.lwt.server" | "tls.tracing" | "tls.config" ->
          Logs.Src.set_level src None
      | _ ->
          () )
  @@ Logs.Src.list () ;
  let%lwt db = Data_store.connect ~create:true () in
  S3.Backup.start () ;
  Lwt.async (fun () -> Repository.announce_all_pending db) ;
  Kem_backfill.start db ;
  User_store.start_upload_checks db ;
  if Env.spaces_enabled then (
    Log.info (fun log ->
        log "spaces are on. to turn them off, set PDS_SPACES_ENABLED to false" ) ;
    Space.Restored.start db ;
    Space.Notifier.start_worker db ;
    Space.Retention.start db )
  else Log.info (fun log -> log "spaces are off") ;
  Util.Http.serve ~interface:"0.0.0.0" ~port:Env.port
  @@ Dream.pipeline
       [ Dream.logger
       ; Dream.set_secret (Env.jwt_key |> Kleidos.privkey_to_multikey)
       ; Dream.cookie_sessions
       ; Xrpc.dpop_middleware
       ; Xrpc.cors_middleware
       ; Xrpc.page_headers_middleware
       ; Xrpc.own_pages_middleware ]
  @@ Dream.router
  @@ List.map
       (fun (fn, path, handler) ->
         fn path (fun req -> handler ({req; db} : Xrpc.init)) )
       handlers
  @ static_routes
  @ [ Dream.get "/xrpc/**" (Xrpc.service_proxy_handler db)
    ; Dream.post "/xrpc/**" (Xrpc.service_proxy_handler db) ]

let create_invite ?(uses = 1) () =
  let%lwt db = Data_store.connect ~create:true () in
  let%lwt code =
    Api.Server.CreateInviteCode.create_invite_code ~db ~did:"admin"
      ~use_count:uses
  in
  print_endline
    ("invite code created with " ^ string_of_int uses ^ " use(s): " ^ code)
  |> Lwt.return

let migrate_blobs ?did () =
  Dream.initialize_log ~level:Env.log_level () ;
  let%lwt {errors; _} =
    match did with
    | Some did ->
        print_endline ("migrating blobs for user " ^ did) ;
        S3.Blob_migration.migrate_user ~did
    | None ->
        print_endline "migrating all blobs to S3" ;
        S3.Blob_migration.migrate_all ()
  in
  if errors > 0 then exit 1 else Lwt.return_unit

let rebuild_mst ~did () =
  Dream.initialize_log ~level:Env.log_level () ;
  print_endline ("rebuilding MST for " ^ did) ;
  let%lwt repo = Repository.load did in
  match%lwt Repository.rebuild_mst repo with
  | Ok (commit_cid, commit) ->
      print_endline
        (Printf.sprintf "MST rebuilt successfully, new commit: %s (rev: %s)"
           (Cid.to_string commit_cid) commit.rev ) ;
      Lwt.return_unit
  | Error exn ->
      print_endline ("error rebuilding MST: " ^ Printexc.to_string exn) ;
      exit 1

let mark_restored ?did () =
  let%lwt marked, failed =
    match did with
    | Some did -> (
      match%lwt Space.Restored.mark_account did with
      | Ok () ->
          Lwt.return ("the database of " ^ did, [])
      | Error reason ->
          Lwt.return ("nothing", [(did, reason)]) )
    | None ->
        let path = Util.Constants.pegasus_db_filepath in
        if not (Sys.file_exists path) then (
          print_endline
            ("there's no database at " ^ path ^ ". is PDS_DATA_DIR correct?") ;
          exit 1 )
        else
          let%lwt count, failed = Space.Restored.mark_all () in
          Lwt.return
            ( Printf.sprintf "%s and the databases of %d of %d accounts" path
                count
                (count + List.length failed)
            , failed )
  in
  print_endline ("marked " ^ marked ^ " as restored") ;
  if List.is_empty failed then (
    print_endline
      "when the PDS is started, it tells others what's in spaces now" ;
    Lwt.return_unit )
  else (
    List.iter
      (fun (did, reason) -> print_endline ("failed for " ^ did ^ ": " ^ reason))
      (List.rev failed) ;
    exit 1 )

let print_usage () =
  print_endline
  @@ String.trim
       {|
usage: pegasus [command]

commands:
  serve                    start the PDS
  create-invite [uses]     create an invite code with an optional number of uses (default: 1)
  migrate-blobs            migrate all local blobs to S3, and find the ones in S3 that have
                           moved since the restored backup was made
  migrate-blobs <did>      migrate blobs for a specific user to S3
  mark-restored            say that all databases were replaced with copies that the PDS
                           didn't make itself, before it's started again
  mark-restored <did>      the same for only one account
  rebuild-mst <did>        rebuild MST from records table (recovery tool)
  kem-keys                 add the key that spaces need to existing accounts;
                           see kem-keys --help

see also: gen-keys
|}

let () =
  let args = Array.to_list Sys.argv |> List.tl in
  match args with
  | [] | ["serve"] ->
      Lwt_main.run (serve ())
  | ["create-invite"] ->
      Lwt_main.run (create_invite ())
  | ["create-invite"; uses] ->
      let uses = int_of_string uses in
      Lwt_main.run (create_invite ~uses ())
  | ["migrate-blobs"] ->
      Lwt_main.run (migrate_blobs ())
  | ["migrate-blobs"; did] ->
      Lwt_main.run (migrate_blobs ~did ())
  | ["rebuild-mst"; did] ->
      Lwt_main.run (rebuild_mst ~did ())
  | ["mark-restored"] ->
      Lwt_main.run (mark_restored ())
  | ["mark-restored"; did] ->
      Lwt_main.run (mark_restored ~did ())
  | "kem-keys" :: args ->
      Kem_keys.run args
  | ["help"] | ["--help"] | ["-h"] ->
      print_usage ()
  | cmd :: _ ->
      print_endline ("unknown command: " ^ cmd) ;
      print_usage () ;
      exit 1
