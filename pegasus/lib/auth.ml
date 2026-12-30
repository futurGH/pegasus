type t = (module Rapper_helper.CONNECTION)

type session_info =
  { handle: string
  ; did: string
  ; email: string option
  ; email_confirmed: bool option [@key "emailConfirmed"]
  ; email_auth_factor: bool option [@key "emailAuthFactor"]
  ; active: bool option [@default None]
  ; status: string option [@default None] }
[@@deriving yojson {strict= false}]

type credentials =
  | Unauthenticated
  | Admin
  | Access of {did: string}
  | Refresh of {did: string; jti: string}
  | OAuth of
      { did: string
      ; client_id: string option  (** not known for tokens without a session *)
      ; proof: Oauth.Dpop.proof
      ; scopes: Oauth.Scopes.t }
  | DPoP of {proof: Oauth.Dpop.proof}
  | SpaceCredential of {space: string; audience: string}
      (** for reading what the account [audience] has in a space, or what its
          authority knows. it doesn't say who is reading *)

let verify_bearer_jwt t token expected_scope =
  match Jwt.verify_jwt token ~pubkey:Env.jwt_pubkey with
  | Error err ->
      Lwt.return_error err
  | Ok (_, payload) -> (
    try
      let now_s = int_of_float (Unix.gettimeofday ()) in
      match Jwt.symmetric_jwt_of_yojson payload with
      | Error e ->
          Log.debug (fun log -> log "bearer jwt decode error: %s" e) ;
          Lwt.return_error "invalid token format"
      | Ok jwt ->
          if jwt.aud <> Env.did then Lwt.return_error "invalid aud"
          else if jwt.sub = "" then Lwt.return_error "missing sub"
          else if now_s < jwt.iat then
            Lwt.return_error "token issued in the future"
          else if now_s > jwt.exp then Lwt.return_error "ExpiredToken"
          else if jwt.scope <> expected_scope then
            Lwt.return_error "invalid scope"
          else if jwt.jti = "" then Lwt.return_error "missing jti"
          else
            let%lwt revoked_at =
              Data_store.is_token_revoked t ~did:jwt.sub ~jti:jwt.jti
            in
            if revoked_at <> None then Lwt.return_error "ExpiredToken"
            else Lwt.return_ok jwt
    with _ -> Lwt.return_error "invalid token format" )

(* the account that a token was issued for, if it's still here and still signed in. an
   account that was deleted can come back with the same did, for example by moving here
   again, but it's a new one then. [iat] is only needed for tokens without a session in
   the database, which would've been deleted *)
let find_account ?iat ~did db : Data_store.Types.actor option Lwt.t =
  match%lwt Data_store.get_actor_by_identifier did db with
  | Some {sessions_since; _} as account ->
      (* tokens only have whole seconds *)
      let sessions_since = sessions_since / 1000 in
      (* if the clock was set back since, new tokens look older than the account. it can
         be slightly newer than now, see Data_store.end_sessions *)
      let is_clock_right =
        sessions_since <= Util.Time.now_s () + Data_store.max_seconds_ahead
      in
      let is_earlier =
        Option.fold iat ~none:false ~some:(( > ) sessions_since)
      in
      if is_earlier && is_clock_right then Lwt.return_none
      else Lwt.return account
  | None ->
      Lwt.return_none

(* false if everyone was signed out of the account since [actor] was looked up, for
   example because of a new password. a token is only for someone whose password or
   session was checked with [actor] if this is still true after it was made. if they're
   signed out later than that, its [iat] is too old *)
let is_up_to_date ({did; sessions_since; _} : Data_store.Types.actor) db =
  Data_store.get_sessions_since ~did db |> Lwt.map (( = ) (Some sessions_since))

(* the account that sent a request, and the database it's in *)
let sender : (Data_store.Types.actor * Data_store.t) Dream.field =
  Dream.new_field ()

let set_sender req db actor = Dream.set_field req sender (actor, db)

(* for after the request's body has arrived, which can take a long time. everyone can
   have been signed out of the account by then, or it was deleted, and can even be back *)
let assert_sender_unchanged req =
  match Dream.field req sender with
  | None ->
      Lwt.return_unit
  | Some (actor, db) ->
      if%lwt is_up_to_date actor db then Lwt.return_unit
      else Errors.invalid_request ~name:"ExpiredToken" "token has been revoked"

let verify_auth ?(refresh = false) credentials did =
  match credentials with
  | Admin ->
      true
  | (Access {did= creds} | OAuth {did= creds; _}) when creds = did ->
      true
  | Refresh {did= creds; _} when creds = did && refresh ->
      true
  | _ ->
      false

let get_scopes = function OAuth {scopes; _} -> Some scopes | _ -> None

let is_oauth = function OAuth _ -> true | _ -> false

let assert_repo_scope credentials ~collection ~action =
  match credentials with
  | OAuth {scopes; _} ->
      if not (Oauth.Scopes.Transition.allows_repo scopes {collection; action})
      then
        Errors.auth_required ~name:"InsufficientScope"
          ( "scope doesn't allow "
          ^ Oauth.Scopes.show_repo_action action
          ^ " on " ^ collection )
  | _ ->
      ()

let assert_blob_scope credentials ~mime =
  match credentials with
  | OAuth {scopes; _} ->
      if not (Oauth.Scopes.Transition.allows_blob scopes {mime}) then
        Errors.auth_required ~name:"InsufficientScope"
          ("scope doesn't allow blob upload for " ^ mime)
  | _ ->
      ()

let assert_identity_scope credentials ~attr =
  match credentials with
  | OAuth {scopes; _} ->
      if not (Oauth.Scopes.allows_identity scopes {attr}) then
        Errors.auth_required ~name:"InsufficientScope"
          "scope doesn't allow identity operations"
  | _ ->
      ()

let assert_account_scope credentials ~attr ~action =
  match credentials with
  | OAuth {scopes; _} ->
      if not (Oauth.Scopes.Transition.allows_account scopes {attr; action}) then
        Errors.auth_required ~name:"InsufficientScope"
          "scope doesn't allow account operations"
  | _ ->
      ()

let allows_email_read credentials =
  match credentials with
  | OAuth {scopes; _} ->
      Oauth.Scopes.Transition.allows_account scopes
        {attr= Oauth.Scopes.Email; action= Oauth.Scopes.Read}
  | _ ->
      true

(* for actions that can't be delegated to an app *)
let assert_not_oauth credentials =
  if is_oauth credentials then
    Errors.auth_required ~name:"InsufficientScope"
      "apps can't do this for you; use your account page on this server instead"

let assert_rpc_scope credentials ~lxm ~aud =
  match credentials with
  | OAuth {scopes; _} ->
      if not (Oauth.Scopes.Transition.allows_rpc scopes {lxm; aud}) then
        Errors.auth_required ~name:"InsufficientScope"
          ("scope doesn't allow rpc call to " ^ lxm)
  | _ ->
      ()

let allows_space_scope ?(declared = []) credentials opts =
  match credentials with
  | OAuth {scopes; _} ->
      Oauth.Scopes.allows_space scopes ~declared opts
  | SpaceCredential _ ->
      false
  | _ ->
      true

let assert_space_scope ?declared credentials (opts : Oauth.Scopes.space_match) =
  if not (allows_space_scope ?declared credentials opts) then
    Errors.auth_required ~name:"InsufficientScope"
      (Printf.sprintf "scope doesn't allow %s in spaces of type %s"
         (Oauth.Scopes.show_space_operation opts.op)
         opts.space_type )

(* the collections that a space type declares, if one of [writes] is only allowed
   because of them. they can come from another server, so this has to be done before
   a transaction starts *)
let get_declared_collections credentials (writes : Oauth.Scopes.space_match list)
    : string list Lwt.t =
  let depends_on_declaration (opts : Oauth.Scopes.space_match) =
    match opts.op with
    | WriteRecord (_, collection)
      when (not (allows_space_scope credentials opts))
           && allows_space_scope ~declared:[collection] credentials opts ->
        Some (opts.space_type, collection)
    | _ ->
        None
  in
  match List.filter_map depends_on_declaration writes with
  | [] ->
      Lwt.return []
  | (space_type, _) :: _ as depending -> (
      let wanted = List.map snd depending in
      match%lwt Lexicon_resolver.declared_collections ~wanted space_type with
      | Ok declared ->
          Lwt.return declared
      | Error e ->
          Errors.internal_error ~name:"LexiconUnavailable"
            ~msg:
              (Printf.sprintf
                 "this app may only write what the space type %s declares, but \
                  its lexicon couldn't be looked up: %s"
                 space_type e )
            () )

(* the appview that preferences are stored on behalf of. they need the same
   permission as proxying a request to it would *)
let preferences_appview = "did:web:api.bsky.app#bsky_appview"

let assert_preferences_scope credentials ~lxm =
  assert_rpc_scope credentials ~lxm ~aud:preferences_appview

(* other appviews keep their own preferences *)
let is_for_other_appview req =
  match Dream.header req "atproto-proxy" with
  | Some service ->
      service <> preferences_appview
  | None ->
      false

(* account management methods must be called directly by the user; they can't be
   proxied or authorized using a service token. what an account's server says and asks
   about its spaces only comes from the server, which doesn't need this to make a token.
   some servers ignore case in method names *)
let is_protected_method nsid =
  match String.lowercase_ascii nsid with
  | "com.atproto.admin.sendemail"
  | "com.atproto.identity.requestplcoperationsignature"
  | "com.atproto.identity.signplcoperation"
  | "com.atproto.identity.updatehandle"
  | "com.atproto.server.activateaccount"
  | "com.atproto.server.confirmemail"
  | "com.atproto.server.createapppassword"
  | "com.atproto.server.deactivateaccount"
  | "com.atproto.server.getaccountinvitecodes"
  | "com.atproto.server.getsession"
  | "com.atproto.server.listapppasswords"
  | "com.atproto.server.requestaccountdelete"
  | "com.atproto.server.requestemailconfirmation"
  | "com.atproto.server.requestemailupdate"
  | "com.atproto.server.revokeapppassword"
  | "com.atproto.managedspace.checkaccess"
  | "com.atproto.server.updateemail"
  | "com.atproto.space.notifycredentialsrevoked"
  | "com.atproto.space.notifyrepoupdate" ->
      true
  | _ ->
      false

let get_authed_did_exn = function
  | Access {did} | OAuth {did; _} ->
      did
  | Refresh {did; _} ->
      did
  | _ ->
      Errors.auth_required "invalid authorization header"

let get_dpop_proof_exn = function
  | OAuth {proof; _} | DPoP {proof} ->
      proof
  | _ ->
      Errors.invalid_request "invalid DPoP header"

let get_session_info identifier db =
  let%lwt actor =
    match%lwt Data_store.get_actor_by_identifier identifier db with
    | Some actor ->
        Lwt.return actor
    | None ->
        failwith "actor not found"
  in
  let active, status =
    match actor.deactivated_at with
    | None ->
        (Some true, None)
    | Some _ ->
        (Some false, Some "deactivated")
  in
  Lwt.return
    { did= actor.did
    ; handle= actor.handle
    ; email= Some actor.email
    ; email_confirmed= Some (actor.email_confirmed_at <> None)
    ; email_auth_factor=
        Some (actor.email_2fa_enabled = 1 || actor.totp_verified_at <> None)
    ; active
    ; status }

(* for accounts that don't have to be here; raises unless the token was issued
   by [did] for this method *)
let verify_did_ownership ~nsid ~did ?audiences token =
  match%lwt
    Jwt.verify_service_jwt ~nsid ~did ?audiences
      ~verify_sig:(fun _did pk ->
        Lwt.return
        @@ Jwt.verify_jwt token ~pubkey:(Kleidos.parse_multikey_str pk) )
      token
  with
  | Ok _ ->
      Lwt.return_unit
  | Error (AuthRequired e) ->
      Errors.auth_required e
  | Error (ExpiredToken e) ->
      Errors.invalid_request ~name:"ExpiredToken" e
  | Error (InvalidToken e) ->
      Errors.invalid_request ~name:"InvalidToken" e
  | Error (InternalError e) ->
      Errors.internal_error ~msg:e ()

module Verifiers = struct
  open struct
    let parse_header req expected_type =
      match Dream.header req "Authorization" with
      | Some header -> (
        match String.split_on_char ' ' header with
        | [typ; token]
          when String.uppercase_ascii typ = String.uppercase_ascii expected_type
          ->
            Ok token
        | _ ->
            Error "invalid authorization header" )
      | None ->
          Error "missing authorization header"

    let is_service_auth_token req =
      match parse_header req "Bearer" with
      | Error _ ->
          false
      | Ok token -> (
        match Jwt.decode_jwt token with
        | Error _ ->
            false
        | Ok (_header, payload) -> (
          match Yojson.Safe.Util.member "lxm" payload with
          | `Null ->
              false
          | _ ->
              true ) )
  end

  let parse_basic req =
    match parse_header req "Basic" with
    | Ok token -> (
      match Base64.decode token with
      | Ok decoded -> (
        match Str.bounded_split (Str.regexp_string ":") decoded 2 with
        | [username; password] ->
            Ok (username, password)
        | _ ->
            Error "invalid basic authorization header" )
      | Error _ ->
          Error "invalid basic authorization header" )
    | Error _ ->
        Error "invalid basic authorization header"

  let parse_bearer req = parse_header req "Bearer"

  let parse_dpop req = parse_header req "DPoP"

  type ctx = {req: Dream.request; db: Data_store.t}

  type verifier = ctx -> (credentials, exn) Lwt_result.t

  let unauthenticated : verifier = fun _ -> Lwt.return_ok Unauthenticated

  (* [credentials] if the account can use them. with [allow_deactivated], that's also one
     that isn't active: it's about to move away, or has just moved here. that's only for
     what's needed to move it *)
  let check_deactivated ~allow_deactivated {req; db}
      (actor : Data_store.Types.actor) credentials :
      (credentials, exn) Lwt_result.t =
    if allow_deactivated || actor.deactivated_at = None then (
      set_sender req db actor ; Lwt.return_ok credentials )
    else
      Lwt.return_error
      @@ Errors.invalid_request ~name:"AccountDeactivated"
           "account is deactivated"

  let admin : verifier =
   fun {req; _} ->
    match parse_basic req with
    | Ok (username, password) -> (
      match (username, password) with
      | "admin", p when p = Env.admin_password ->
          Lwt.return_ok Admin
      | _ ->
          Lwt.return_error @@ Errors.invalid_request "invalid credentials" )
    | Error _ ->
        Lwt.return_error @@ Errors.auth_required "invalid authorization header"

  let bearer ~allow_deactivated : verifier =
   fun ({req; db} as ctx) ->
    match parse_bearer req with
    | Ok jwt -> (
      match%lwt verify_bearer_jwt db jwt "com.atproto.access" with
      | Ok {sub= did; iat; _} -> (
        match%lwt find_account ~did ~iat db with
        | Some actor ->
            check_deactivated ~allow_deactivated ctx actor (Access {did})
        | None ->
            Lwt.return_error
            @@ Errors.invalid_request ~name:"ExpiredToken"
                 "token has been revoked" )
      | Error "ExpiredToken" ->
          Lwt.return_error
          @@ Errors.invalid_request ~name:"ExpiredToken" "token expired"
      | Error _ ->
          Lwt.return_error
          @@ Errors.invalid_request ~name:"InvalidToken" "invalid credentials" )
    | Error _ ->
        Lwt.return_error @@ Errors.auth_required "invalid authorization header"

  let dpop : verifier =
   fun {req; _} ->
    let dpop_header = Dream.header req "DPoP" in
    match
      Oauth.Dpop.verify_dpop_proof
        ~mthd:(Dream.method_to_string @@ Dream.method_ req)
        ~url:(Dream.target req) ~dpop_header ()
    with
    | Error "use_dpop_nonce" ->
        Lwt.return_error @@ Errors.dpop_auth "use_dpop_nonce"
    | Error e ->
        Log.debug (fun log -> log "dpop error: %s" e) ;
        Lwt.return_error @@ Errors.invalid_request ("dpop error: " ^ e)
    | Ok proof ->
        Lwt.return_ok (DPoP {proof})

  let oauth_session db claims ~did ~jkt ~now =
    let open Yojson.Safe.Util in
    match claims |> member "sid" with
    | `Null ->
        (* access tokens issued before session ids expire normally
           refreshing an existing session upgrades it to the compact token format *)
        Lwt.return_ok
          ( claims |> member "scope" |> to_string_option
            |> Option.value ~default:""
          , None )
    | `String session_id when session_id <> "" -> (
      match%lwt
        Oauth.Queries.get_oauth_token_by_session db ~session_id ~did
          ~dpop_jkt:jkt
      with
      | Some (scope, client_id, session_expires_at)
        when now * 1000 < session_expires_at ->
          Lwt.return_ok (scope, Some client_id)
      | _ ->
          Lwt.return_error (Errors.DpopResourceError "invalid_token") )
    | _ ->
        Lwt.return_error (Errors.DpopResourceError "invalid_token")

  let oauth ~allow_deactivated : verifier =
   fun ({req; db} as ctx) ->
    match parse_dpop req with
    | Error e ->
        Log.debug (fun log -> log "dpop error: %s" e) ;
        Lwt.return_error @@ Errors.invalid_request ("dpop error: " ^ e)
    | Ok token -> (
      match
        Oauth.Dpop.verify_dpop_proof
          ~mthd:(Dream.method_to_string @@ Dream.method_ req)
          ~url:(Dream.target req) ~dpop_header:(Dream.header req "DPoP")
          ~access_token:token ()
      with
      | Error "use_dpop_nonce" ->
          Lwt.return_error @@ Errors.dpop_resource "use_dpop_nonce"
      | Error e ->
          Log.debug (fun log -> log "dpop error: %s" e) ;
          Lwt.return_error @@ Errors.invalid_request ("dpop error: " ^ e)
      | Ok proof -> (
        match Jwt.verify_jwt token ~pubkey:Env.jwt_pubkey with
        | Error e ->
            Log.debug (fun log -> log "invalid jwt: %s" e) ;
            Lwt.return_error @@ Errors.auth_required e
        | Ok (_header, claims) -> (
            let open Yojson.Safe.Util in
            try
              let did = claims |> member "sub" |> to_string in
              let iat = claims |> member "iat" |> to_int in
              let exp = claims |> member "exp" |> to_int in
              let jkt_claim =
                claims |> member "cnf" |> member "jkt" |> to_string
              in
              let now = int_of_float (Unix.gettimeofday ()) in
              if
                jkt_claim <> proof.jkt || exp <= now
                || Oauth.Dpop.is_token_revoked ~did ~iat
              then
                (* apps only get a new token if they're told this *)
                Lwt.return_error (Errors.DpopResourceError "invalid_token")
              else
                let%lwt session =
                  oauth_session db claims ~did ~jkt:proof.jkt ~now
                in
                match session with
                | Error e ->
                    Lwt.return_error e
                | Ok (scope, client_id) -> (
                    let scopes = Oauth.Scopes.of_string scope in
                    if not (Oauth.Scopes.has_atproto scopes) then
                      Lwt.return_error
                      @@ Errors.invalid_request ~name:"InvalidToken"
                           "oauth token missing 'atproto' scope"
                    else
                      let iat =
                        if member "sid" claims = `Null then Some iat else None
                      in
                      match%lwt find_account ~did ?iat db with
                      | Some actor ->
                          check_deactivated ~allow_deactivated ctx actor
                            (OAuth {did; client_id; proof; scopes})
                      | None ->
                          Lwt.return_error
                          @@ Errors.dpop_resource "invalid_token" )
            with _ ->
              Lwt.return_error @@ Errors.auth_required "malformed JWT claims" )
        ) )

  let session : verifier =
   fun {req; db} ->
    match%lwt Session.Raw.get_current_did req with
    | Some did -> (
      match%lwt Data_store.get_actor_by_identifier did db with
      | Some ({deactivated_at= None; _} as actor) ->
          set_sender req db actor ;
          Lwt.return_ok (Access {did})
      | Some {deactivated_at= Some _; _} when Dream.target req = "/account" ->
          Lwt.return_ok (Access {did})
      | Some {deactivated_at= Some _; _}
        when String.starts_with ~prefix:"/account" (Dream.target req) ->
          raise (Errors.Redirect "/account")
      | Some {deactivated_at= Some _; _} ->
          Lwt.return_error
          @@ Errors.invalid_request ~name:"AccountDeactivated"
               "account is deactivated"
      | None ->
          Lwt.return_error @@ Errors.auth_required "no active session" )
    | None ->
        Lwt.return_error @@ Errors.auth_required "no active session"

  let refresh ~allow_deactivated : verifier =
   fun ({req; db} as ctx) ->
    match parse_bearer req with
    | Ok jwt -> (
      match%lwt verify_bearer_jwt db jwt "com.atproto.refresh" with
      | Ok {sub= did; jti; iat; _} -> (
        match%lwt find_account ~did ~iat db with
        | Some actor ->
            check_deactivated ~allow_deactivated ctx actor (Refresh {did; jti})
        | None ->
            Lwt.return_error
            @@ Errors.invalid_request ~name:"ExpiredToken"
                 "token has been revoked" )
      | Error "ExpiredToken" ->
          Lwt.return_error
          @@ Errors.invalid_request ~name:"ExpiredToken" "token expired"
      | Error _ ->
          Lwt.return_error
          @@ Errors.invalid_request ~name:"InvalidToken" "invalid credentials" )
    | Error _ ->
        Lwt.return_error @@ Errors.auth_required "invalid authorization header"

  let user_service_auth : verifier =
    let check_actor_status did db =
      match%lwt Data_store.get_actor_by_identifier did db with
      | Some {deactivated_at= None; _} ->
          Lwt.return_ok (Access {did})
      | Some {deactivated_at= Some _; _} ->
          Lwt.return_error
          @@ Errors.invalid_request ~name:"AccountDeactivated"
               "account is deactivated"
      | None ->
          Lwt.return_error
          @@ Errors.auth_required ~name:"AccountNotFound" "account not found"
    in
    let verify_with_key token pubkey_multibase did db =
      let pubkey = Kleidos.parse_multikey_str pubkey_multibase in
      match Jwt.verify_jwt token ~pubkey with
      | Ok _ ->
          check_actor_status did db
      | Error e ->
          Log.debug (fun log -> log "service jwt verification failed: %s" e) ;
          Lwt.return_error
          @@ Errors.invalid_request ~name:"InvalidToken"
               "jwt signature does not match jwt issuer"
    in
    fun {req; db} ->
      match parse_bearer req with
      | Error e ->
          Lwt.return_error @@ Errors.auth_required e
      | Ok token -> (
          let nsid = (Dream.path [@warning "-3"]) req |> List.rev |> List.hd in
          match%lwt
            Jwt.verify_service_jwt ~nsid
              ~verify_sig:(fun did pk -> verify_with_key token pk did db)
              token
          with
          | Ok creds ->
              Lwt.return_ok creds
          | Error (AuthRequired e) ->
              Lwt.return_error @@ Errors.auth_required e
          | Error (ExpiredToken e) ->
              Lwt.return_error @@ Errors.invalid_request ~name:"ExpiredToken" e
          | Error (InvalidToken e) ->
              Lwt.return_error @@ Errors.invalid_request ~name:"InvalidToken" e
          | Error (InternalError e) ->
              Lwt.return_error @@ Errors.internal_error ~msg:e () )

  let authorization ~allow_deactivated : verifier =
   fun ctx ->
    match
      Dream.header ctx.req "Authorization"
      |> Option.map @@ String.split_on_char ' '
    with
    | Some ("Basic" :: _) ->
        admin ctx
    | Some ("Bearer" :: _) ->
        bearer ~allow_deactivated ctx
    | Some ("DPoP" :: _) ->
        oauth ~allow_deactivated ctx
    | _ ->
        Lwt.return_error
        @@ Errors.auth_required ~name:"InvalidToken"
             "unexpected authorization type"

  (* for methods that the account page calls too. it's signed in with a cookie, so
     there's no token that it could send *)
  let authorization_or_session ~allow_deactivated : verifier =
   fun ctx ->
    match Dream.header ctx.req "Authorization" with
    | None when not (Util.Http.is_from_another_site ctx.req) -> (
      match%lwt session ctx with
      | Ok creds ->
          Lwt.return_ok creds
      | Error _ ->
          authorization ~allow_deactivated ctx )
    | _ ->
        authorization ~allow_deactivated ctx

  (* with the names that the reference pds gives these *)
  let refuse_space_credential (error : Space.Token.error) =
    let msg = Space.Token.error_message error in
    let refuse name = Errors.auth_required ~name msg in
    match error with
    | Malformed _ ->
        refuse "BadJwt"
    | Wrong_kind _ ->
        refuse "BadJwtType"
    | Expired ->
        refuse "JwtExpired"
    | Wrong_issuer ->
        refuse "BadJwtIss"
    | Bad_signature ->
        refuse "BadJwtSignature"
    | Revoked ->
        refuse "CredentialRevoked"
    | Bad_request_signature reason ->
        refuse
          ( if reason = Http_sig.wrong_audience then "BadSpaceAudience"
            else "BadSpaceSignature" )
    | Wrong_subject ->
        Errors.invalid_request ~name:"InvalidCredential" msg
    | No_signing_key reason ->
        (* there may be nothing wrong with the credential *)
        Log.warn (fun log ->
            log "failed to get a signing key for a space credential: %s" reason ) ;
        Errors.internal_error ~msg ()
    | Wrong_audience | Already_used ->
        (* only for the other kinds of tokens *)
        refuse "BadJwt"

  (* for each address, also if the credential turns out to be wrong. checking one can
     take a lookup of the space's authority *)
  let space_credentials =
    Rate_limiter.create ~duration_ms:(5 * Util.Time.minute) ~points:3000

  (* has to be for the space in the query, and signed for the repo in it, or for the
     space's authority if there's none. the methods that take these all have a query *)
  let space_credential : verifier =
   fun {req; db} ->
    let parameter name =
      match Dream.queries req name with
      | [] ->
          None
      | [value] ->
          Some value
      | _ ->
          Errors.invalid_request ("more than one " ^ name)
    in
    ( match
        Rate_limiter.consume space_credentials ~key:(Util.request_network req)
          ~points:1
      with
    | Exceeded status ->
        raise (Rate_limiter.Rate_limit_exceeded status)
    | _ ->
        () ) ;
    match Option.bind (parameter "space") Util.Space_uri.parse_space with
    | None ->
        Lwt.return_error @@ Errors.invalid_request "invalid space"
    | Some ({authority; _} as parsed) -> (
        let space = Util.Space_uri.space_to_string parsed in
        let audience = Option.value (parameter "repo") ~default:authority in
        match%lwt
          Space.Token.verify_credential ~space ~audience
            ~headers:(Dream.headers req)
            ~get_signing_key:(fun ~skip_cache did ->
              Id_resolver.Did.get_signing_key ~skip_cache did )
            ~is_revoked:(fun jti ->
              Data_store.is_space_credential_revoked ~space ~jti db )
        with
        | Ok () ->
            Lwt.return_ok (SpaceCredential {space; audience})
        | Error e ->
            Lwt.return_error @@ refuse_space_credential e )

  (* for reading a repo in a space. the caller has to check that the credentials are
     for that repo *)
  let space_read ~allow_deactivated : verifier =
   fun ctx ->
    match
      Dream.header ctx.req "Authorization"
      |> Option.map @@ String.split_on_char ' '
    with
    | Some (scheme :: _)
      when String.lowercase_ascii scheme
           = String.lowercase_ascii Space.Token.scheme ->
        space_credential ctx
    | _ ->
        authorization ~allow_deactivated ctx

  (* the app that sent a request, or none if it's from the account's owner. services have a
     token that the account has signed, which doesn't say whose it is, so all of them count
     as the same one *)
  let find_app req (credentials : credentials) : string option =
    match credentials with
    | OAuth {client_id; _} ->
        Some (Option.value client_id ~default:"")
    | _ when is_service_auth_token req ->
        Some "a service"
    | _ ->
        None

  (* what [credentials] are now, for a request that [space_read] has accepted and that's
     still being answered. it can go on if its token has expired since, or if there's a
     newer one, but not if they were signed out of the account everywhere, or if the app
     was *)
  let space_read_again {req; db} (credentials : credentials) :
      (credentials, exn) Lwt_result.t =
    match credentials with
    | SpaceCredential {space; _} -> (
      match%lwt
        Space.Token.check_credential_again ~headers:(Dream.headers req)
          ~is_revoked:(fun jti ->
            Data_store.is_space_credential_revoked ~space ~jti db )
      with
      | Ok () ->
          Lwt.return_ok credentials
      | Error e ->
          Lwt.return_error @@ refuse_space_credential e )
    | OAuth {did; proof; _} -> (
        let open Yojson.Safe.Util in
        (* signing out one app revokes the tokens of all, but the others can get new ones.
           if there's a session, that says whether it was this one *)
        let is_revoked claims =
          member "sid" claims = `Null
          && Oauth.Dpop.is_token_revoked ~did
               ~iat:(claims |> member "iat" |> to_int)
        in
        let%lwt () = assert_sender_unchanged req in
        match Result.bind (parse_dpop req) Jwt.decode_jwt with
        | Ok (_, claims) when not (is_revoked claims) ->
            oauth_session db claims ~did ~jkt:proof.jkt
              ~now:(Util.Time.now_s ())
            |> Lwt_result.map (fun (scope, client_id) ->
                OAuth
                  {did; client_id; proof; scopes= Oauth.Scopes.of_string scope} )
        | _ ->
            Lwt.return_error (Errors.DpopResourceError "invalid_token") )
    | _ ->
        let%lwt () = assert_sender_unchanged req in
        Lwt.return_ok credentials

  (* a service token carries none of the scopes of the app that requested it, so
     only use this for methods other services need to call on a user's behalf *)
  let authorization_or_service_auth ~allow_deactivated : verifier =
   fun ctx ->
    if is_service_auth_token ctx.req then user_service_auth ctx
    else authorization ~allow_deactivated ctx

  let any : verifier =
   fun ctx ->
    try%lwt
      Lwt_result.map_error raise @@ authorization ~allow_deactivated:false ctx
    with _ -> unauthenticated ctx

  type t =
    | Unauthenticated
    | Admin
    | Bearer
    | DPoP
    | OAuth
    | Refresh
    | Session
    | SpaceCredential
    | SpaceRead
    | Authorization
    | AuthorizationOrSession
    | AuthorizationOrServiceAuth
    | Any

  (* [allow_deactivated] is only about the tokens that an account gets when it signs in *)
  let of_t ?(allow_deactivated = false) = function
    | Unauthenticated ->
        unauthenticated
    | Admin ->
        admin
    | Bearer ->
        bearer ~allow_deactivated
    | DPoP ->
        dpop
    | OAuth ->
        oauth ~allow_deactivated
    | Refresh ->
        refresh ~allow_deactivated
    | Session ->
        session
    | SpaceCredential ->
        space_credential
    | SpaceRead ->
        space_read ~allow_deactivated
    | Authorization ->
        authorization ~allow_deactivated
    | AuthorizationOrSession ->
        authorization_or_session ~allow_deactivated
    | AuthorizationOrServiceAuth ->
        authorization_or_service_auth ~allow_deactivated
    | Any ->
        any
end
