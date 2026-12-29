open Lexicons.Com.Atproto.Space.AuthorizeSpaceSync.Main
module Store = Space.Store

(* what's known about an active space here *)
type found =
  { signing_key: string
  ; policy: Space.Policy.t
  ; member: Space.Policy.access option
        (** what the account is allowed as one *)
  ; space_rev: string option }

(* none if there's no such space, which others don't get to know. what's raised here is
   for everyone *)
let look_up (ctx : Xrpc.context) (space : Util.Space_uri.space) ~did :
    found option Lwt.t =
  match%lwt Data_store.get_actor_by_identifier space.authority ctx.db with
  | None ->
      Store.space_not_found ()
  | Some {deactivated_at= Some _; _} ->
      Errors.invalid_request ~name:"RepoDeactivated"
        ("repository " ^ space.authority ^ " is deactivated")
  | Some {signing_key; _} -> (
      let%lwt store = User_store.connect space.authority in
      let%lwt state, member, space_rev =
        Store.read store (fun conn ->
            let%lwt state = Store.get_space conn space in
            let%lwt member =
              match did with
              | None ->
                  Lwt.return_none
              | Some did ->
                  Store.get_member conn space ~did
            in
            let%lwt rev = Store.get_space_rev conn space in
            Lwt.return (state, member, rev) )
      in
      match state with
      | Some (Deleted _) ->
          (* an app that missed the notice finds out when it wants a new credential *)
          Errors.invalid_request ~name:"SpaceDeleted" "space has been deleted"
      | None ->
          Lwt.return_none
      | Some (Active {policy; _}) ->
          Space.Policy.of_yojson policy
          |> Result.to_option
          |> Option.map (fun policy -> {signing_key; policy; member; space_rev})
          |> Lwt.return )

let use_jti (ctx : Xrpc.context) key ~until =
  Data_store.use_space_token ~key ~until ctx.db

(* the account that a delegation token is from *)
let verify_delegation (ctx : Xrpc.context) ~space token : string Lwt.t =
  match%lwt
    Space.Token.verify_delegation ~space token ~use_jti:(use_jti ctx)
      ~get_signing_key:(fun ~skip_cache did ->
        Id_resolver.Did.get_signing_key ~skip_cache did )
  with
  | Ok did ->
      Lwt.return did
  | Error (No_signing_key reason as e) ->
      (* the token could be fine, and hasn't been used up *)
      Log.warn (fun log ->
          log "failed to get the signing key for a delegation token: %s" reason ) ;
      Errors.internal_error ~msg:(Space.Token.error_message e) ()
  | Error e ->
      Errors.invalid_request ~name:"InvalidDelegationToken"
        (Space.Token.error_message e)

(* the client id of the app that an attestation is from *)
let verify_attestation (ctx : Xrpc.context) ~space token : string Lwt.t =
  match%lwt
    Space.Token.verify_client_attestation ~space token ~use_jti:(use_jti ctx)
      ~get_signing_key:(fun ~skip_cache ~kid ~alg client_id ->
        Oauth.Client_keys.find ~skip_cache ~kid ~alg client_id )
  with
  | Ok client_id ->
      Lwt.return client_id
  | Error e ->
      ( match e with
      | No_signing_key reason ->
          Log.warn (fun log ->
              log "failed to get the key for a client attestation: %s" reason )
      | _ ->
          () ) ;
      Errors.invalid_request ~name:"InvalidClientAttestation"
        (Space.Token.error_message e)

(* the space, if the account [did] may read it with the app [client_id] *)
let authorize (ctx : Xrpc.context) space ~did ~client_id : found Lwt.t =
  (* [answer] is what a managing app said *)
  let rec check answer : found Lwt.t =
    match%lwt look_up ctx space ~did with
    | None ->
        (* the same as for someone who can't read it *)
        Store.space_not_found ()
    | Some ({policy; member; _} as found) -> (
      match (Space.Policy.may_read policy space ~did ~member, answer) with
      | Allowed, _ ->
          Lwt.return found
      | Refused, _ ->
          Store.space_not_found ()
      | Ask managing_app, Some (asked, (access : Space.Policy.access))
        when managing_app = asked ->
          if access.read then Lwt.return found else Store.space_not_found ()
      | Ask _, Some _ ->
          Errors.upstream_failure
            "the app that manages this space changed meanwhile. try again"
      | Ask managing_app, None ->
          let%lwt access =
            Space.Managing_app.check_access space ~managing_app ~did ~client_id
              ~signing_key:(Kleidos.parse_multikey_str found.signing_key)
          in
          (* that can take a while, so the space could have changed *)
          check (Some (managing_app, access)) )
  in
  let%lwt found = check None in
  if Space.Policy.allows_app found.policy ~client_id then Lwt.return found
  else
    Errors.invalid_request ~name:"AppNotAuthorized"
      "this app isn't one of those that can read the space"

let handler =
  Common.handler ~auth:Unauthenticated ~cache_control:"no-store"
    ~rate_limits:
      [ Route
          { duration_ms= 5 * Util.Time.minute
          ; points= 3000
          ; calc_key= None
          ; calc_points= None } ]
    (fun ctx ->
      let%lwt
          { space= uri
          ; credential_key= key
          ; delegation_token
          ; client_attestation
          ; notify } =
        Xrpc.parse_body ctx.req input_of_yojson
      in
      let space = Common.parse_space uri in
      if Option.is_none (Kleidos.p256_of_did_key key) then
        Errors.invalid_request "credentialKey has to be a P-256 did:key" ;
      let%lwt _ = look_up ctx space ~did:None in
      let verify verify_token = function
        | None ->
            Lwt.return_none
        | Some token ->
            Lwt.map Option.some (verify_token ctx ~space:uri token)
      in
      let%lwt did = verify verify_delegation delegation_token in
      let%lwt client_id = verify verify_attestation client_attestation in
      (* only looked up now, since the tokens can take a while *)
      let%lwt {signing_key; space_rev; _} =
        authorize ctx space ~did ~client_id
      in
      if Option.is_some notify then
        Errors.invalid_request ~name:"RegistrationNotConfirmed"
          "this server can't send notifications about spaces yet" ;
      match
        Space.Token.create_credential ~space:uri ~key
          ~signing_key:(Kleidos.parse_multikey_str signing_key)
          ()
      with
      | Ok credential ->
          Common.respond (output_to_yojson {credential; space_rev})
      | Error reason ->
          Errors.internal_error ~msg:reason () )
