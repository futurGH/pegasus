open Lexicons.Com.Atproto.Space.AuthorizeSpaceSync.Main
module Store = Space.Store

(* what's known about a space here, if this server has its authority *)
let look_up (ctx : Xrpc.context) (space : Util.Space_uri.space) =
  match%lwt Data_store.get_actor_by_identifier space.authority ctx.db with
  | None ->
      Store.space_not_found ()
  | Some {deactivated_at= Some _; _} ->
      Errors.invalid_request ~name:"RepoDeactivated"
        ("repository " ^ space.authority ^ " is deactivated")
  | Some {signing_key; _} -> (
      let%lwt store = User_store.connect space.authority in
      let%lwt state, rev =
        Store.read store (fun conn ->
            let%lwt state = Store.get_space conn space in
            let%lwt rev = Store.get_space_rev conn space in
            Lwt.return (state, rev) )
      in
      match state with
      | Some (Deleted _) ->
          (* everyone gets to know this. an app that missed the notice finds out when
             it wants a new credential *)
          Errors.invalid_request ~name:"SpaceDeleted" "space has been deleted"
      | Some (Active {policy; _}) ->
          Lwt.return (signing_key, Some policy, rev)
      | None ->
          Lwt.return (signing_key, None, rev) )

(* the account that a delegation token is from *)
let verify_delegation (ctx : Xrpc.context) ~space token : string Lwt.t =
  match%lwt
    Space.Token.verify_delegation ~space token
      ~get_signing_key:(fun ~skip_cache did ->
        Id_resolver.Did.get_signing_key ~skip_cache did )
      ~use_jti:(fun key ~until -> Data_store.use_space_token ~key ~until ctx.db)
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

let handler =
  Common.handler ~auth:Unauthenticated ~cache_control:"no-store"
    ~rate_limits:
      [ Route
          { duration_ms= 5 * Util.Time.minute
          ; points= 3000
          ; calc_key= None
          ; calc_points= None } ]
    (fun ctx ->
      (* attestations only matter for policies that aren't supported yet *)
      let%lwt
          { space= uri
          ; credential_key= key
          ; delegation_token
          ; client_attestation= _
          ; notify } =
        Xrpc.parse_body ctx.req input_of_yojson
      in
      let space = Common.parse_space uri in
      if Option.is_none (Kleidos.p256_of_did_key key) then
        Errors.invalid_request "credentialKey has to be a P-256 did:key" ;
      let%lwt _ = look_up ctx space in
      let%lwt did =
        match delegation_token with
        | None ->
            Lwt.return_none
        | Some token ->
            Lwt.map Option.some (verify_delegation ctx ~space:uri token)
      in
      (* that can take a while, so the space could have changed *)
      let%lwt signing_key, policy, space_rev = look_up ctx space in
      ( match policy with
      | Some policy when Space.Policy.allows_read policy space ~did ->
          ()
      | _ ->
          (* the same if the space exists, which is nobody else's business *)
          Store.space_not_found () ) ;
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
