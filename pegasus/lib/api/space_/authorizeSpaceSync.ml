open Lexicons.Com.Atproto.Space.AuthorizeSpaceSync
open Main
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

(* registering for notices *)

module Confirmation = Lexicons.Com.Atproto.Space.ConfirmRegistration.Main

let parse_registration ({endpoint; token} : notify) : Store.registration =
  let uri = Uri.of_string endpoint in
  if
    not
      ( Util.Syntax.is_public_url endpoint
      && Uri.userinfo uri = None
      && Uri.query uri = []
      && Uri.fragment uri = None )
  then Errors.invalid_request "notify.endpoint has to be an https url" ;
  if token = "" || String.length token > 512 then
    Errors.invalid_request "notify.token has to have between 1 and 512 bytes" ;
  {endpoint; token}

(* an address can only wait for this many apps at once, which can take a while *)
let max_confirming = 10

let confirming : (string, int) Hashtbl.t = Hashtbl.create 16

(* [f] is only called if there's room for it *)
let with_confirmation ~address f =
  let count () =
    Option.value (Hashtbl.find_opt confirming address) ~default:0
  in
  if count () >= max_confirming then
    raise
      (Rate_limiter.Rate_limit_exceeded
         { limit= max_confirming
         ; duration_ms= 1000
         ; remaining_points= 0
         ; ms_before_next= 1000
         ; consumed_points= max_confirming } ) ;
  Hashtbl.replace confirming address (count () + 1) ;
  Lwt.finalize f (fun () ->
      if count () <= 1 then Hashtbl.remove confirming address
      else Hashtbl.replace confirming address (count () - 1) ;
      Lwt.return_unit )

let not_confirmed reason =
  Errors.invalid_request ~name:"RegistrationNotConfirmed" reason

(* the registrations that were confirmed before. an app that can't be reached for a while
   has to ask again every few minutes, and shouldn't run out of points because of that *)
let confirmed : unit Ttl_cache.String_cache.t =
  Ttl_cache.String_cache.create
    ~max_size:(4 * 1024 * 1024)
    (7 * Util.Time.day) ()

(* that's 50 new ones a day for each address and space *)
let max_points = 500

let points_for_new = 10

(* asks the app at the endpoint whether it's the one that wants this. otherwise anyone
   could have requests sent there *)
let confirm (ctx : Xrpc.context) ~space ({endpoint; token} : Store.registration)
    : unit Lwt.t =
  let address = Util.request_network ctx.req in
  let key = String.concat " " [space; endpoint; token] in
  let was_confirmed = Ttl_cache.String_cache.get confirmed key <> None in
  let challenge =
    Uuidm.v4_gen (Random.State.make_self_init ()) () |> Uuidm.to_string
  in
  let%lwt answer =
    with_confirmation ~address (fun () ->
        let _ =
          Xrpc.consume_route_rate_limit ~name:(nsid ^ "-registrations")
            ~duration_ms:Util.Time.day
            ~key:(address ^ " " ^ space)
            ~max_points
            ~consume_points:(if was_confirmed then 1 else points_for_new)
        in
        Space.Remote.call ~endpoint ~nsid:Confirmation.nsid
          (Confirmation.input_to_yojson {space; token; challenge}) )
  in
  let refuse reason =
    Log.info (fun log ->
        log "%s didn't confirm that it wants to be told about a space: %s"
          (Space.Remote.host_of_endpoint endpoint)
          reason ) ;
    not_confirmed "the notify endpoint didn't confirm the registration"
  in
  match answer with
  | Rejected {reason; _} | Unavailable reason ->
      refuse reason
  | Accepted body -> (
    match
      Confirmation.output_of_yojson (Json_input.of_existing_string body)
    with
    | Ok {challenge= answered} when answered = challenge ->
        Ttl_cache.String_cache.set confirmed key () ;
        Lwt.return_unit
    | Ok _ ->
        refuse "wrong challenge"
    | Error _ | (exception _) ->
        refuse "invalid answer" )

let is_registered (space : Util.Space_uri.space) registration : bool Lwt.t =
  let%lwt store = User_store.connect space.authority in
  Store.read store (fun conn -> Store.has_registration conn space registration)

(* like [authorize]. an app that isn't allowed to read the space anymore isn't told about
   it from then on either. it's a different matter if that can't be found out *)
let authorize_app ctx space ~did ~client_id registration : found Lwt.t =
  try%lwt authorize ctx space ~did ~client_id
  with
  | Errors.InvalidRequestError (("SpaceNotFound" | "AppNotAuthorized"), _) as
    exn
  ->
    let%lwt () =
      if%lwt is_registered space registration then
        Space.Changes.delete_registrations space (fun tx ->
            let%lwt () = Store.delete_registration tx space registration in
            Lwt.return [registration] )
    in
    Lwt.reraise exn

(* returns the space's rev. the app is told about everything that comes after it *)
let register (ctx : Xrpc.context) (space : Util.Space_uri.space) ~credential
    registration : string option Lwt.t =
  let credential_id, expires_at = Space.Token.describe_credential credential in
  Common.transact ctx ~did:space.authority (fun tx ->
      let%lwt () =
        match%lwt Store.get_space tx.conn space with
        | Some (Active _) ->
            Lwt.return_unit
        | Some (Deleted _) | None ->
            Store.space_not_found ()
      in
      if%lwt
        Store.put_registration tx space registration ~credential_id
          ~expires_at:(expires_at * 1000) ~now:(!Space.Clock.now ())
      then Store.get_space_rev tx.conn space
      else not_confirmed "too many apps are registered for this space" )

let handler =
  Common.handler ~auth:Unauthenticated ~cache_control:"no-store"
    ~rate_limits:[Common.rate_limit_by_address] (fun ctx ->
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
      let registration = Option.map parse_registration notify in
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
        match registration with
        | None ->
            authorize ctx space ~did ~client_id
        | Some registration ->
            let authorize () =
              authorize_app ctx space ~did ~client_id registration
            in
            let%lwt found = authorize () in
            if%lwt is_registered space registration then Lwt.return found
            else
              let%lwt () = confirm ctx ~space:uri registration in
              (* that can take a while too *)
              authorize ()
      in
      match
        Space.Token.create_credential ~space:uri ~key
          ~signing_key:(Kleidos.parse_multikey_str signing_key)
          ()
      with
      | Ok credential ->
          let%lwt space_rev =
            match registration with
            | None ->
                Lwt.return space_rev
            | Some registration ->
                register ctx space ~credential registration
          in
          Common.respond (output_to_yojson {credential; space_rev})
      | Error reason ->
          Errors.internal_error ~msg:reason () )
