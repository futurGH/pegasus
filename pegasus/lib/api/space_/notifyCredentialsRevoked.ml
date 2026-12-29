open Lexicons.Com.Atproto.Space.NotifyCredentialsRevoked.Main

module Store = Space.Store
module Token = Space.Token

let max_credentials = 100

(* they're chosen by the server that made them *)
let max_id_length = 512

(* each of them has to be remembered for an hour. for each space's authority, and for each
   account that they're sent to *)
let limit_credentials ~authority ~did credentials =
  List.iter
    (fun (key, max_points) ->
      Xrpc.consume_route_rate_limit
        ~name:(Printf.sprintf "%s-credentials-%d" nsid max_points)
        ~duration_ms:Util.Time.hour ~key ~max_points
        ~consume_points:(List.length credentials)
      |> ignore )
    [(authority, 10_000); (did, 20_000)]

(* the account that this is addressed to, which isn't certain to be true yet *)
let get_audience (ctx : Xrpc.context) : string =
  match
    Result.bind (Auth.Verifiers.parse_bearer ctx.req) (fun token ->
        Jwt.decode_jwt token )
  with
  | Error e ->
      Errors.auth_required e
  | Ok (_, payload) -> (
    match Yojson.Safe.Util.member "aud" payload with
    | `String audience ->
        List.hd (String.split_on_char '#' audience)
    | _ | (exception _) ->
        "" )

(* the authority of a space doesn't want these credentials to be accepted anymore. it
   says that to each server that has a repo in the space *)
let handler =
  Common.handler ~auth:Unauthenticated ~cache_control:"no-store"
    ~rate_limits:[Common.rate_limit_by_address] (fun ctx ->
      let%lwt {space= uri; credentials} =
        Xrpc.parse_body ctx.req input_of_yojson
      in
      let space = Common.parse_space uri in
      let {authority; _} : Util.Space_uri.space = space in
      if
        List.is_empty credentials
        || List.compare_length_with credentials max_credentials > 0
      then
        Errors.invalid_request
          (Printf.sprintf "there have to be between 1 and %d credentials"
             max_credentials ) ;
      List.iter
        (fun id ->
          if id = "" || String.length id > max_id_length then
            Errors.invalid_request "invalid credential id" )
        credentials ;
      let did = get_audience ctx in
      let is_here did =
        if Util.Syntax.is_did did then
          Lwt.map Option.is_some (Data_store.get_actor_by_identifier did ctx.db)
        else Lwt.return_false
      in
      let not_here () =
        Errors.forbidden
          "the token isn't for an account with a repo in the space"
      in
      let%lwt is_audience_here = is_here did in
      if not is_audience_here then not_here () ;
      let%lwt () =
        Common.assert_sent_by ctx ~nsid ~did:authority
          ~audiences:(Common.audiences_of_authority did)
      in
      let%lwt has_repo =
        let%lwt store = User_store.connect did in
        Store.read store (fun conn ->
            Lwt.map Option.is_some (Store.get_repo conn space) )
      in
      if not (has_repo || did = authority) then not_here () ;
      limit_credentials ~authority ~did credentials ;
      let%lwt () =
        Data_store.revoke_space_credentials ~space:uri credentials ctx.db
          ~until:
            (Util.Time.now_s () + Token.max_expiry_s + (2 * Token.clock_skew_s))
      in
      (* apps that registered with one of them aren't told about the space anymore *)
      let%lwt () =
        if%lwt is_here authority then
          let%lwt store = User_store.connect authority in
          Store.transact store (fun tx ->
              Store.delete_registrations_by_credential tx space credentials )
      in
      Dream.empty `OK )
