(* what the endpoints for spaces share *)

module Store = Space.Store
module Scopes = Oauth.Scopes
module Space_uri = Util.Space_uri

let calc_key_did ctx = Some (Auth.get_authed_did_exn ctx.Xrpc.auth)

let rate_limits points : Xrpc.rate_limit_rule list =
  List.map
    (fun name ->
      Xrpc.Shared
        {name; calc_key= Some calc_key_did; calc_points= Some (fun _ -> points)} )
    ["space-write-hour"; "space-write-day"]

let consume_rate_limits ~did ~points =
  List.iter
    (fun name -> ignore (Xrpc.consume_shared_rate_limit ~name ~key:did ~points))
    ["space-write-hour"; "space-write-day"]

let handler ?(rate_limits = []) hdlr : Xrpc.init -> Dream.response Lwt.t =
  if Env.spaces_enabled then
    Xrpc.handler ~auth:Authorization ~rate_limits (fun ctx ->
        let%lwt res = hdlr ctx in
        (* a cache in between must never give one account's answer to another *)
        Dream.set_header res "Cache-Control" "private" ;
        Lwt.return res )
  else fun {req; db} ->
    match Dream.header req "atproto-proxy" with
    | Some _ ->
        (* another service can have them, like any method that isn't here *)
        Xrpc.service_proxy_handler db req
    | None ->
        Errors.exn_to_response
          (Errors.NotImplementedError
             "this server doesn't have spaces turned on" )

let respond json = Dream.json (Yojson.Safe.to_string json)

(* input *)

let parse_space uri : Space_uri.space =
  match Space_uri.parse_space uri with
  | Some space ->
      space
  | None ->
      Errors.invalid_request "invalid space"

let parse_limit ~default ~max = function
  | None ->
      default
  | Some limit when limit >= 1 && limit <= max ->
      limit
  | Some _ ->
      Errors.invalid_request
        (Printf.sprintf "limit has to be between 1 and %d" max)

(* some clients send an empty cursor for the first page *)
let parse_cursor parse = function
  | None | Some "" ->
      None
  | Some cursor -> (
    match parse cursor with
    | Some _ as parsed ->
        parsed
    | None ->
        Errors.invalid_request ~name:"InvalidCursor" "invalid cursor" )

let check_did repo =
  if not (Util.Syntax.is_did repo) then
    Errors.invalid_request "repo has to be a did"

let check_collection collection =
  if not (Util.Syntax.is_nsid collection) then
    Errors.invalid_request "invalid collection"

let check_rkey rkey =
  if not (Util.Syntax.is_record_key rkey) then
    Errors.invalid_request "invalid rkey"

let parse_cid cid : Cid.t =
  match Cid.of_string cid with
  | Ok cid ->
      cid
  | Error _ ->
      Errors.invalid_request "invalid cid"

let record_to_yojson data =
  Mist.Lex.repo_record_to_yojson (Mist.Lex.of_cbor data)

(* access *)

let space_match ({authority; space_type; skey} : Space_uri.space) op :
    Scopes.space_match =
  {authority; space_type; skey; op}

let assert_scope (ctx : Xrpc.context) space op =
  Auth.assert_space_scope ctx.auth (space_match space op)

(** what's done, and the collection *)
type write = Scopes.repo_action * string

let write_match space (action, collection) =
  space_match space (WriteRecord (action, collection))

(* what [assert_write] needs to know. this can take a while, so it can't be done in a
   transaction *)
let get_declared (ctx : Xrpc.context) space (writes : write list) =
  Auth.get_declared_collections ctx.auth (List.map (write_match space) writes)

let allows_write (ctx : Xrpc.context) space ~declared (write : write) =
  Auth.allows_space_scope ~declared ctx.auth (write_match space write)

let assert_write (ctx : Xrpc.context) space ~declared (write : write) =
  Auth.assert_space_scope ~declared ctx.auth (write_match space write)

let assert_writes ctx space (writes : write list) : unit Lwt.t =
  let%lwt declared = get_declared ctx space writes in
  List.iter (assert_write ctx space ~declared) writes ;
  Lwt.return_unit

(* for what only the authority of a space can do. its did *)
let assert_authority (ctx : Xrpc.context) (space : Space_uri.space) op : string
    =
  let did = Auth.get_authed_did_exn ctx.auth in
  assert_scope ctx space op ;
  if space.authority <> did then
    Errors.invalid_request ~name:"NotAuthorized"
      "only the account that a space belongs to can do this" ;
  did

(* everyone can only write to their own repo. its did *)
let assert_own_repo (ctx : Xrpc.context) repo : string =
  check_did repo ;
  let did = Auth.get_authed_did_exn ctx.auth in
  if repo <> did then
    Errors.forbidden "repo has to be the account that you're signed in to" ;
  did

(* the store that has [repo], to read from it. to anyone else, it's as if the account
   had no repo in the space *)
let open_repo (ctx : Xrpc.context) space ~repo : User_store.t Lwt.t =
  check_did repo ;
  let did = Auth.get_authed_did_exn ctx.auth in
  if repo <> did then
    Errors.invalid_request ~name:"RepoNotFound"
      ("could not find a repo for " ^ repo) ;
  assert_scope ctx space ReadOwnRepo ;
  User_store.connect did

(* writing *)

(* like Store.transact, but not for an account that was deactivated or deleted since
   the request was authorized *)
let transact (ctx : Xrpc.context) ~did (f : Store.tx -> 'a Lwt.t) : 'a Lwt.t =
  let%lwt store = User_store.connect did in
  Store.transact store (fun tx ->
      let%lwt () = Repository.assert_active ~did ctx.db in
      f tx )

(* others need an account's kem key to trust what it writes. ones from before spaces
   get theirs when they first use one, unless an admin was faster. the write is done
   by now, so nothing about this can make it fail or wait *)
let request_kem_key (ctx : Xrpc.context) ~did =
  Lwt.async (fun () ->
      try%lwt Kem_backfill.request ~did ctx.db
      with exn ->
        Log.err (fun log ->
            log "couldn't request a kem key for %s: %s" did
              (Printexc.to_string exn) ) ;
        Lwt.return_unit )
