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

let consume_rate_limits kind ~did ~points =
  List.iter
    (fun name -> ignore (Xrpc.consume_shared_rate_limit ~name ~key:did ~points))
    [kind ^ "-hour"; kind ^ "-day"]

(* for methods that anyone can call, for each address *)
let rate_limit_by_address : Xrpc.rate_limit_rule =
  Route
    { duration_ms= 5 * Util.Time.minute
    ; points= 3000
    ; calc_key= None
    ; calc_points= None }

(* a cache must never give one account's answer to another *)
let handler ?(auth : Auth.Verifiers.t = Authorization) ?(rate_limits = [])
    ?(cache_control = "private") hdlr : Xrpc.init -> Dream.response Lwt.t =
  if Env.spaces_enabled then
    Xrpc.handler ~auth ~rate_limits (fun ctx ->
        let%lwt res = hdlr ctx in
        Dream.set_header res "Cache-Control" cache_control ;
        Dream.add_header res "Vary" "Authorization" ;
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

(* for methods that take space credentials *)
let read_handler hdlr = handler ~auth:SpaceRead hdlr

let respond ?headers json = Dream.json ?headers (Yojson.Safe.to_string json)

(* for pages with records, in bytes as they're stored. a page has fewer than it was
   asked for if they'd be larger than this together *)
let max_page_size = 2 * 1024 * 1024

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

(* the collection and rkey of a record *)
let split_path path =
  match String.split_on_char '/' path with
  | [collection; rkey]
    when Util.Syntax.is_nsid collection && Util.Syntax.is_record_key rkey ->
      Some (collection, rkey)
  | _ ->
      None

(* has to be called with each record on a page. others get their turn in between, since
   large records take a while *)
let pauses () : bytes option -> unit Lwt.t =
  let unpaused = ref 0 in
  fun data ->
    unpaused := !unpaused + Option.fold data ~none:0 ~some:Bytes.length ;
    if !unpaused < 65536 then Lwt.return_unit
    else (
      unpaused := 0 ;
      Lwt.pause () )

let record_to_yojson data =
  Mist.Lex.repo_record_to_yojson (Mist.Lex.of_cbor data)

(* for methods that change who is a member *)
let check_member_dids dids =
  let max_length = 100 in
  if List.length dids > max_length then
    Errors.invalid_request
      (Printf.sprintf "can't change more than %d members at once" max_length) ;
  List.iter
    (fun did ->
      if not (Util.Syntax.is_did did) then
        Errors.invalid_request ("invalid did: " ^ did) )
    dids

(* other servers *)

(* checks that [did] has sent this request, to one of [audiences]. finding that out can
   take a lookup, so everything that's faster to check should have been by then *)
let assert_sent_by (ctx : Xrpc.context) ~nsid ~did ~audiences : unit Lwt.t =
  let%lwt () =
    match Auth.Verifiers.parse_bearer ctx.req with
    | Error e ->
        Errors.auth_required e
    | Ok token ->
        Auth.verify_did_ownership ~nsid ~did ~audiences token
  in
  List.iter
    (fun (name, duration_ms, max_points) ->
      Xrpc.consume_route_rate_limit
        ~name:(nsid ^ "-" ^ name)
        ~duration_ms ~key:did ~max_points ~consume_points:1
      |> ignore )
    [("hour", Util.Time.hour, 1500); ("day", Util.Time.day, 10_000)] ;
  Lwt.return_unit

(* how others refer to the server that an account's spaces are on *)
let audiences_of_authority did = [did; Space.Token.audience_of_authority did]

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

let repo_not_found repo =
  Errors.invalid_request ~name:"RepoNotFound"
    ("could not find a repo for " ^ repo)

(* the address of someone who reads with a space credential, which is all that's known
   about them. none is the account itself *)
let reader_address (ctx : Xrpc.context) =
  match ctx.auth with
  | SpaceCredential _ ->
      Some (Util.request_ip ctx.req)
  | _ ->
      None

(* calls [f] with the store that has [repo], to read from it. that's for the account
   itself, and for those who the space's authority gave a credential. to anyone else,
   it's as if the account had no repo in the space. [not_found] is raised if the account
   isn't here *)
let with_repo ?(not_found = repo_not_found) (ctx : Xrpc.context) space ~repo
    (f : User_store.t -> 'a Lwt.t) : 'a Lwt.t =
  check_did repo ;
  match ctx.auth with
  | SpaceCredential credential ->
      (* the verifier has already checked this, but with its own look at the query *)
      if
        credential.space <> Space_uri.space_to_string space
        || credential.audience <> repo
      then
        Errors.invalid_request ~name:"InvalidCredential"
          "the space credential is for something else" ;
      let address = Util.request_ip ctx.req in
      Space.Turns.with_turn ~did:repo ~address (fun () ->
          match%lwt Data_store.get_actor_by_identifier repo ctx.db with
          | Some {deactivated_at= None; _} ->
              Lwt.bind (User_store.connect repo) f
          | Some _ ->
              Errors.invalid_request ~name:"RepoDeactivated"
                ("repository " ^ repo ^ " is deactivated")
          | None ->
              not_found repo )
  | _ ->
      let did = Auth.get_authed_did_exn ctx.auth in
      if repo <> did then repo_not_found repo ;
      assert_scope ctx space ReadOwnRepo ;
      Lwt.bind (User_store.connect did) f

(* writing *)

let transact (ctx : Xrpc.context) ~did f = Space.Changes.transact ~did ctx.db f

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

(* changes the settings of a space with [f] *)
let change_settings (ctx : Xrpc.context) space ~did
    (f : Store.tx -> Space.Settings.change Lwt.t) : unit Lwt.t =
  let%lwt _ =
    transact ctx ~did (fun tx ->
        let%lwt {writes; points; exclusions} = f tx in
        consume_rate_limits "space-write" ~did ~points ;
        consume_rate_limits "space-exclusion" ~did ~points:exclusions ;
        Store.apply_writes tx space writes )
  in
  request_kem_key ctx ~did ; Lwt.return_unit
