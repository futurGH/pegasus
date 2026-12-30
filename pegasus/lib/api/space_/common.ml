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
let handler ?(auth : Auth.Verifiers.t = Authorization) ?allow_deactivated
    ?(rate_limits = []) ?(cache_control = "private") hdlr :
    Xrpc.init -> Dream.response Lwt.t =
  if Env.spaces_enabled then
    Xrpc.handler ~auth ?allow_deactivated ~rate_limits (fun ctx ->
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

(* for methods that take space credentials. an account can always read what it has itself,
   since it may have to take that somewhere else *)
let read_handler hdlr = handler ~auth:SpaceRead ~allow_deactivated:true hdlr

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
      Some (Util.request_network ctx.req)
  | _ ->
      None

(* raises an exception if [repo] can't be read. it can be by the account itself, and by
   those who the space's authority gave a credential. to anyone else, it's as if the
   account had no repo in the space. [not_found] is raised if the account isn't here *)
let assert_can_read ?(not_found = repo_not_found) (ctx : Xrpc.context) space
    ~repo : unit Lwt.t =
  check_did repo ;
  match ctx.auth with
  | SpaceCredential credential -> (
      (* the verifier has already checked this, but with its own look at the query *)
      if
        credential.space <> Space_uri.space_to_string space
        || credential.audience <> repo
      then
        Errors.invalid_request ~name:"InvalidCredential"
          "the space credential is for something else" ;
      match%lwt Data_store.get_actor_by_identifier repo ctx.db with
      | Some {deactivated_at= None; _} ->
          Lwt.return_unit
      | Some _ ->
          Errors.invalid_request ~name:"RepoDeactivated"
            ("repository " ^ repo ^ " is deactivated")
      | None ->
          not_found repo )
  | _ ->
      let did = Auth.get_authed_did_exn ctx.auth in
      if repo <> did then repo_not_found repo ;
      assert_scope ctx space ReadOwnRepo ;
      Lwt.return_unit

(* calls [f] with the store that has [repo], to read from it *)
let with_repo ?not_found (ctx : Xrpc.context) space ~repo
    (f : User_store.t -> 'a Lwt.t) : 'a Lwt.t =
  let read () =
    let%lwt () = assert_can_read ?not_found ctx space ~repo in
    Lwt.bind (User_store.connect repo) f
  in
  match reader_address ctx with
  | Some address ->
      check_did repo ;
      Space.Turns.with_turn ~did:repo ~address read
  | None ->
      read ()

(* for Record_response. [find] says which record each key is for, like in
   [Store.read_records], and [view] what's sent for what was found *)

let read_records_with conn space ~find ~view ~always ~max_size keys =
  Store.read_records conn space (List.map find keys) ~always ~max_size
  |> Lwt.map (Record_response.view_all view keys)

(* this is for a request that has had its turn, and only goes on. that can be a while after
   it was accepted, so it's checked again. it's after the records were read, so that they're
   never newer than the check *)
let read_records (ctx : Xrpc.context) space ~repo ~find ~view :
    'key Record_response.read =
 fun ~on_start ~always ~max_size keys ->
  let%lwt () = assert_can_read ctx space ~repo in
  let%lwt store = User_store.connect repo in
  let%lwt entries =
    Store.read store (fun conn ->
        on_start () ;
        read_records_with conn space ~find ~view ~always ~max_size keys )
  in
  match%lwt
    Auth.Verifiers.space_read_again ~allow_deactivated:true
      {req= ctx.req; db= ctx.db} ctx.auth
  with
  | Ok auth ->
      let%lwt () = assert_can_read {ctx with auth} space ~repo in
      Lwt.return entries
  | Error e ->
      Lwt.fail e

(* for reads that take a while. raises an exception if they have to end, because the
   account was deleted, or deactivated and someone else is reading *)
let check_account (ctx : Xrpc.context) ~did : unit Lwt.t =
  match ctx.auth with
  | SpaceCredential _ ->
      Repository.assert_active ~did ctx.db
  | _ -> (
    match%lwt Data_store.get_actor_by_identifier did ctx.db with
    | Some _ ->
        Lwt.return_unit
    | None ->
        repo_not_found did )

(* writing *)

let transact (ctx : Xrpc.context) ~did f = Space.Changes.transact ~did ctx.db f

(* accounts from before spaces get their kem keys when they first use one, unless an admin
   was faster *)
let request_kem_key (ctx : Xrpc.context) ~did =
  Kem_backfill.request_soon ~did ctx.db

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

(* archives from other servers *)

let max_archive_size = ref Env.max_repo_import_size

(* in bytes. an archive costs one point, and another one for each time it has this many *)
let size_per_point = 1024 * 1024

(* what's in the body of a request. whoever sends it can take a while, but has to go on
   sending *)
let receive_archive (ctx : Xrpc.context) ~did : Star.stream =
  let read = Util.Http.body_reader ctx.req in
  let started_at = Unix.gettimeofday () in
  let too_slow () =
    Errors.invalid_request "it took too long to get the archive"
  in
  let rec from size () =
    if Unix.gettimeofday () -. started_at > !Space.Archive.max_duration then
      too_slow () ;
    match%lwt Lwt_unix.with_timeout !Space.Archive.max_stall read with
    | None ->
        Lwt.return Lwt_seq.Nil
    | Some chunk ->
        let next_size = size + String.length chunk in
        let points = (next_size / size_per_point) - (size / size_per_point) in
        if points > 0 then consume_rate_limits "space-import" ~did ~points ;
        Lwt.return (Lwt_seq.Cons (Bytes.unsafe_of_string chunk, from next_size))
    | exception Lwt_unix.Timeout ->
        too_slow ()
    | exception Util.Http.Client_gone ->
        Errors.invalid_request "the end of the archive is missing"
  in
  from 0

(* every request counts, whatever is in it. so apps can only make them if there's a space
   that they could be allowed to do this in, or any app could use up what their owner needs
   for moving *)
let count_import (ctx : Xrpc.context) ?authority ~did ops =
  ( match ctx.auth with
  | OAuth {scopes; _} ->
      List.iter
        (fun op ->
          if not (Scopes.allows_some_space ?authority scopes op) then
            Errors.auth_required ~name:"InsufficientScope"
              ( "scope doesn't allow "
              ^ Scopes.show_space_operation op
              ^ " in any space" ) )
        ops
  | _ ->
      () ) ;
  consume_rate_limits "space-import" ~did ~points:1

(* imports the archive that the account sends. [check] gets it as it arrives, has to read
   all of it, and returns what has to be done in a transaction. that gets the same
   archive again, because it isn't kept in the memory, and nobody can wait for whoever is
   sending it. it needs to be allowed to do [ops], in spaces of [authority] if there is one.
   [error] is for archives that something is wrong with *)
let import_archive (ctx : Xrpc.context) ?authority ~ops ~error
    (check : Star.stream -> (Star.stream -> Store.tx -> unit Lwt.t) Lwt.t) :
    Dream.response Lwt.t =
  let did = Auth.get_authed_did_exn ctx.auth in
  count_import ctx ?authority ~did ops ;
  match%lwt Data_store.get_actor_by_identifier did ctx.db with
  | None ->
      repo_not_found did
  | Some actor ->
      let%lwt () =
        try%lwt
          Space.Spool.with_file did ~for_app:(Auth.is_oauth ctx.auth)
            (fun file ->
              Util.Http.allow_body ctx.req ~max_size:!max_archive_size ;
              Util.Turns.(with_turn imports) ~owner:did
              @@ fun turn ->
              let%lwt save =
                receive_archive ctx ~did
                |> Util.Turns.while_reading turn
                |> Space.Spool.save file |> check
              in
              let save = save (Space.Spool.read file) in
              Space.Changes.import actor ctx.db (fun tx ->
                  let%lwt () = Auth.assert_sender_unchanged ctx.req in
                  save tx ) )
        with Star.Parse_error reason ->
          Errors.invalid_request ~name:error ("invalid archive: " ^ reason)
      in
      (* it can't be published before the account has moved *)
      if actor.deactivated_at = None then request_kem_key ctx ~did ;
      Dream.empty `OK

(* reads all of a part of an archive, to see if there's something wrong with it *)
let read_all part : unit Lwt.t =
  let unpaused = ref 0 in
  Lwt_seq.iter_s
    (fun _ ->
      incr unpaused ;
      if !unpaused mod 64 = 0 then Lwt.pause () else Lwt.return_unit )
    part
