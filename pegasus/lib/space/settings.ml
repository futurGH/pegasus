(* what the authority of a space decides about it: its policy, and who its members are if
   the policy has a list of them.

   a policy can ask for both to be published to everyone who can read the space, as
   records in the authority's repo. so each change comes with the writes that keep those
   in step, which have to be applied in the same transaction *)

module String_map = Mist.Lex.String_map

type change =
  { writes: Store.write list
  ; points: int
        (** what it costs. nothing if it only takes something away, since that always
            has to be possible. there's nothing to gain from doing that a lot, because
            whatever is taken away has to be given first *)
  ; exclusions: int
        (** how many people get on the list who can't do more than without that. they
            take up space, so there's a limit, but not the one for everything else *)
  }

let get_policy conn space : (Policy.t, Policy.error) result Lwt.t =
  match%lwt Store.get_space conn space with
  | Some (Active {policy; _}) ->
      Lwt.return (Policy.of_yojson policy)
  | Some (Deleted _) | None ->
      Store.space_not_found ()

(* for methods that only make sense for a policy with a list of members *)
let get_policy_with_members conn space : Policy.t Lwt.t =
  match%lwt get_policy conn space with
  | Ok (Members _ as policy) ->
      Lwt.return policy
  | Ok (Personal | Managed _) | Error _ ->
      Errors.invalid_request ~name:"PolicyMismatch"
        "the policy of this space doesn't have a list of members"

(* a member's record has their did as its key, which can't have the percent sign that
   comes before the port of a did:web. there's no other way to read one without it *)

let escaped_colon = Re.compile (Re.str "%3A")

let did_with_port = Util.Syntax.compile_re {|^(did:web:[^:]+):([0-9]+)$|}

let did_of_rkey rkey =
  Re.replace did_with_port rkey ~f:(fun groups ->
      Re.Group.get groups 1 ^ "%3A" ^ Re.Group.get groups 2 )

(* none for a did that couldn't be told from another one, or that's too long *)
let rkey_of_did did =
  let rkey = Re.replace_string escaped_colon ~by:":" did in
  if Util.Syntax.is_record_key rkey && did_of_rkey rkey = did then Some rkey
  else None

let rkey_of_member did =
  match rkey_of_did did with
  | Some rkey ->
      rkey
  | None ->
      Errors.invalid_request ("this did can't be a member of a space: " ^ did)

(* publishing *)

let policy_record policy : Mist.Lex.repo_record =
  let json = `Assoc [("policy", Policy.to_yojson policy)] in
  match Record.parse ~collection:Policy.policy_collection json with
  | Ok record ->
      record
  | Error e ->
      failwith ("invalid policy record: " ^ e)

let member_record ({read; write} : Policy.access) : Mist.Lex.repo_record =
  String_map.of_list [("read", `Boolean read); ("write", `Boolean write)]

(* the write that turns the [stored] record into [wanted], if they differ *)
let write_for ~collection ~rkey ~stored wanted : Store.write option =
  match (stored, wanted) with
  | None, None ->
      None
  | None, Some value ->
      Some (Create {collection; rkey; value})
  | Some _, None ->
      Some (Delete {collection; rkey})
  | Some cid, Some value ->
      if Cid.equal cid (fst (Store.encode ~collection value)) then None
      else Some (Update {collection; rkey; value})

(* the writes that make these records as they're [wanted], by their keys *)
let publish_records (tx : Store.tx) space ~collection wanted :
    Store.write list Lwt.t =
  let path rkey = collection ^ "/" ^ rkey in
  let%lwt stored =
    Store.get_record_cids tx.conn space
      (List.map (fun (rkey, _) -> path rkey) wanted)
  in
  Lwt.return
    (List.filter_map
       (fun (rkey, wanted) ->
         write_for ~collection ~rkey wanted
           ~stored:(String_map.find_opt (path rkey) stored) )
       wanted )

let publish_policy tx space policy =
  publish_records tx space ~collection:Policy.policy_collection
    [ ( "self"
      , if Policy.publishes_policy policy then Some (policy_record policy)
        else None ) ]

(* publishing a list, or taking it back, is a single commit. an account's other requests
   have to wait until that's done, which takes about a second for this many *)
let max_published_members = ref 50_000

let assert_can_publish_members conn space policy : unit Lwt.t =
  if not (Policy.publishes_members policy) then Lwt.return_unit
  else
    let%lwt count = Store.count_members conn space in
    if count > !max_published_members then
      Errors.invalid_request
        (Printf.sprintf
           "a list of more than %d members can't be published. this one would \
            have %d"
           !max_published_members count ) ;
    Lwt.return_unit

(* goes through everything that [read] returns pages of, with [f] for each page. the
   pages are sorted by a string. it's a list from the last one to the first *)
let map_pages ~read f : 'a list Lwt.t =
  let limit = 1000 in
  let rec go acc cursor =
    let%lwt page = read ?cursor ~limit () in
    let acc = List.rev_append (List.filter_map f page) acc in
    if List.compare_length_with page limit < 0 then Lwt.return acc
    else go acc (Option.map fst (Mist.Util.last page))
  in
  go [] None

(* everyone on the list at once, or no one *)
let publish_members (tx : Store.tx) space policy : Store.write list Lwt.t =
  let collection = Policy.member_collection in
  let%lwt () = assert_can_publish_members tx.conn space policy in
  let start = String.length collection + 1 in
  let unwanted = Hashtbl.create 16 in
  let%lwt stored =
    map_pages
      (fun (path, cid) ->
        let rkey = String.sub path start (String.length path - start) in
        Hashtbl.replace unwanted rkey cid ;
        Some rkey )
      ~read:(fun ?cursor ~limit () ->
        Store.list_records ~collection ?cursor ~with_data:false tx.conn space
          ~limit
        |> Lwt.map
             (List.map (fun ({path; cid; _} : Store.record) -> (path, cid))) )
  in
  let%lwt writes =
    if not (Policy.publishes_members policy) then Lwt.return_nil
    else
      map_pages
        (fun (did, access) ->
          let rkey = rkey_of_member did in
          let stored = Hashtbl.find_opt unwanted rkey in
          Hashtbl.remove unwanted rkey ;
          write_for ~collection ~rkey ~stored (Some (member_record access)) )
        ~read:(fun ?cursor ~limit () ->
          Store.list_members ?cursor tx.conn space ~limit )
  in
  List.fold_left
    (fun writes rkey ->
      if Hashtbl.mem unwanted rkey then
        Store.Delete {collection; rkey} :: writes
      else writes )
    (List.rev writes) stored
  |> Lwt.return

(* changes *)

let create tx space policy : change Lwt.t =
  let%lwt () = Store.create_space tx space ~policy:(Policy.to_yojson policy) in
  let%lwt writes = publish_policy tx space policy in
  Lwt.return {writes; points= 0; exclusions= 0}

(* what a space was like on the server that it's moving from takes the place of whatever
   is here. [writers] are sorted by their dids. see [Store.import_writers] for
   [keep_after] *)
let import ?keep_after (tx : Store.tx) space policy ~members ~writers
    ~latest_rev : change Lwt.t =
  let%lwt () = Store.import_space tx space ~policy:(Policy.to_yojson policy) in
  let%lwt () = Store.delete_members tx space in
  let%lwt () =
    Store.in_batches members ~max_length:1000 ~max_size:max_int
      ~size:(Fun.const 0)
    |> Lwt_seq.iter_s (Store.put_members tx space)
  in
  (* what the other server knew about a repo is what the repo's server had told it. nobody
     who writes to the space can be allowed to get in the way of moving it, so something
     that this server wouldn't have believed is left out, until they write again. if only
     their clock was wrong, they'd have to wait for that time before they're heard *)
  let writers =
    Lwt_seq.filter_map
      (fun (writer : Store.imported_writer) ->
        if Bytes.length writer.data <> Lthash.digest_length then None
        else if Clock.is_in_future writer.repo_rev then
          Some {writer with repo_rev= Mist.Tid.now ()}
        else Some writer )
      writers
  in
  let%lwt () =
    Store.import_writers ?keep_after tx space writers ~latest:latest_rev
  in
  let%lwt policy_writes = publish_policy tx space policy in
  let%lwt member_writes = publish_members tx space policy in
  Lwt.return {writes= policy_writes @ member_writes; points= 0; exclusions= 0}

(* the list of members belongs to the policy that has one. it's gone once there's
   another kind of policy, and doesn't come back with the first *)
let update (tx : Store.tx) space policy : change Lwt.t =
  let%lwt previous = get_policy tx.conn space in
  let%lwt () = Store.update_policy tx space ~policy:(Policy.to_yojson policy) in
  let%lwt () =
    match (previous, policy) with
    | Ok (Members _), Members _ ->
        Lwt.return_unit
    | _ ->
        Store.delete_members tx space
  in
  let%lwt policy_writes = publish_policy tx space policy in
  let%lwt member_writes =
    match previous with
    | Ok previous
      when Policy.publishes_members previous = Policy.publishes_members policy
      ->
        Lwt.return_nil
    | _ ->
        publish_members tx space policy
  in
  let points =
    match previous with
    | Ok before when Policy.only_takes_away ~before policy ->
        0
    | Error _ when policy = Personal ->
        0
    | _ ->
        (* there's a limit to what it costs, so that it's possible for any list *)
        2 + Int.min 1000 (List.length member_writes / 10)
  in
  Lwt.return {writes= policy_writes @ member_writes; points; exclusions= 0}

(* the repos of those who can't write anymore aren't part of the space from now on.
   its authority always can, whatever the list says.

   a new policy doesn't do this. someone who doesn't want more people to write to a space
   doesn't have to want everything gone that they wrote before *)
let remove_writers (tx : Store.tx) (space : Util.Space_uri.space) dids :
    unit Lwt.t =
  Store.remove_writers tx space
    (List.filter (fun did -> did <> space.authority) dids)

(* adds [members], or changes what they can do. if someone is on the list more than once,
   the last one counts *)
let put_members (tx : Store.tx) space members : change Lwt.t =
  let%lwt policy = get_policy_with_members tx.conn space in
  let members = String_map.bindings (String_map.of_list members) in
  let rkeys = List.map (fun (did, _) -> rkey_of_member did) members in
  let%lwt stored = Store.get_members tx.conn space (List.map fst members) in
  let points, exclusions =
    List.fold_left
      (fun (points, exclusions) (did, access) ->
        match String_map.find_opt did stored with
        | Some before when Policy.gives_more ~before access ->
            (points + 2, exclusions)
        | Some _ ->
            (points, exclusions)
        | None
          when Policy.gives_more access ~before:(Policy.default_access policy)
          ->
            (points + 2, exclusions)
        | None ->
            (points, exclusions + 1) )
      (0, 0) members
  in
  let%lwt () = Store.put_members tx space members in
  let%lwt () =
    remove_writers tx space
      (List.filter_map
         (fun (did, ({write; _} : Policy.access)) ->
           if write then None else Some did )
         members )
  in
  let%lwt () = assert_can_publish_members tx.conn space policy in
  let%lwt writes =
    if Policy.publishes_members policy then
      publish_records tx space ~collection:Policy.member_collection
        (List.map2
           (fun rkey (_, access) -> (rkey, Some (member_record access)))
           rkeys members )
    else Lwt.return_nil
  in
  Lwt.return {writes; points; exclusions}

let remove_members (tx : Store.tx) space dids : change Lwt.t =
  let%lwt policy = get_policy_with_members tx.conn space in
  let%lwt removed = Store.remove_members tx space dids in
  let%lwt () = remove_writers tx space removed in
  let%lwt writes =
    if Policy.publishes_members policy then
      publish_records tx space ~collection:Policy.member_collection
        (List.map (fun did -> (rkey_of_member did, None)) removed)
    else Lwt.return_nil
  in
  Lwt.return {writes; points= 0; exclusions= 0}
