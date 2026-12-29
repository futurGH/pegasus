(* what the authority of a space decides about it: its policy, and who its members are if
   the policy has a list of them.

   a policy can ask for both to be published to everyone who can read the space, as
   records in the authority's repo. so each change returns the writes that keep those in
   step, which have to be applied in the same transaction *)

module String_map = Mist.Lex.String_map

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

let publish_record (tx : Store.tx) space ~collection ~rkey wanted :
    Store.write list Lwt.t =
  let%lwt stored = Store.get_record_cid tx.conn space ~collection ~rkey in
  Lwt.return (Option.to_list (write_for ~collection ~rkey ~stored wanted))

let publish_policy tx space policy =
  publish_record tx space ~collection:Policy.policy_collection ~rkey:"self"
    ( if Policy.publishes_policy policy then Some (policy_record policy)
      else None )

(* [access] is none for someone who isn't a member anymore *)
let publish_member tx space policy ~did access =
  publish_record tx space ~collection:Policy.member_collection
    ~rkey:(rkey_of_member did)
    ( if Policy.publishes_members policy then Option.map member_record access
      else None )

(* everyone on the list at once, or no one *)
let publish_members (tx : Store.tx) space policy : Store.write list Lwt.t =
  let collection = Policy.member_collection in
  let%lwt records =
    Store.list_records ~collection ~with_data:false tx.conn space ~limit:max_int
  in
  let%lwt members =
    if Policy.publishes_members policy then
      Store.list_members tx.conn space ~limit:max_int
    else Lwt.return_nil
  in
  let start = String.length collection + 1 in
  let stored =
    List.to_seq records
    |> Seq.map (fun ({path; cid; _} : Store.record) ->
        (String.sub path start (String.length path - start), cid) )
    |> String_map.of_seq
  in
  let wanted =
    List.to_seq members
    |> Seq.map (fun (did, access) -> (rkey_of_member did, member_record access))
    |> String_map.of_seq
  in
  String_map.merge
    (fun rkey stored wanted -> write_for ~collection ~rkey ~stored wanted)
    stored wanted
  |> String_map.bindings |> List.map snd |> Lwt.return

(* changes *)

let create tx space policy : Store.write list Lwt.t =
  let%lwt () = Store.create_space tx space ~policy:(Policy.to_yojson policy) in
  publish_policy tx space policy

(* the list of members belongs to the policy that has one. it's gone once there's
   another kind of policy, and doesn't come back with the first *)
let update (tx : Store.tx) space policy : Store.write list Lwt.t =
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
  Lwt.return (policy_writes @ member_writes)

(* adds [members], or changes what they can do. if someone is on the list more than once,
   the last one counts *)
let put_members (tx : Store.tx) space members : Store.write list Lwt.t =
  let%lwt policy = get_policy_with_members tx.conn space in
  let%lwt writes =
    String_map.of_list members |> String_map.bindings
    |> Lwt_list.map_s (fun (did, access) ->
        let%lwt () = Store.put_member tx space ~did access in
        publish_member tx space policy ~did (Some access) )
  in
  Lwt.return (List.concat writes)

let remove_members (tx : Store.tx) space dids : Store.write list Lwt.t =
  let%lwt policy = get_policy_with_members tx.conn space in
  let%lwt writes =
    Lwt_list.map_s
      (fun did ->
        match%lwt Store.delete_member tx space ~did with
        | true ->
            publish_member tx space policy ~did None
        | false ->
            Lwt.return_nil )
      dids
  in
  Lwt.return (List.concat writes)
