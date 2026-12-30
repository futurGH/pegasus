(* what the authority of a space knows about it as a STAR archive, which is how a space is
   moved to another server: its policy, what belongs to that, and who has written to it.
   what's in the repos isn't part of it, not even in the authority's own *)

let content_type = Archive.content_type

let meta_type = "atproto-space-meta"

let version = 1

type entry =
  | Member of string * Policy.access  (** if the policy has a list of them *)
  | Writer of Store.imported_writer

(* the three kinds of keys, which are in this order *)

let policy_key = "policy"

let member_prefix = Policy.member_collection ^ "/"

let writer_prefix = "writer/"

type section = Policy_section | State_section | Writer_section

let section_of key =
  if key = policy_key then Policy_section
  else if String.starts_with ~prefix:writer_prefix key then Writer_section
  else State_section

let without_prefix prefix key =
  if String.starts_with ~prefix key then
    Some (Str.string_after key (String.length prefix))
  else None

(* writing *)

let pair key (value : (string * Dag_cbor.value) list) : Star.pair =
  {key; value= Dag_cbor.encode (`Map (Dag_cbor.String_map.of_list value))}

(* what [read] returns pages of, and [cursor_of] is where the next one starts *)
let all_pages ~cursor_of (read : ?cursor:string -> limit:int -> unit -> _) :
    'a Lwt_seq.t =
  let limit = 1000 in
  let rec from cursor () =
    let%lwt page = read ?cursor ~limit () in
    let rest =
      if List.compare_length_with page limit < 0 then Lwt_seq.empty
      else from (Option.map cursor_of (Mist.Util.last page))
    in
    Lwt_seq.append (Lwt_seq.of_list page) rest ()
  in
  from None

(* the keys have to be in order, which isn't always the one of the dids: the colon before
   a port is escaped in a did, and there are characters between the two. there are hardly
   any members like that, so they're looked for first, and then each is put where it
   belongs *)
let members conn space : Star.pair Lwt_seq.t =
  let all () =
    all_pages ~cursor_of:fst (fun ?cursor ~limit () ->
        Store.list_members ?cursor conn space ~limit )
    |> Lwt_seq.map (fun (did, access) ->
        (did, Settings.rkey_of_member did, access) )
  in
  let is_out_of_order (did, rkey, _) = did <> rkey in
  let to_pair (_, rkey, ({read; write} : Policy.access)) =
    pair (member_prefix ^ rkey)
      [ ("$type", `String Policy.member_collection)
      ; ("read", `Boolean read)
      ; ("write", `Boolean write) ]
  in
  let rec merge moved rest () =
    match moved with
    | [] ->
        rest ()
    | ((_, rkey, _) as member) :: others -> (
      match%lwt rest () with
      | Lwt_seq.Cons (((_, next_rkey, _) as next), rest) when next_rkey < rkey
        ->
          Lwt.return (Lwt_seq.Cons (next, merge moved rest))
      | node ->
          Lwt.return
            (Lwt_seq.Cons (member, merge others (fun () -> Lwt.return node))) )
  in
  fun () ->
    let%lwt moved =
      Lwt_seq.filter is_out_of_order (all ()) |> Lwt_seq.to_list
    in
    let moved =
      List.sort (fun (_, a, _) (_, b, _) -> String.compare a b) moved
    in
    Lwt_seq.filter (fun member -> not (is_out_of_order member)) (all ())
    |> merge moved |> Lwt_seq.map to_pair
    |> fun members -> members ()

(* the ones that were removed aren't in it. there's no way to say that they were *)
let writers conn space : Star.pair Lwt_seq.t =
  all_pages
    ~cursor_of:(fun ({did; _} : Store.imported_writer) -> did)
    (fun ?cursor ~limit () ->
      Store.list_present_writers ?cursor conn space ~limit )
  |> Lwt_seq.map
       (fun ({did; repo_rev; data; space_rev} : Store.imported_writer) ->
         pair (writer_prefix ^ did)
           [ ("repoRev", `String repo_rev)
           ; ("data", `Bytes data)
           ; ("spaceRev", `String space_rev) ] )

(* reads from [conn] while it's being read itself, so all of that has to happen in one
   transaction *)
let write conn space : Star.stream Lwt.t =
  match%lwt Store.get_space conn space with
  | Some (Deleted _) | None ->
      Store.space_not_found ()
  | Some (Active {policy; _}) ->
      let meta =
        Dag_cbor.String_map.of_list
          [ ("$type", `String meta_type)
          ; ("ver", `Integer (Int64.of_int version))
          ; ("space", `String (Util.Space_uri.space_to_string space)) ]
      in
      let policy_pair : Star.pair =
        {key= policy_key; value= Dag_cbor.encode_yojson policy}
      in
      Lwt.return
        (Star.write meta
           (Lwt_seq.cons policy_pair
              (Lwt_seq.append (members conn space) (writers conn space)) ) )

(* reading. everything here raises Star.Parse_error if there's something wrong with the
   archive, or an entry in it that this server doesn't know. it could be about who can
   read the space. fields that it doesn't know are left out, like on other servers *)

(* the space that an archive is about, and the rest of it *)
let read (archive : Star.stream) :
    (Util.Space_uri.space * Star.pair Lwt_seq.t) Lwt.t =
  let%lwt meta, pairs = Star.read archive in
  let get name = Dag_cbor.String_map.find_opt name meta in
  match (get "$type", get "ver", get "space") with
  | Some (`String name), _, _ when name <> meta_type ->
      Star.fail "it isn't about a space, but %S" name
  | _, Some (`Integer ver), _ when ver <> Int64.of_int version ->
      Star.fail "version %Ld isn't supported" ver
  | Some _, Some (`Integer _), Some (`String uri) -> (
    match Util.Space_uri.parse_space uri with
    | Some space ->
        Lwt.return (space, pairs)
    | None ->
        Star.fail "invalid space" )
  | _ ->
      Star.fail "invalid metadata"

let parse_policy (value : Dag_cbor.value) : Policy.t =
  match Policy.of_yojson (Dag_cbor.to_yojson value) with
  | Ok policy ->
      policy
  | Error (Unsupported name) ->
      Errors.invalid_request ~name:"UnsupportedPolicy"
        ("this server doesn't support the policy " ^ name)
  | Error (Invalid reason) ->
      Star.fail "%s" reason

let parse_member rkey (value : Dag_cbor.value Dag_cbor.String_map.t) : entry =
  let did = Settings.did_of_rkey rkey in
  let get name = Dag_cbor.String_map.find_opt name value in
  match (get "$type", get "read", get "write") with
  | Some (`String name), Some (`Boolean read), Some (`Boolean write)
    when name = Policy.member_collection
         && Util.Syntax.is_did did
         && Settings.rkey_of_did did = Some rkey ->
      Member (did, {read; write})
  | _ ->
      Star.fail "invalid member: %S" rkey

(* revs go up to the year 2255, and each change of a space has to have a later one than
   the change before. nothing could change in one that's at the end. if half of the time
   is over, something is wrong with the rev *)
let last_rev = Mist.Tid.of_timestamp_us ~clockid:0 (Int64.shift_left 1L 52)

let parse_writer did (value : Dag_cbor.value Dag_cbor.String_map.t) : entry =
  let get name = Dag_cbor.String_map.find_opt name value in
  match (get "repoRev", get "data", get "spaceRev") with
  | Some (`String repo_rev), Some (`Bytes data), Some (`String space_rev)
    when Util.Syntax.is_did did && Mist.Tid.is_valid repo_rev
         && Mist.Tid.is_valid space_rev
         && space_rev < last_rev ->
      Writer {did; repo_rev; data; space_rev}
  | _ ->
      Star.fail "invalid writer: %S" did

(* also passes the policy and the members of a space on to [feed]. that's what decides who can
   use it, and it stays the same when somebody writes in it *)
let watch_rules feed (pairs : Star.pair Lwt_seq.t) : Star.pair Lwt_seq.t =
  Lwt_seq.map
    (fun (({key; value} : Star.pair) as pair) ->
      if section_of key <> Writer_section then (
        let feed_part part =
          let length = Bytes.create 8 in
          Bytes.set_int64_be length 0 (Int64.of_int (Bytes.length part)) ;
          feed length ;
          feed part
        in
        feed_part (Bytes.of_string key) ;
        feed_part value ) ;
      pair )
    pairs

(* the policy of a space, and everything else, which is only checked while it's read *)
let read_contents (pairs : Star.pair Lwt_seq.t) :
    (Policy.t * entry Lwt_seq.t) Lwt.t =
  let decode ({key; value} : Star.pair) =
    match Dag_cbor.decode_canonical value with
    | `Map map ->
        map
    | _ ->
        Star.fail "the value at %S isn't an object" key
    | exception Invalid_argument reason ->
        Star.fail "invalid value at %S: %s" key reason
  in
  match%lwt pairs () with
  | Lwt_seq.Cons ((({key; _} : Star.pair) as pair), rest)
    when section_of key = Policy_section ->
      let policy = parse_policy (`Map (decode pair)) in
      let parse (({key; _} : Star.pair) as pair) : entry =
        match
          ( policy
          , without_prefix member_prefix key
          , without_prefix writer_prefix key )
        with
        | _, _, Some did ->
            parse_writer did (decode pair)
        | Members _, Some rkey, _ ->
            parse_member rkey (decode pair)
        | _ ->
            Star.fail "%S isn't known" key
      in
      let rec check ~section ~previous pairs () =
        match%lwt pairs () with
        | Lwt_seq.Nil ->
            Lwt.return Lwt_seq.Nil
        | Cons ((({key; _} : Star.pair) as pair), rest) ->
            (* the sections aren't sorted by their keys, but each of them is *)
            let next = section_of key in
            if next < section || (next = section && key <= previous) then
              Star.fail "%S is there twice, or in the wrong place" key ;
            Lwt.return
              (Lwt_seq.Cons (parse pair, check ~section:next ~previous:key rest))
      in
      Lwt.return (policy, check ~section:Policy_section ~previous:key rest)
  | _ ->
      Star.fail "it doesn't start with the policy"
