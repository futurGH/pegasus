(* copying the spaces of an account that's moving here. which ones there are, and how far
   that has got, is in the account's database (see Space.Moving). so it doesn't matter
   when it's interrupted, or by whom it's continued *)

module Moving = Space.Moving
module Store = Space.Store
module Space_uri = Util.Space_uri

type context =
  { state: State.t
  ; actor: Data_store.Types.actor
  ; client: Hermes.client  (** for the old PDS *)
  ; db: Data_store.t
  ; store: User_store.t
  ; is_late: unit -> bool  (** nothing new is started then *) }

(* an account can move here more than once, and from different places *)
let move_id ~old_pds deactivated_at =
  Printf.sprintf "%s %d" old_pds (Option.value deactivated_at ~default:0)

let current_move ({old_pds; deactivated_at; _} : State.t) =
  move_id ~old_pds deactivated_at

let list_known store (state : State.t) : Moving.t list Lwt.t =
  Store.read store (fun conn -> Moving.list conn ~move:(current_move state))

let is_own ({authority; _} : Space_uri.space) ~did = authority = did

(* raises Remote_spaces.Not_unfinished. the account can't become active in the middle of a
   transaction of its store *)
let assert_unfinished (state : State.t) db : unit Lwt.t =
  match%lwt State.check_unfinished state db with
  | Ok _ ->
      Lwt.return_unit
  | Error _ ->
      Lwt.fail Remote_spaces.Not_unfinished

(* notes how far the move has got. another browser can have finished it in the meantime,
   and what it has noted last is what the person is told from then on *)
let write (state : State.t) db store f : unit Lwt.t =
  Store.transact store (fun ({conn; _} : Store.tx) ->
      let%lwt () = assert_unfinished state db in
      f conn )

(* the same once the account is active here, by whoever has finished the move *)
let write_at_the_end store f : unit Lwt.t =
  Store.transact store (fun ({conn; _} : Store.tx) -> f conn)

(* saves something that was copied. nothing may be replaced here once the account is
   active, or what was done with it since would be undone. another browser can have
   continued the same move in the meantime, which doesn't matter *)
let save {state; db; _} f : unit Lwt.t =
  let%lwt () = assert_unfinished state db in
  let%lwt store = User_store.connect state.did in
  Space.Changes.save ~tell_apps:false db store (fun tx ->
      let%lwt () = assert_unfinished state db in
      f tx )

(* one space *)

type error = Remote_spaces.error

(* [check] gets an archive as it arrives, and returns how to save it. that's called with
   the archive again, once all of it is there. everyone takes turns at this, but not while
   they're waiting for their old PDS *)
let copy_archive {actor; client; is_late; _} ~nsid ~params check
    (save : Star.stream -> 'a -> 'b Lwt.t) : ('b, error) Lwt_result.t =
  let owner = actor.did in
  Remote_spaces.with_attempts ~is_late
  @@ fun () ->
  Remote_spaces.fetch_archive client ~nsid ~params (fun archive ->
      Space.Spool.with_file owner (fun file ->
          Util.Turns.(with_turn imports) ~owner
          @@ fun turn ->
          let%lwt checked =
            Util.Turns.while_reading turn archive
            |> Space.Spool.save file |> check
          in
          save (Util.Temp_file.read file) checked ) )

let fetch_meta ctx ({listed= {uri; _}; _} : Moving.t) check save =
  copy_archive ctx check save ~nsid:"com.atproto.space.exportSpaceMeta"
    ~params:[("space", uri)]

let check_space space found =
  if found <> space then
    raise (Remote_spaces.Refused "Your current PDS sent a different space.")

(* everything about one of the account's own spaces, apart from what's in repos. returns
   whether something about it is new *)
let copy_meta ({state; _} as ctx) ({listed; copied; _} as known : Moving.t)
    space : (bool, error) Lwt_result.t =
  let uri = listed.uri in
  let hash = ref Digestif.SHA256.empty in
  let check archive =
    hash := Digestif.SHA256.empty ;
    Lwt_seq.map
      (fun chunk ->
        hash := Digestif.SHA256.feed_bytes !hash chunk ;
        chunk )
      archive
    |> Space.Import.check_meta
         ~keep_after:
           (* whoever wrote to it since then has told this server, and doesn't have to be
              known to the old one *)
           ( match (copied.local_space_rev, state.deactivated_at) with
           | Some rev, _ ->
               rev
           | None, Some time ->
               Mist.Tid.of_timestamp_ms ~clockid:0 (Int64.of_int time)
           | None, None ->
               "" )
         ~check_space:(check_space space)
  in
  fetch_meta ctx known check (fun archive (rules, save_archive) ->
      let meta = Digestif.SHA256.(get !hash |> to_hex) in
      let is_new = copied.meta <> Some meta in
      let%lwt () =
        if (not is_new) && copied.space_rev = listed.space_rev then
          Lwt.return_unit
        else
          save ctx (fun tx ->
              let%lwt () =
                if is_new then save_archive archive tx else Lwt.return_unit
              in
              let%lwt local_space_rev =
                if is_new then Store.get_space_rev tx.conn space
                else Lwt.return copied.local_space_rev
              in
              Moving.put_copied_meta tx.conn ~uri ~meta ~rules ~local_space_rev
                ~space_rev:listed.space_rev )
      in
      Lwt.return is_new )

(* the account's repo in a space isn't on the old PDS *)
let copy_missing_repo ({actor; store; _} as ctx) space ~uri : unit Lwt.t =
  let%lwt repo = Store.read store (fun conn -> Store.get_repo conn space) in
  save ctx (fun tx ->
      let%lwt () =
        (* what's in it can only be from an earlier stay *)
        if repo <> None && is_own space ~did:actor.did then
          Store.import_records tx space ~previous:None Lwt_seq.empty
            ~keep:Space.Policy.published_collections
          |> Lwt.map ignore
        else Lwt.return_unit
      in
      Moving.put_copied_repo tx.conn ~uri No_repo )

(* whether an archive has the account's repo in this space, and not an older state of it than
   what's known already *)
let check_commit {actor; _} ~is_listed ({listed; copied; _} : Moving.t) space :
    Space.Mac.commit -> Space_uri.space -> unit =
  let is_older rev = function
    | Moving.Repo {rev= known; _} ->
        Mist.Tid.is_valid known && rev < known
    | No_repo ->
        false
  in
  fun {repo; rev; _} found ->
    if repo <> actor.did || found <> space then
      raise
        (Remote_spaces.Refused "Your current PDS sent a different repository.") ;
    if
      (is_listed && is_older rev listed.repo)
      || Option.fold copied.repo ~none:false ~some:(is_older rev)
    then
      raise
        (Remote_spaces.Refused
           "Your current PDS sent an older copy than expected." )

let fetch_repo ctx ({listed= {uri; _}; _} : Moving.t) check save =
  copy_archive ctx check save ~nsid:"com.atproto.space.getRepo"
    ~params:[("space", uri); ("repo", ctx.actor.did)]

(* returns whether something in it is new *)
let copy_repo ({actor; _} as ctx) ~is_listed
    ({listed= {uri; repo; _}; copied; _} as known : Moving.t) space :
    (bool, error) Lwt_result.t =
  if is_listed && Moving.is_same_repo ~listed:repo ~copied:copied.repo then
    Lwt.return_ok false
  else
    match%lwt
      fetch_repo ctx known
        (Space.Import.check_repo
           ~check_commit:(check_commit ctx ~is_listed known space) )
        (fun archive (({rev; data; _} : Space.Mac.commit), save_archive) ->
          let found =
            Moving.Repo {rev; data= Some (Remote_spaces.encode data)}
          in
          let is_new =
            not (Moving.is_same_repo ~listed:found ~copied:copied.repo)
          in
          let%lwt () =
            if is_new then
              save ctx (fun tx ->
                  let%lwt _ = save_archive archive tx in
                  Moving.put_copied_repo tx.conn ~uri found )
            else Lwt.return_unit
          in
          Lwt.return is_new )
    with
    | Error Gone
      when repo = No_repo || ((not is_listed) && is_own space ~did:actor.did) ->
        let%lwt () = copy_missing_repo ctx space ~uri in
        Lwt.return_ok (copied.repo <> Some No_repo)
    | result ->
        Lwt.return result

(* copying a space replaces what's here from an earlier stay. that's wrong if it wasn't
   copied when the account left, and an app has only made a new one with the same name
   since. returns how much there is here and there if it looks like that. once the person was
   asked about it, only they can say that it's fine, also if an app has added something
   there since *)
let find_older_copy ({actor; store; _} as ctx) ~is_listed
    ({listed; copied; older_copy; must_ask; _} as known : Moving.t) space :
    ((Moving.size * Moving.size) option, error) Lwt_result.t =
  let open Lwt_result.Syntax in
  let is_own = is_own space ~did:actor.did in
  let is_decided, was_asked =
    match older_copy with
    | Some {choice= Some _; _} ->
        (true, true)
    | Some {choice= None; _} ->
        (false, true)
    | None ->
        (false, must_ask)
  in
  if (not is_listed) || is_decided || copied.repo <> None then
    Lwt.return_ok None
  else
    let%lwt here, data =
      Store.read store (fun conn ->
          let%lwt records, data =
            match%lwt Store.get_repo conn space with
            (* it's only replaced by a repo, or together with the space *)
            | Some {hash; _} when is_own || listed.repo <> No_repo ->
                let%lwt count =
                  Store.count_records conn space
                    ~except:Space.Policy.published_collections
                in
                let data = Remote_spaces.encode (Lthash.digest hash) in
                Lwt.return (count, Some data)
            | _ ->
                Lwt.return (0, None)
          in
          let%lwt members =
            if is_own && copied.meta = None then Store.count_members conn space
            else Lwt.return 0
          in
          Lwt.return ({Moving.records; members}, data) )
    in
    let has_same_records =
      match listed.repo with
      | Repo {data= Some _ as listed; _} ->
          listed = data
      | _ ->
          false
    in
    let count_records () =
      match listed.repo with
      | No_repo ->
          Lwt.return_ok 0
      | Repo _ when has_same_records ->
          Lwt.return_ok here.records
      | Repo _ ->
          fetch_repo ctx known
            (Space.Import.count_records
               ~check_commit:(check_commit ctx ~is_listed known space) )
            (fun _ count -> Lwt.return count)
    in
    let count_members () =
      if is_own then
        fetch_meta ctx known
          (Space.Import.count_members ~check_space:(check_space space))
          (fun _ count -> Lwt.return count)
      else Lwt.return_ok 0
    in
    (* there's nothing to lose if there's none here *)
    let count_if_needed here count =
      if here = 0 then Lwt.return_ok None
      else count () |> Lwt_result.map Option.some
    in
    let* records = count_if_needed here.records count_records in
    let* members = count_if_needed here.members count_members in
    let is_much_smaller here =
      Option.fold ~none:false ~some:(fun there ->
          Ops.is_much_smaller ~here ~there )
    in
    let would_replace =
      (here.records > 0 && not has_same_records) || here.members > 0
    in
    if
      is_much_smaller here.records records
      || is_much_smaller here.members members
      || (was_asked && would_replace)
    then
      (* the person wants to know all of it, though *)
      let count known count =
        match known with Some n -> Lwt.return_ok n | None -> count ()
      in
      let* records = count records count_records in
      let* members = count members count_members in
      Lwt.return_ok (Some (here, {Moving.records; members}))
    else Lwt.return_ok None

(* the last rev that the old PDS says it has, if that can be right *)
let find_rev rev =
  Option.bind rev (fun rev ->
      if Mist.Tid.is_valid rev && not (Space.Clock.is_in_future rev) then
        Some rev
      else None )

let get_repo_rev ({repo; _} : Moving.listed) =
  find_rev (match repo with Repo {rev; _} -> Some rev | No_repo -> None)

(* the account goes on with what it has here of a space, although the old PDS has another
   state of it. whoever knows that one has to notice *)
let renew_copy {actor; _} (tx : Store.tx) ({listed; copied; _} : Moving.t) space
    : unit Lwt.t =
  let%lwt () =
    if is_own space ~did:actor.did && copied.meta = None then
      let%lwt () =
        Store.renew_writers tx space ~latest:(find_rev listed.space_rev)
      in
      let%lwt rev = Store.get_space_rev tx.conn space in
      Moving.put_local_space_rev tx.conn ~uri:listed.uri rev
    else Lwt.return_unit
  in
  Store.renew_repo tx space ~previous:(get_repo_rev listed)

(* the person wants the copy that's here from an earlier stay *)
let keep_older_copy ctx ({listed; copied; _} as known : Moving.t) space :
    unit Lwt.t =
  if
    Moving.is_same_repo ~listed:listed.repo ~copied:copied.repo
    && listed.space_rev = copied.space_rev
  then Lwt.return_unit
  else
    save ctx (fun tx ->
        let%lwt () = renew_copy ctx tx known space in
        Moving.put_kept tx.conn listed )

(* the same for one that can't be copied, if there's something of it here *)
let keep_outdated_copy ({actor; store; _} as ctx)
    ({listed; copied; _} as known : Moving.t) : unit Lwt.t =
  match Space_uri.parse_space listed.uri with
  | Some space when Env.spaces_enabled ->
      let%lwt repo, space_rev =
        Store.read store (fun conn ->
            let%lwt repo = Store.get_repo conn space in
            let%lwt space_rev = Store.get_space_rev conn space in
            Lwt.return (repo, space_rev) )
      in
      let is_behind here there = here <> None && here < there in
      if
        is_behind
          (Option.map (fun ({rev; _} : Store.repo) -> rev) repo)
          (get_repo_rev listed)
        || is_own space ~did:actor.did
           && copied.meta = None
           && is_behind space_rev (find_rev listed.space_rev)
      then save ctx (fun tx -> renew_copy ctx tx known space)
      else Lwt.return_unit
  | _ ->
      Lwt.return_unit

let spaces_off = "This PDS doesn't have spaces turned on."

(* for readers who don't know the word, the same as on the page *)
let definition = "Spaces are where non-public data is stored."

let has_copy ({copied; _} : Moving.t) =
  copied.meta <> None
  || match copied.repo with None | Some No_repo -> false | Some _ -> true

(* what was copied, but was deleted on the old PDS since *)
let delete_copy ({actor; _} as ctx) ({listed; _} as known : Moving.t) :
    unit Lwt.t =
  save ctx (fun tx ->
      let%lwt () =
        match Space_uri.parse_space listed.uri with
        | Some space when has_copy known ->
            if is_own space ~did:actor.did then
              match%lwt Store.get_space tx.conn space with
              | Some (Active _) ->
                  Store.delete_space tx space |> Lwt.map ignore
              | _ ->
                  Lwt.return_unit
            else Store.forget_repo tx space
        | _ ->
            Lwt.return_unit
      in
      Moving.delete tx.conn ~uri:listed.uri )

type copying =
  | Unchanged
  | Changed  (** it's got something that wasn't there before *)
  | Older_copy of {here: Moving.size; there: Moving.size}
      (** the person has to say first which one to use *)

(* makes a space the same as on the old PDS, which might not list it anymore *)
let copy_space ({actor; _} as ctx) ~is_listed (known : Moving.t) :
    (copying, error) Lwt_result.t =
  let open Lwt_result.Syntax in
  match (Space_uri.parse_space known.listed.uri, known.older_copy) with
  | Some space, Some {choice= Some `Here; _} ->
      let%lwt () =
        if is_listed then keep_older_copy ctx known space else Lwt.return_unit
      in
      Lwt.return_ok Unchanged
  | _ when (not is_listed) && not (has_copy known) ->
      let%lwt () = delete_copy ctx known in
      Lwt.return_ok Unchanged
  | None, _ ->
      Lwt.return_error (Remote_spaces.failed "The space's address isn't valid.")
  | Some _, _ when not Env.spaces_enabled ->
      Lwt.return_error (Remote_spaces.failed spaces_off)
  | Some space, _ -> (
      let copy () =
        let* has_new_meta =
          if is_own space ~did:actor.did then copy_meta ctx known space
          else Lwt.return_ok false
        in
        let* has_new_records = copy_repo ctx ~is_listed known space in
        Lwt.return_ok
          ( if has_new_records || (has_new_meta && known.copied.meta = None) then
              Changed
            else Unchanged )
      in
      let* older_copy = find_older_copy ctx ~is_listed known space in
      match older_copy with
      | Some (here, there) ->
          Lwt.return_ok (Older_copy {here; there})
      | None -> (
        match%lwt copy () with
        | Error Gone when not is_listed ->
            let%lwt () = delete_copy ctx known in
            Lwt.return_ok Changed
        | result ->
            Lwt.return result ) )

(* all of them *)

type outcome =
  | All_copied  (** or the person chose to go on without those that aren't *)
  | Unfinished  (** there's more to do in the next request *)
  | Some_failed
  | Not_listed  (** it isn't known which ones there are *)

type result =
  { outcome: outcome
  ; spaces: State.spaces  (** what the state's one is from now on *)
  ; has_changed: bool
        (** something was copied that wasn't here before, apart from changes to what
            isn't in a repo *)
  ; gets_on: bool }

(* seconds until nothing new is started. other people wait for their turn, and browsers
   don't wait forever *)
let max_duration = ref 15.

(* the same for the last changes, which have to be copied in a single request. it's worth
   it to take longer for them, because the person has already entered their code *)
let max_last_duration = ref 30.

(* milliseconds for which nobody has to look again at a space that hasn't changed, if
   there's no time for that. only an account that has hundreds of them needs this. the list
   says whether something was written in a space, so what could be missed is a change of who
   can use it, which is looked at again in the end *)
let max_age = Util.Time.hour

(* how many requests in a row can get nowhere *)
let max_stalls = 3

(* one request at a time for each account *)
let copying = Util.Keyed_lock.create ()

let turns = Ops.Turns.create ~max:8 ()

let too_many_requests =
  "Your current PDS returned HTTP 429 (too many requests). Try again later."

let takes_too_long = "Requests to your current PDS took too long."

let is_unchanged ({listed; copied; problem; _} : Moving.t) =
  problem = None
  && Moving.is_same_repo ~listed:listed.repo ~copied:copied.repo
  && listed.space_rev = copied.space_rev

let is_own_one ~did ({listed; _} : Moving.t) =
  Space_uri.parse_space listed.uri
  |> Option.fold ~none:false ~some:(is_own ~did)

let is_failed ({problem; _} : Moving.t) = problem <> None

let has_failed ({is_accepted; _} as space : Moving.t) =
  is_failed space && not is_accepted

let is_undecided ({older_copy; _} : Moving.t) =
  match older_copy with Some {choice= None; _} -> true | _ -> false

(* the person wants the copy that's here from an earlier stay *)
let is_kept ({older_copy; _} : Moving.t) =
  match older_copy with Some {choice= Some `Here; _} -> true | _ -> false

(* whether everything that was in it when the old PDS last listed it is here *)
let is_here ({listed_at; checked_at; _} as space : Moving.t) =
  (not (is_failed space || is_undecided space))
  && checked_at > 0
  && (checked_at >= listed_at || is_unchanged space)

(* the person has chosen to go on without it. it's still tried again, but never waited
   for *)
let is_given_up ({is_accepted; _} as space : Moving.t) =
  is_failed space && is_accepted

(* how many have been copied, how many haven't because of a problem or a question, and how
   many of the problems the person has yet to hear about *)
let count_failed known =
  let count f = List.length (List.filter f known) in
  let left = count (fun space -> is_failed space || is_undecided space) in
  (List.length known - left, count is_undecided, count has_failed)

(* in seconds, for the list if spaces are off here. nothing depends on it then *)
let max_listing_duration_if_off = ref 5.

(* asks the old PDS which ones there are. returns when that was, which is after all of them
   were last checked, even if this server's clock has been set back since. also returns
   whether the old PDS doesn't know what spaces are *)
let list_spaces {state; client; db; store; is_late; _} :
    (int * bool, error) Lwt_result.t =
  let%lwt known = list_known store state in
  let now =
    List.fold_left
      (fun time ({checked_at; _} : Moving.t) -> max time (checked_at + 1))
      (Util.Time.now_ms ()) known
  in
  let put spaces =
    let%lwt () =
      write state db store (fun conn ->
          Moving.put_listed conn ~move:(current_move state) ~now spaces )
    in
    Lwt.return now
  in
  match%lwt
    if Env.spaces_enabled then Remote_spaces.list_spaces client ~is_late
    else
      Remote_spaces.list_spaces client
        ~is_late:(fun () -> true)
        ~max_duration:!max_listing_duration_if_off
  with
  | Error e ->
      Lwt.return_error e
  | Ok (Spaces spaces) ->
      let%lwt now = put spaces in
      Lwt.return_ok (now, false)
  | Ok No_spaces ->
      if List.exists has_copy known then
        Lwt.return_error
          (Remote_spaces.failed "Your current PDS no longer supports spaces.")
      else
        let%lwt now = put [] in
        Lwt.return_ok (now, true)

(* copies the ones that weren't looked at yet since the list from [since]. returns when to
   go on if there were too many requests, whether something was new, how many didn't fail,
   and whether one was listed that isn't there *)
let copy_listed ({state; client; db; store; is_late; _} as ctx) ~is_last ~since
    known =
  let wait_until = ref None and has_changed = ref false in
  let copied = ref 0 and is_gone = ref false in
  let pool = Lwt_pool.create 4 Lwt.return in
  let copy ({listed= {uri; _}; listed_at; checked_at; _} as space : Moving.t) =
    let now = max since (Util.Time.now_ms ()) in
    let write = write state db store in
    let put_problem reason =
      write (fun conn -> Moving.put_problem conn ~uri ~now reason)
    in
    let is_fresh = is_unchanged space && checked_at > now - max_age in
    match%lwt
      try%lwt copy_space ctx space ~is_listed:(listed_at >= since) with
      | Remote_spaces.Not_unfinished as exn ->
          Lwt.reraise exn
      | exn ->
          Lwt.return_error (Remote_spaces.describe client exn)
    with
    | Ok (Older_copy {here; there}) ->
        write (fun conn -> Moving.put_older_copy conn ~uri ~now ~here ~there)
    | Ok ((Unchanged | Changed) as result) ->
        incr copied ;
        if result = Changed then has_changed := true ;
        write (fun conn -> Moving.put_checked conn ~uri ~now)
    | Error (Wait_until time) ->
        wait_until := Some time ;
        Lwt.return_unit
    | Error (Failed {is_temporary= true; _}) when is_last && is_fresh ->
        Lwt.return_unit
    | Error Gone ->
        is_gone := true ;
        put_problem
          "The space is listed on your current PDS, but not found there."
    | Error (Failed {reason; _}) ->
        put_problem reason
  in
  let order (a : Moving.t) (b : Moving.t) =
    let key (space : Moving.t) =
      (is_given_up space, is_unchanged space, space.checked_at, space.listed.uri)
    in
    compare (key a) (key b)
  in
  let%lwt () =
    List.filter (fun ({checked_at; _} : Moving.t) -> checked_at < since) known
    |> List.sort order
    |> Lwt_list.iter_p (fun space ->
        Lwt_pool.use pool (fun () ->
            if !wait_until <> None || is_late () then Lwt.return_unit
            else copy space ) )
  in
  Lwt.return (!wait_until, !has_changed, !copied, !is_gone)

(* the ones that nobody has got to since the move was started again don't have a problem yet.
   as long as it isn't known if they're still on the old PDS, that's one. so is a question
   that nobody can answer anymore *)
let note_missing ?(can_answer = true) conn known : unit Lwt.t =
  let now = Util.Time.now_ms () in
  Lwt_list.iter_s
    (fun ({listed= {uri; _}; _} as space : Moving.t) ->
      let put_problem = Moving.put_problem conn ~uri ~now in
      if is_failed space || (is_here space && is_kept space) then
        Lwt.return_unit
      else if not Env.spaces_enabled then put_problem spaces_off
      else if is_here space || (can_answer && is_undecided space) then
        Lwt.return_unit
      else put_problem Moving.not_copied_yet )
    known

(* it can't be found out which spaces there are now. they can't be copied anyway if spaces
   are off here, so that's no reason to stop then. most servers don't have any yet, and not
   all of them have a good way to say so. the person is only asked about the ones that are
   known from before *)
let go_on_unlisted {state; db; store; _} (spaces : State.spaces) reason :
    result Lwt.t =
  let%lwt known = list_known store state in
  let%lwt () = write state db store (fun conn -> note_missing conn known) in
  let%lwt known = list_known store state in
  let copied, _, failed = count_failed known in
  let outcome, step, unlisted =
    if Env.spaces_enabled then (Not_listed, State.Blocked, Some reason)
    else if failed > 0 then (Some_failed, Blocked, None)
    else (All_copied, Copied, Some reason)
  in
  Lwt.return
    { outcome
    ; spaces=
        { spaces with
          step
        ; copied
        ; total= List.length known
        ; unlisted
        ; wait_until= 0 }
    ; has_changed= false
    ; gets_on= false }

let rec copy_all ({state; store; _} as ctx) ~is_last ~is_again : result Lwt.t =
  let {State.spaces; _} = state in
  let%lwt since =
    match spaces.step with
    | Copying {since} when not is_last ->
        Lwt.return_ok (since, spaces.is_unknown_there)
    | _ ->
        list_spaces ctx
  in
  match since with
  | Error _ when spaces.unlisted_accepted ->
      Lwt.return
        { outcome= All_copied
        ; spaces= {spaces with step= Copied}
        ; has_changed= false
        ; gets_on= false }
  | Error (Wait_until time) when Env.spaces_enabled ->
      Lwt.return
        { outcome= Unfinished
        ; spaces=
            {spaces with step= To_list; wait_until= int_of_float (ceil time)}
        ; has_changed= false
        ; gets_on= false }
  | Error e ->
      let reason =
        match e with
        | Failed {reason; _} ->
            reason
        | Wait_until _ ->
            too_many_requests
        | Gone ->
            "Your current PDS returned an unexpected response."
      in
      go_on_unlisted ctx spaces reason
  | Ok (since, is_unknown_there) ->
      let%lwt known = list_known store state in
      let%lwt wait_until, has_changed, copied, is_gone =
        copy_listed ctx ~is_last ~since known
      in
      let spaces =
        {spaces with unlisted= None; unlisted_accepted= false; is_unknown_there}
      in
      (* it can have been deleted since it was listed *)
      if is_gone && not is_again then
        let%lwt result =
          copy_all ~is_last ~is_again:true
            {ctx with state= {state with spaces= {spaces with step= To_list}}}
        in
        Lwt.return {result with has_changed= has_changed || result.has_changed}
      else
        let%lwt known = list_known store state in
        let left, done_ =
          List.partition
            (fun ({checked_at; _} : Moving.t) -> checked_at < since)
            known
        in
        let now = max since (Util.Time.now_ms ()) in
        let can_do_without space =
          is_given_up space
          || (is_last && is_unchanged space && space.checked_at > now - max_age)
        in
        let copied_ones, undecided, failed = count_failed done_ in
        let outcome =
          if not (List.for_all can_do_without left) then Unfinished
          else if undecided > 0 || failed > 0 then Some_failed
          else All_copied
        in
        Lwt.return
          { outcome
          ; has_changed
          ; gets_on= copied > 0
          ; spaces=
              { spaces with
                step=
                  ( match outcome with
                  | All_copied ->
                      Copied
                  | Unfinished ->
                      Copying {since}
                  | Some_failed | Not_listed ->
                      Blocked )
              ; copied= copied_ones
              ; total= List.length known
              ; wait_until=
                  ( match wait_until with
                  | Some time when outcome = Unfinished ->
                      int_of_float (ceil time)
                  | _ ->
                      0 ) } }

(* what's left has the problem that [reason] says *)
let give_up store db (state : State.t) reason : unit Lwt.t =
  match state.spaces.step with
  | Copying {since} ->
      let%lwt known = list_known store state in
      let now = max since (Util.Time.now_ms ()) in
      write state db store (fun conn ->
          Lwt_list.iter_s
            (fun ({listed= {uri; _}; checked_at; _} : Moving.t) ->
              if checked_at < since then
                Moving.put_problem conn ~uri ~now reason
              else Lwt.return_unit )
            known )
  | _ ->
      Lwt.return_unit

(* copies the account's spaces for a while. [is_last] is right before its identity is
   updated, to copy what has changed since the first time. raises
   Remote_spaces.Not_unfinished *)
let copy ~address ~is_last (state : State.t) client db : result Lwt.t =
  let did = state.did in
  Util.Keyed_lock.with_lock copying did
  @@ fun () ->
  Ops.Turns.take turns ~address
  @@ fun () ->
  let duration = if is_last then !max_last_duration else !max_duration in
  let until = Unix.gettimeofday () +. duration in
  let is_late () = Unix.gettimeofday () > until in
  match%lwt Ops.check_unfinished state db with
  | Error _ ->
      Lwt.fail Remote_spaces.Not_unfinished
  | Ok actor -> (
      let%lwt store = User_store.connect did in
      let ctx = {state; actor; client; db; store; is_late} in
      let%lwt result = copy_all ~is_last ~is_again:false ctx in
      let {outcome; spaces; gets_on; _} = result in
      let%lwt () =
        if is_last && outcome = All_copied then
          let%lwt known = list_known store state in
          Lwt_list.iter_s (keep_outdated_copy ctx) (List.filter is_failed known)
        else Lwt.return_unit
      in
      let stalled =
        if outcome = Unfinished && not gets_on then spaces.stalled + 1 else 0
      in
      let spaces = {spaces with stalled} in
      if stalled < max_stalls then Lwt.return {result with spaces}
      else
        let reason =
          if spaces.wait_until > 0 then too_many_requests else takes_too_long
        in
        match result.spaces.step with
        | Copying _ ->
            let%lwt () =
              give_up store db {state with spaces= result.spaces} reason
            in
            let spaces =
              {spaces with step= Blocked; stalled= 0; wait_until= 0}
            in
            Lwt.return {result with spaces; outcome= Some_failed}
        | _ ->
            go_on_unlisted ctx {spaces with stalled= 0} reason )

(* the person goes on without what hasn't been copied. it's an error if there's more of that
   by now than they were told, which another browser can have found out. that's for the page
   to show then. raises Remote_spaces.Not_unfinished *)
let accept_problems (state : State.t) db :
    (State.spaces, State.spaces) Lwt_result.t =
  let {State.spaces; _} = state in
  let is_unlisted = spaces.step = To_list || spaces.unlisted <> None in
  let explain otherwise =
    if spaces.wait_until > 0 then too_many_requests else otherwise
  in
  let%lwt store = User_store.connect state.did in
  let%lwt () =
    give_up store db state
      (explain "You continued the migration before the space was copied.")
  in
  let%lwt () =
    if is_unlisted then
      let%lwt known = list_known store state in
      write state db store (fun conn -> note_missing conn known)
    else Lwt.return_unit
  in
  let%lwt known = list_known store state in
  let copied, undecided, failed = count_failed known in
  let total = List.length known in
  let spaces = {spaces with wait_until= 0; stalled= 0} in
  (* nothing was said about any of them if none are known in this browser yet *)
  let is_expected =
    failed <= spaces.total - spaces.copied
    || (spaces.step = To_list && spaces.total = 0)
  in
  if undecided > 0 || not is_expected then
    let unlisted =
      if spaces.unlisted = None && is_unlisted then
        Some (explain takes_too_long)
      else spaces.unlisted
    in
    Lwt.return_error {spaces with step= Blocked; copied; total; unlisted}
  else
    let%lwt () = write state db store Moving.accept_problems in
    Lwt.return_ok
      { spaces with
        step= Copied
      ; unlisted= None
      ; unlisted_accepted= is_unlisted || spaces.unlisted_accepted }

(* the person has said which copy to use of some of the spaces that have an older one here.
   returns whether that's all of them. raises Remote_spaces.Not_unfinished *)
let choose_copies (state : State.t) client db choices : bool Lwt.t =
  let did = state.did in
  Util.Keyed_lock.with_lock copying did
  @@ fun () ->
  match%lwt State.check_unfinished state db with
  | Error _ ->
      Lwt.fail Remote_spaces.Not_unfinished
  | Ok actor ->
      let%lwt store = User_store.connect did in
      let ctx = {state; actor; client; db; store; is_late= Fun.const false} in
      let choose (space : Moving.t) =
        let uri = space.listed.uri in
        match (List.assoc_opt uri choices, Space_uri.parse_space uri) with
        | Some `Here, Some parsed ->
            keep_older_copy ctx space parsed
        | Some `There, _ ->
            write state db store (fun conn -> Moving.put_replaced conn ~uri)
        | _ ->
            Lwt.return_unit
      in
      let list_undecided () =
        list_known store state |> Lwt.map (List.filter is_undecided)
      in
      let%lwt undecided = list_undecided () in
      let%lwt () = Lwt_list.iter_s choose undecided in
      list_undecided () |> Lwt.map List.is_empty

(* a new move, or the same one from the start. what the person chose before doesn't count.
   [renewed] is for an account that's only known to be deactivated since another time now *)
let start_over ?(renewed : Ops.renewed option) ~did ~old_pds db : unit Lwt.t =
  (* it's missing if the move stopped right after the account was saved *)
  if Sys.file_exists (Util.Constants.user_db_filepath did) then
    let%lwt store = User_store.connect did in
    Store.transact store (fun {conn; _} ->
        match%lwt Data_store.get_actor_by_identifier did db with
        | Some {deactivated_at= Some _; _} ->
            let%lwt () =
              match renewed with
              | Some {before; now} ->
                  Moving.rename_move conn
                    ~before:(move_id ~old_pds (Some before))
                    ~now:(move_id ~old_pds (Some now))
              | None ->
                  Lwt.return_unit
            in
            Moving.start_over conn
        | _ ->
            Lwt.return_unit )
  else Lwt.return_unit

(* what the person is told *)

(* the account's own ones don't say whose they are *)
let name_space ~did ~db uri : string Lwt.t =
  match Space_uri.parse_space uri with
  | None ->
      Lwt.return
        ( if String.starts_with ~prefix:"?" uri then "an unknown space"
          else
            Util.Syntax.display_text ~max_length:200 uri
            |> Option.value ~default:"an unknown space" )
  | Some ({authority; space_type; skey} as space) ->
      let name = space_type ^ "/" ^ skey in
      if is_own space ~did then Lwt.return name
      else
        let%lwt owner = Oauth.Consent.name_account ~db authority in
        Lwt.return (Printf.sprintf "%s, owned by %s" name owner)

(* names some of them, and says how many more there are *)
let name_spaces ~did ~db ~max uris : (string list * int) Lwt.t =
  let shown = List.take max uris in
  let%lwt names = Lwt_list.map_p (name_space ~did ~db) shown in
  Lwt.return (names, List.length uris - List.length shown)

let uri_of ({listed= {uri; _}; _} : Moving.t) = uri

(* whether the person still has to say how to go on *)
let is_blocked (state : State.t) : bool Lwt.t =
  let%lwt store = User_store.connect state.did in
  let%lwt known = list_known store state in
  Lwt.return
    ( state.spaces.unlisted <> None
    || List.exists (fun space -> is_failed space || is_undecided space) known )

(* the ones that can't be copied, by the reason for that *)
let describe_problems (state : State.t) db :
    Frontend.MigratePage.space_problems Lwt.t =
  let did = state.did in
  let%lwt store = User_store.connect did in
  let%lwt known = list_known store state in
  let failed = List.filter is_failed known in
  let reasons =
    List.filter_map (fun ({problem; _} : Moving.t) -> problem) failed
    |> List.sort_uniq String.compare
  in
  let max_reasons = 5 in
  let%lwt groups =
    Lwt_list.map_s
      (fun reason ->
        let%lwt names, more =
          List.filter
            (fun ({problem; _} : Moving.t) -> problem = Some reason)
            failed
          |> List.map uri_of
          |> name_spaces ~did ~db ~max:5
        in
        Lwt.return {Frontend.MigratePage.reason; names; more} )
      (List.take max_reasons reasons)
  in
  Lwt.return
    { Frontend.MigratePage.failed= List.length failed
    ; total= List.length known
    ; unlisted= state.spaces.unlisted
    ; is_off= not Env.spaces_enabled
    ; groups
    ; has_more_groups= List.length reasons > max_reasons }

(* the ones for which the person has to say which copy to use, if there are any *)
let describe_older_copies (state : State.t) db :
    Frontend.MigratePage.older_spaces option Lwt.t =
  let did = state.did in
  let%lwt store = User_store.connect did in
  let%lwt known = list_known store state in
  match List.filter is_undecided known with
  | [] ->
      Lwt.return_none
  | undecided ->
      let max_shown = 10 in
      let%lwt copies =
        Lwt_list.map_s
          (fun ({older_copy; _} as space : Moving.t) ->
            let%lwt name = name_space ~did ~db (uri_of space) in
            let {Moving.here; there; _} = Option.get older_copy in
            let size {Moving.records; members} =
              {Frontend.MigratePage.records; members}
            in
            Lwt.return
              { Frontend.MigratePage.uri= uri_of space
              ; name
              ; here= size here
              ; there= size there } )
          (List.take max_shown undecided)
      in
      Lwt.return_some
        { Frontend.MigratePage.copies
        ; more= List.length undecided - List.length copies }

let count_spaces n = if n = 1 then "1 space" else Printf.sprintf "%d spaces" n

let list_names ~did ~db uris : string Lwt.t =
  let%lwt names, more = name_spaces ~did ~db ~max:5 uris in
  Lwt.return
    ( String.concat "; " names
    ^ if more > 0 then Printf.sprintf "; and %d more" more else "" )

let or_ignore what ~did ~default f =
  try%lwt f ()
  with exn ->
    Log.warn (fun log ->
        log "migration %s: failed to %s: %s" did what (Printexc.to_string exn) ) ;
    Lwt.return default

(* everything here that belongs to the account, or that it has a repo in. it can be from
   an earlier stay *)
let list_local store : Space_uri.space list Lwt.t =
  let limit = 1000 in
  let rec go acc cursor =
    let%lwt page =
      Store.read store (fun conn -> Store.list_spaces ?cursor conn ~limit)
    in
    let uris = List.map (fun ({uri; _} : Store.listed_space) -> uri) page in
    let acc =
      List.rev_append (List.filter_map Space_uri.parse_space uris) acc
    in
    if List.length page < limit then Lwt.return (List.rev acc)
    else go acc (Mist.Util.last uris)
  in
  go [] None

(* the ones that this move has nothing to do with. the person can have deleted some of them
   on the old PDS, or that was another one with the same name. so they decide what happens
   with those *)
let list_kept store (known : Moving.t list) : Space_uri.space list Lwt.t =
  let uris = Hashtbl.create 16 in
  List.iter
    (fun ({listed; _} : Moving.t) -> Hashtbl.replace uris listed.uri ())
    known ;
  list_local store
  |> Lwt.map
       (List.filter (fun space ->
            not (Hashtbl.mem uris (Space_uri.space_to_string space)) ) )

(** what's known about spaces that aren't the same on both servers *)
type left =
  { is_complete: bool  (** nothing in them is only on the old PDS *)
  ; notices: string list }

(* what the person has to know about access to their own spaces *)
let describe_access ~did ~db (left : Moving.left list) : string list Lwt.t =
  let describe access say =
    match
      List.filter_map
        (fun ({uri; access= found; _} : Moving.left) ->
          if found = Some access then Some uri else None )
        left
    with
    | [] ->
        Lwt.return_none
    | uris ->
        let%lwt names = list_names ~did ~db uris in
        let one = List.length uris = 1 in
        let which =
          if one then "one of your spaces"
          else Printf.sprintf "%d of your spaces" (List.length uris)
        in
        Lwt.return_some (say ~one ~which ~names)
  in
  (* pegasus has no page for them, so that's done in an app *)
  let app ~one = if one then "app" else "apps" in
  let%lwt changed =
    describe Moving.Changed (fun ~one ~which ~names ->
        Printf.sprintf
          "The members or settings of %s changed on your old PDS after %s \
           copied, and %s on this PDS: %s. Check %s members and settings in \
           the %s you use %s with. Until you fix them, anyone you removed \
           there can still use %s, and anyone you added there may not be able \
           to."
          which
          (if one then "it was" else "they were")
          (if one then "that change isn't" else "those changes aren't")
          names
          (if one then "its" else "their")
          (app ~one)
          (if one then "it" else "them")
          (if one then "it" else "those spaces") )
  in
  let%lwt unchecked =
    describe Moving.Unchecked (fun ~one ~which ~names ->
        Printf.sprintf
          "Failed to check whether the members and settings of %s match those \
           on your old PDS: %s. If you removed anyone there, check that \
           they're removed on this PDS too, in the %s you use %s with; \
           otherwise they can still use %s."
          which names (app ~one)
          (if one then "it" else "those spaces")
          (if one then "it" else "those spaces") )
  in
  let%lwt gone =
    describe Moving.Gone (fun ~one ~which ~names ->
        Printf.sprintf
          "%s deleted on your old PDS after %s copied, but %s still on this \
           PDS and can still be used: %s. If you deleted %s there, delete %s \
           here too, in the %s you use %s with."
          (String.capitalize_ascii which ^ if one then " was" else " were")
          (if one then "it was" else "they were")
          (if one then "it's" else "they're")
          names
          (if one then "it" else "them")
          (if one then "it" else "them")
          (app ~one)
          (if one then "it" else "them") )
  in
  Lwt.return (List.filter_map Fun.id [changed; unchecked; gone])

let read_left ~did db : left Lwt.t =
  let%lwt store = User_store.connect did in
  let%lwt left = Store.read store Moving.list_left in
  let failed =
    List.filter_map
      (fun ({uri; is_failed; _} : Moving.left) ->
        if is_failed then Some uri else None )
      left
  in
  let%lwt failed_notice =
    if List.is_empty failed then Lwt.return_nil
    else
      let%lwt names = list_names ~did ~db failed in
      let count = List.length failed in
      Lwt.return
        [ Printf.sprintf "%s %s fully copied from your old PDS: %s."
            (count_spaces count)
            (if count = 1 then "wasn't" else "weren't")
            names ]
  in
  let%lwt access_notices = describe_access ~did ~db left in
  Lwt.return
    { is_complete=
        List.for_all
          (fun ({is_failed; access; _} : Moving.left) ->
            (not is_failed) && (access = None || access = Some Gone) )
          left
    ; notices= failed_notice @ access_notices }

let unknown_left =
  { is_complete= false
  ; notices= ["Failed to check whether all data in your spaces is on this PDS."]
  }

(* for someone who comes back to the page after the move *)
let describe_left ~did db : left Lwt.t =
  or_ignore "look up the spaces that weren't copied" ~did ~default:unknown_left
  @@ fun () -> read_left ~did db

(* once the account is active here. nothing in a repo is copied anymore then, because that
   would undo what was done here *)

(* right before that, by whoever has the account's lock. if the server is stopped before it
   can look everything up once more, the person is told what it couldn't find out *)
let expect_end (state : State.t) : unit Lwt.t =
  let%lwt store = User_store.connect state.did in
  Util.Sqlite.transaction ~immediate:true store.db (fun conn ->
      let move = current_move state in
      let%lwt known = Moving.list conn ~move in
      let%lwt () = note_missing conn known ~can_answer:false in
      if Env.spaces_enabled then Moving.expect_access_check conn ~move
      else Lwt.return_unit )

(** whether something was written on the old PDS that isn't here, as far as it says *)
type last_changes = Up_to_date | Behind | Unknown of {has_spaces: bool}

(** what there is to say about the spaces when the account has moved *)
type summary =
  { is_complete: bool  (** nothing in them is only on the old PDS *)
  ; notices: string list
  ; last_changes: last_changes  (** which the notices don't mention *)
  ; copied: Moving.t list  (** the account's own ones that were *) }

(* [own] and [others] are how many have moved, and out of how many. the second ones belong to
   other accounts, and this one has a repo in them *)
let describe_moved ~own ~others =
  let own =
    match own with
    | 0, _ ->
        None
    | 1, 1 ->
        Some "Your space has been copied to this PDS too"
    | moved, all when moved = all ->
        Some
          (Printf.sprintf "Your %d spaces have been copied to this PDS too"
             moved )
    | moved, all ->
        Some
          (Printf.sprintf "%d of your %d spaces %s been copied to this PDS too"
             moved all
             (if moved = 1 then "has" else "have") )
  in
  let others =
    match others with
    | 0, _ ->
        None
    | 1, 1 ->
        Some "your records in 1 space owned by another account"
    | moved, all when moved = all ->
        Some
          (Printf.sprintf "your records in %d spaces owned by other accounts"
             moved )
    | moved, all ->
        Some
          (Printf.sprintf
             "your records in %d of %d spaces owned by other accounts" moved all )
  in
  match (own, others) with
  | None, None ->
      None
  | Some own, None ->
      Some (own ^ ".")
  | None, Some others ->
      Some
        (String.capitalize_ascii others ^ " have been copied to this PDS too.")
  | Some own, Some others ->
      Some (Printf.sprintf "%s, and so have %s." own others)

(* only waits for a bad connection to the old PDS for as long as its answer is worth. none if
   it doesn't say it, and that matters *)
let list_at_the_end ({spaces; _} : State.t) client known :
    Moving.listed list option Lwt.t =
  let is_off = not Env.spaces_enabled in
  if spaces.is_unknown_there || (is_off && spaces.unlisted <> None) then
    Lwt.return_some []
  else
    let max_duration = if is_off then !max_listing_duration_if_off else 15. in
    let until = Unix.gettimeofday () +. max_duration in
    let is_late () = Unix.gettimeofday () > until in
    match%lwt Remote_spaces.list_spaces client ~is_late ~max_duration with
    | Ok (Spaces spaces) ->
        Lwt.return_some spaces
    | Ok No_spaces when not (List.exists has_copy known) ->
        Lwt.return_some []
    | Ok No_spaces | Error _ ->
        Lwt.return (if is_off then Some [] else None)

(* in seconds, for looking at all of them once more *)
let max_last_look = ref 15.

(* whether the account's own spaces have the same rules and members on the old PDS as when
   they were copied. the list doesn't show that *)
let compare_rules client spaces : (Moving.t * Moving.access option) list Lwt.t =
  let until = Unix.gettimeofday () +. !max_last_look in
  let has_stopped = ref false in
  let is_late () = !has_stopped || Unix.gettimeofday () > until in
  let read ({listed= {uri; _}; _} : Moving.t) () =
    Remote_spaces.fetch_archive client ~nsid:"com.atproto.space.exportSpaceMeta"
      ~params:[("space", uri)]
      (Space.Import.read_rules ~check_space:(fun space ->
           if Space_uri.space_to_string space <> uri then
             raise
               (Remote_spaces.Refused "Your current PDS sent a different space.") )
      )
  in
  let compare_one ({copied; _} as space : Moving.t) =
    (* without a copy from this move, what's here is still from an earlier stay *)
    if is_late () || copied.meta = None then Lwt.return_some Moving.Unchecked
    else
      match%lwt
        Lwt_unix.with_timeout
          (until -. Unix.gettimeofday ())
          (fun () -> Remote_spaces.with_attempts ~is_late (read space))
      with
      | Ok rules ->
          Lwt.return
            (if Some rules = copied.rules then None else Some Moving.Changed)
      | Error Gone ->
          Lwt.return_some Moving.Gone
      | Error (Wait_until _) ->
          has_stopped := true ;
          Lwt.return_some Moving.Unchecked
      | Error (Failed _) ->
          Lwt.return_some Moving.Unchecked
      | exception Lwt_unix.Timeout ->
          Lwt.return_some Moving.Unchecked
  in
  let pool = Lwt_pool.create 8 Lwt.return in
  Lwt_list.map_p
    (fun space ->
      let%lwt access = Lwt_pool.use pool (fun () -> compare_one space) in
      Lwt.return (space, access) )
    spaces

(* the ones that are here from an earlier stay, and that this move has nothing to do with *)
let describe_kept ~did ~db store known : string list Lwt.t =
  if not Env.spaces_enabled then Lwt.return_nil
  else
    let%lwt kept = list_kept store known in
    let own, others = List.partition (is_own ~did) kept in
    let describe spaces say =
      if List.is_empty spaces then Lwt.return_none
      else
        let%lwt names =
          list_names ~did ~db (List.map Space_uri.space_to_string spaces)
        in
        let count = List.length spaces in
        Lwt.return_some (say ~one:(count = 1) ~count ~names)
    in
    let%lwt own =
      describe own (fun ~one ~count ~names ->
          Printf.sprintf
            "%s from when your account was on this PDS before %s on your old \
             PDS, and %s still here: %s. If you deleted %s there, delete %s \
             here too, in the %s you use %s with."
            (count_spaces count)
            (if one then "wasn't" else "weren't")
            (if one then "is" else "are")
            names
            (if one then "it" else "any of them")
            (if one then "it" else "the same ones")
            (if one then "app" else "apps")
            (if one then "it" else "them") )
    in
    (* the person can't delete those, but what they wrote there *)
    let%lwt others =
      describe others (fun ~one ~count ~names ->
          Printf.sprintf
            "Your records in %s, from when your account was on this PDS \
             before, weren't on your old PDS and are still here: %s. If you \
             deleted them there, delete them here too, in the app you posted \
             them with."
            ( count_spaces count
            ^
            if one then " owned by another account"
            else " owned by other accounts" )
            names )
    in
    Lwt.return (List.filter_map Fun.id [own; others])

let summarize (state : State.t) client db : summary Lwt.t =
  let did = state.did in
  or_ignore "sum up what happened to the spaces" ~did
    ~default:
      { is_complete= false
      ; notices= unknown_left.notices
      ; last_changes= Up_to_date
      ; copied= [] }
  @@ fun () ->
  let%lwt store = User_store.connect did in
  let%lwt known = list_known store state in
  let done_ = List.filter (fun space -> not (is_failed space)) known in
  (* the old PDS lists the ones of others that the account has no repo in too *)
  let own, written_in =
    List.partition (is_own_one ~did) known
    |> fun (own, others) ->
    ( own
    , List.filter
        (fun ({copied; _} as space : Moving.t) ->
          is_failed space || copied.repo <> Some No_repo )
        others )
  in
  let count_moved spaces =
    (* going back to an older copy isn't copying it. those are counted in the total, and
       said separately *)
    let moved =
      List.filter (fun space -> not (is_failed space || is_kept space)) spaces
      |> List.length
    in
    ( moved
    , if List.exists (fun space -> is_failed space || is_kept space) spaces then
        List.length spaces
      else moved )
  in
  let kept_notice =
    match
      List.filter
        (fun space -> is_kept space && not (is_failed space))
        (own @ written_in)
    with
    | [] ->
        None
    | kept ->
        Some
          (Printf.sprintf "You chose the older copy on this PDS for %s."
             (count_spaces (List.length kept)) )
  in
  let%lwt listed, compared =
    Lwt.both
      (list_at_the_end state client known)
      (compare_rules client
         (List.filter (fun ({access; _} : Moving.t) -> access <> None) known) )
  in
  let is_listed uri =
    List.exists (fun (space : Moving.listed) -> space.uri = uri)
  in
  let%lwt () =
    write_at_the_end store (fun conn ->
        Lwt_list.iter_s
          (fun (space, access) ->
            let uri = uri_of space in
            let access =
              match (access, listed) with
              | Some Moving.Gone, Some listed when is_listed uri listed ->
                  Some Moving.Unchecked
              | _ ->
                  access
            in
            Moving.put_access conn ~uri access )
          compared )
  in
  let is_known_as_listed =
    let states = Hashtbl.create 16 in
    List.iter
      (fun (space : Moving.t) -> Hashtbl.replace states (uri_of space) space)
      known ;
    fun ({uri; repo; _} : Moving.listed) ->
      match Hashtbl.find_opt states uri with
      | None ->
          false
      | Some {copied; problem; _} ->
          problem <> None
          || Moving.is_same_repo ~listed:repo ~copied:copied.repo
  in
  let last_changes =
    match listed with
    | Some listed ->
        if List.for_all is_known_as_listed listed then Up_to_date else Behind
    (* the person knows that already *)
    | None when state.spaces.unlisted_accepted ->
        Up_to_date
    | None ->
        Unknown {has_spaces= not (List.is_empty known)}
  in
  let%lwt left = read_left ~did db in
  let%lwt kept_notices = describe_kept ~did ~db store known in
  let unlisted_start =
    "Failed to check whether your account has spaces on your old PDS. "
    ^ definition
    ^ " If you've never used an app with spaces, your account has none."
  in
  let unlisted_notice =
    if
      (not Env.spaces_enabled)
      && state.spaces.unlisted <> None
      && List.is_empty known
    then
      Some
        ( unlisted_start
        ^ " If it has any, they weren't copied, because this PDS doesn't have \
           spaces turned on." )
    else if not state.spaces.unlisted_accepted then None
    else if List.is_empty known then
      Some (unlisted_start ^ " If it has any, they weren't copied.")
    else
      Some
        "Failed to check your spaces on your old PDS for changes that aren't \
         on this PDS."
  in
  Lwt.return
    { is_complete=
        left.is_complete && last_changes = Up_to_date
        && not state.spaces.unlisted_accepted
    ; notices=
        ( match
            List.filter_map Fun.id
              [ describe_moved ~own:(count_moved own)
                  ~others:(count_moved written_in)
              ; kept_notice ]
          with
          | [] ->
              []
          | sentences ->
              [String.concat " " sentences] )
        @ left.notices
        @ Option.to_list unlisted_notice
        @ kept_notices
    ; last_changes
    ; copied=
        List.filter
          (fun ({copied; _} as space : Moving.t) ->
            copied.meta <> None && is_own_one ~did space )
          done_ }

(* who has written to one of the account's own spaces since it was copied, as far as the
   old PDS was told *)
let list_new_writers client ({listed; copied; _} : Moving.t) :
    (Store.imported_writer list, error) Lwt_result.t =
  Remote_spaces.fetch_archive client ~nsid:"com.atproto.space.exportSpaceMeta"
    ~params:[("space", listed.uri)]
    (fun archive ->
      let%lwt _, pairs = Space.Meta_archive.read archive in
      let%lwt _, entries = Space.Meta_archive.read_contents pairs in
      Lwt_seq.fold_left
        (fun writers -> function
          | Space.Meta_archive.Writer writer
            when Some writer.space_rev > copied.space_rev
                 && List.compare_length_with writers 1000 < 0 ->
              writer :: writers
          | _ ->
              writers )
        [] entries )

(* while the identity was updated, the old PDS can still have been told about what others
   wrote in the account's spaces. nobody else would tell this server, and the apps that
   read them would miss it. [own] are the ones that were copied *)
let catch_up ({did; _} as state : State.t) client db ~own : unit Lwt.t =
  or_ignore "find out about writers" ~did ~default:()
  @@ fun () ->
  if not Env.spaces_enabled then Lwt.return_unit
  else
    let until = Unix.gettimeofday () +. 15. in
    let is_late () = Unix.gettimeofday () > until in
    let%lwt listed =
      if List.is_empty own then Lwt.return_nil
      else
        list_at_the_end state client own |> Lwt.map (Option.value ~default:[])
    in
    let revs = Hashtbl.create 16 in
    List.iter
      (fun ({uri; space_rev; _} : Moving.listed) ->
        Hashtbl.replace revs uri space_rev )
      listed ;
    let receive space
        ({did= repo; repo_rev= rev; data; _} : Store.imported_writer) =
      if repo = did || is_late () then Lwt.return_unit
      else
        or_ignore "add a writer" ~did ~default:() (fun () ->
            Space.Changes.receive space ~repo ~rev ~data db )
    in
    List.filter
      (fun ({listed; copied; _} : Moving.t) ->
        match Hashtbl.find_opt revs listed.uri with
        | Some rev ->
            rev <> copied.space_rev
        | None ->
            false )
      own
    |> Lwt_list.iter_s (fun known ->
        if is_late () then Lwt.return_unit
        else
          match%lwt list_new_writers client known with
          | Ok writers ->
              let space = Space_uri.parse_space (uri_of known) |> Option.get in
              Lwt_list.iter_s (receive space) (List.rev writers)
          | Error _ ->
              Lwt.return_unit )

(* only the ones that there's still something to say about are of interest *)
let forget_finished ~did : unit Lwt.t =
  or_ignore "tidy up" ~did ~default:()
  @@ fun () ->
  let%lwt store = User_store.connect did in
  write_at_the_end store Moving.delete_finished
