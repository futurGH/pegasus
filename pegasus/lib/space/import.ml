(* archives of spaces, and of repos in them, from another server. each is read twice: the
   first time as it arrives, which checks all of it, and then again to save it. nobody can
   wait for whoever is sending it, and it isn't kept in the memory in between *)

(** what has to be done in a transaction with the same archive again *)
type 'a save = Star.stream -> Store.tx -> 'a Lwt.t

(* reads all of a part of an archive, to see if there's something wrong with it *)
let read_all part : unit Lwt.t =
  let unpaused = ref 0 in
  Lwt_seq.iter_s
    (fun _ ->
      incr unpaused ;
      if !unpaused mod 64 = 0 then Lwt.pause () else Lwt.return_unit )
    part

let parse_space ({space; _} : Mac.commit) =
  match Util.Space_uri.parse_space space with
  | Some space ->
      space
  | None ->
      Star.fail "invalid space"

(* only the server writes these. the ones that belong in a repo are there since the space was
   imported *)
let is_published path =
  List.exists
    (fun collection -> String.starts_with ~prefix:(collection ^ "/") path)
    Policy.published_collections

(* checks all of a part of an archive, and returns how many of its entries [is_counted] *)
let count is_counted part : int Lwt.t =
  let count = ref 0 in
  let%lwt () =
    Lwt_seq.map (fun entry -> if is_counted entry then incr count) part
    |> read_all
  in
  Lwt.return !count

let count_records ~check_commit (archive : Star.stream) : int Lwt.t =
  let%lwt commit, records = Archive.read archive in
  check_commit commit (parse_space commit) ;
  count
    (fun ({path; _} : Store.imported_record) -> not (is_published path))
    records

let count_members ~check_space (archive : Star.stream) : int Lwt.t =
  let%lwt space, pairs = Meta_archive.read archive in
  check_space space ;
  let%lwt _, entries = Meta_archive.read_contents pairs in
  count (function Meta_archive.Member _ -> true | Writer _ -> false) entries

(* the last step of moving a repo, apart from its blobs. for one of the account's own
   spaces, [check_meta] comes first. [check_commit] is called before any of the records are
   read, and raises an exception if this isn't the right repo *)
let check_repo ~(check_commit : Mac.commit -> Util.Space_uri.space -> unit)
    (archive : Star.stream) : (Mac.commit * Store.repo save) Lwt.t =
  let%lwt commit, records = Archive.read archive in
  let space = parse_space commit in
  check_commit commit space ;
  let%lwt () = read_all records in
  (* the other server's clock could've been wrong *)
  let previous =
    if Clock.is_in_future commit.rev then None else Some commit.rev
  in
  let save archive (tx : Store.tx) =
    let%lwt _, records = Archive.read archive in
    let%lwt () = Moving.forget_repo tx.conn ~uri:commit.space in
    Lwt_seq.filter
      (fun ({path; _} : Store.imported_record) -> not (is_published path))
      records
    |> Store.import_records tx space ~keep:Policy.published_collections
         ~previous
  in
  Lwt.return (commit, save)

(* the hash of who can use a space. returns how to pass on what's read, and how to get the hash
   once that's all *)
let hash_rules () =
  let state = ref Digestif.SHA256.empty in
  ( Meta_archive.watch_rules (fun part ->
        state := Digestif.SHA256.feed_bytes !state part )
  , fun () -> Digestif.SHA256.(get !state |> to_hex) )

(* the same one that [check_meta] returns *)
let read_rules ~check_space (archive : Star.stream) : string Lwt.t =
  let%lwt space, pairs = Meta_archive.read archive in
  check_space space ;
  let watch, get_hash = hash_rules () in
  let%lwt () = watch pairs |> read_all in
  Lwt.return (get_hash ())

(* the first step of moving one of the account's own spaces, which could be here already,
   for example from an earlier try. [check_space] raises an exception if this isn't the
   right one. see [Store.import_writers] for [keep_after]. also returns the hash of who can
   use it *)
let check_meta ?keep_after ~(check_space : Util.Space_uri.space -> unit)
    (archive : Star.stream) : (string * unit save) Lwt.t =
  let%lwt space, pairs = Meta_archive.read archive in
  check_space space ;
  let watch, get_hash = hash_rules () in
  let%lwt policy, entries = Meta_archive.read_contents (watch pairs) in
  let member_count = ref 0 and latest_rev = ref None in
  let%lwt () =
    Lwt_seq.map
      (function
        | Meta_archive.Member _ ->
            incr member_count
        | Writer {space_rev; _} ->
            latest_rev := max !latest_rev (Some space_rev) )
      entries
    |> read_all
  in
  let limit = !Settings.max_published_members in
  if Policy.publishes_members policy && !member_count > limit then
    Errors.invalid_request
      (Printf.sprintf
         "this server can't publish a list of more than %d members. turn off \
          publishMembers before you move this space"
         limit ) ;
  let save archive (tx : Store.tx) =
    let entries () =
      let%lwt _, pairs = Meta_archive.read archive in
      let%lwt _, entries = Meta_archive.read_contents pairs in
      entries ()
    in
    let%lwt () =
      Moving.forget_meta tx.conn ~uri:(Util.Space_uri.space_to_string space)
    in
    let%lwt {writes; _} =
      Settings.import ?keep_after tx space policy ~latest_rev:!latest_rev
        ~members:
          (Lwt_seq.filter_map
             (function
               | Meta_archive.Member (did, access) ->
                   Some (did, access)
               | Writer _ ->
                   None )
             entries )
        ~writers:
          (Lwt_seq.filter_map
             (function
               | Meta_archive.Writer writer -> Some writer | Member _ -> None )
             entries )
    in
    Store.apply_writes tx space writes |> Lwt.map ignore
  in
  Lwt.return (get_hash (), save)
