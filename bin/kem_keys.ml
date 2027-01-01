(* the admin's side of Kem_backfill. looking things up and making keys happens
   here, but only a running server publishes them, since relays and apps have to
   hear about each one from it *)

open Pegasus
open Kem_backfill.Types

type actor = Data_store.Types.actor

let usage =
  String.trim
    {|
usage: pegasus kem-keys [command]

Spaces need every account to have a second public key, called a KEM key, in its
DID document. New accounts get one when they're created. These commands add it to
accounts from before that, and are meant to be used in this order:

  check [account]               show which accounts need a key, without changing
                                anything (this is the default)
    --operations                also show what would be submitted for each one
  generate                      make the missing keys, without publishing them
  check-backup <file>           check that a copy of pegasus.db has every key
  publish <account>             publish the key of one account
  publish --limit <n>           publish the keys of up to n accounts
  publish --all                 publish all of the keys
    --yes                       don't ask before publishing

An account can be a DID or a handle. Publishing needs the server to be running,
can be stopped at any time with ctrl-c, and resumes where it stopped when it's
run again.
|}

let say fmt = Printf.ksprintf print_endline fmt

exception Stop of string

let stop fmt = Printf.ksprintf (fun message -> raise (Stop message)) fmt

let accounts = function 1 -> "1 account" | n -> string_of_int n ^ " accounts"

let name (actor : actor) = Printf.sprintf "%s (%s)" actor.handle actor.did

(* the last program to close the database deletes its -wal file. if something in
   the server has read the database file without going through sqlite, sqlite
   can't tell that the server still has it open, and takes us for the last one.
   whatever the server saves after that is lost once it stops. so this holds on to
   the database until we exit, which leaves all of its files where they are *)
let held_open = ref None

let hold_open path =
  match
    let database = Sqlite3.db_open ~mode:`NO_CREATE path in
    held_open := Some database ;
    Sqlite3.busy_timeout database 5000 ;
    (* it only counts as being in use after something was read from it *)
    if
      Sqlite3.exec database "SELECT count(*) FROM sqlite_master"
      <> Sqlite3.Rc.OK
    then raise (Sqlite3.Error (Sqlite3.errmsg database))
  with
  | () ->
      ()
  | exception Sqlite3.Error e ->
      stop "The database at %s can't be read: %s" path e

let connect () =
  Mirage_crypto_rng_unix.use_default () ;
  let path = Util.Constants.pegasus_db_filepath in
  if not (Sys.file_exists path) then
    stop "There's no database at %s. Is PDS_DATA_DIR set correctly?" path ;
  hold_open path ;
  Data_store.connect ()

let find_account id db =
  match%lwt
    Data_store.get_actor_by_identifier (String.lowercase_ascii id) db
  with
  | Some actor ->
      Lwt.return actor
  | None ->
      stop "There's no account called %s on this server." id

let in_a_while ms =
  match (ms + 999) / 1000 with
  | s when s < 120 ->
      Printf.sprintf "%d seconds" (max 1 s)
  | s ->
      Printf.sprintf "%d minutes" ((s + 59) / 60)

(* [passing] is whether trying it again could help *)
type trouble = {reason: string; passing: bool}

(* how many accounts in a row the directory didn't answer for *)
let unanswered = ref 0

(* most reasons already name the directory *)
let unanswered_reason =
  Plc.with_directory ~otherwise:"the request to the PLC directory failed: "

(* the directory can have trouble for a moment, or with only one account. gives up
   once it has it with several *)
let rec inspect ?(delay = 2) ?permission actor db =
  match%lwt Kem_backfill.inspect ?permission actor db with
  | Error (Unavailable reason | Outdated reason) when delay <= 8 ->
      say "Failed to look up %s. %s. Trying again in %s." (name actor)
        (String.capitalize_ascii (unanswered_reason reason))
        (in_a_while (delay * 1000)) ;
      let%lwt () = Lwt_unix.sleep (float_of_int delay) in
      inspect ~delay:(delay * 2) ?permission actor db
  | Error (Unavailable reason | Outdated reason) ->
      incr unanswered ;
      if !unanswered >= 3 then
        stop "%s. Nothing was changed; try again later."
          (String.capitalize_ascii (unanswered_reason reason)) ;
      Lwt.return_error {reason= unanswered_reason reason; passing= true}
  | Error (Refused reason) ->
      unanswered := 0 ;
      Lwt.return_error {reason; passing= false}
  | Ok finding ->
      unanswered := 0 ;
      Lwt.return_ok finding

(* whether the server would use the directory at all. none until there was an
   account to find out with *)
let is_safe = ref None

let check_safety latest (actor : actor) =
  if !is_safe <> None then Lwt.return_unit
  else
    match%lwt Plc.honours_if_match ~latest actor.did with
    | Ok safe ->
        is_safe := Some safe ;
        Lwt.return_unit
    | Error _ ->
        Lwt.return_unit

let unsafe =
  "The PLC directory can't be used safely: " ^ Kem_backfill.no_if_match
  ^ ". No keys are published until it does."

(* goes through the accounts, not too fast for the directory *)
let fold_accounts f acc db =
  let looked_up = ref 0 in
  Kem_backfill.fold_accounts
    (fun acc actor ->
      let%lwt next = f acc actor in
      incr looked_up ;
      if !looked_up mod 100 = 0 then
        say "Looked up %s so far." (accounts !looked_up) ;
      let%lwt () = Lwt_unix.sleep 0.2 in
      Lwt.return next )
    acc db

type counts =
  { published: int
  ; ready: int
  ; without_key: int
  ; blocked: int
  ; failed: int
  ; errors: int }

let no_accounts =
  {published= 0; ready= 0; without_key= 0; blocked= 0; failed= 0; errors= 0}

let to_put_back = ". To put it back, publish it by itself"

let to_replace = ". To replace it, publish it by itself"

let to_try_again = ". To try it again, publish it by itself"

let show_operation operation =
  match Plc.signed_operation_to_yojson operation with
  | `Assoc fields ->
      `Assoc (List.remove_assoc "sig" fields)
      |> Yojson.Safe.pretty_to_string |> print_endline
  | _ ->
      ()

let check_account ~operations counts (actor : actor) db =
  let show label detail = say "%-12s%s%s" label (name actor) detail in
  let%lwt finding = inspect actor db in
  let%lwt () =
    match finding with
    | Ok (Addable {latest; _}) ->
        check_safety latest actor
    | _ ->
        Lwt.return_unit
  in
  let%lwt earlier = Kem_backfill.get ~did:actor.did db in
  match finding with
  | Error {reason; _} ->
      show "error" (": " ^ reason) ;
      Lwt.return {counts with errors= counts.errors + 1}
  | Ok Listed ->
      Lwt.return {counts with published= counts.published + 1}
  | Ok (Addable {operation= None; _}) ->
      show "needs key" "" ;
      Lwt.return {counts with without_key= counts.without_key + 1}
  | Ok (Addable {operation= Some operation; _}) -> (
      let show_operation () = if operations then show_operation operation in
      match earlier with
      | Some {state= Failed; detail; _} ->
          show "failed"
            (": " ^ Option.value detail ~default:"unknown error" ^ to_try_again) ;
          show_operation () ;
          Lwt.return {counts with failed= counts.failed + 1}
      | _ ->
          show "ready" "" ;
          show_operation () ;
          Lwt.return {counts with ready= counts.ready + 1} )
  | Ok (Blocked obstacle) ->
      let hint =
        match (obstacle, actor.kem_key) with
        | (Did_web | No_rotation_key | Unreplaceable_key), Some key ->
            ". The key is " ^ Plc.did_key_of_multikey key
        | Removed, _ ->
            to_put_back
        | Foreign_key, _ ->
            to_replace
        | _ ->
            ""
      in
      show "skipped" (": " ^ Kem_backfill.obstacle_to_string obstacle ^ hint) ;
      Lwt.return {counts with blocked= counts.blocked + 1}

let show_counts {published; ready; without_key; blocked; failed; errors} =
  let show count description =
    if count > 0 then say "%s %s" (accounts count) description
  in
  show published "with a published key" ;
  show ready "with a key that's ready to be published" ;
  show without_key "without a key" ;
  show blocked "skipped" ;
  show failed "whose last attempt failed" ;
  show errors "that couldn't be checked"

let check ?account ~operations () =
  let%lwt db = connect () in
  say "Looking up accounts in the PLC directory. Nothing will be changed." ;
  let%lwt counts =
    match account with
    | Some id ->
        let%lwt actor = find_account id db in
        check_account ~operations no_accounts actor db
    | None ->
        fold_accounts
          (fun counts actor ->
            let%lwt counts = check_account ~operations counts actor db in
            Lwt.return (`Continue counts) )
          no_accounts db
  in
  print_newline () ;
  if counts = no_accounts then say "There are no accounts yet."
  else show_counts counts ;
  let has_addable = counts.ready + counts.without_key + counts.failed > 0 in
  ( match !is_safe with
  | Some false ->
      say "\n%s" unsafe
  | None when has_addable ->
      say
        "\n\
         Failed to check whether the PLC directory can be used safely. Run \
         this again before you publish any keys."
  | _ ->
      () ) ;
  if counts.without_key > 0 then
    say "\nNext, make the missing keys: pegasus kem-keys generate"
  else if counts.ready > 0 && !is_safe = Some true then
    say
      "\n\
       Next, back up %s if you haven't since the keys were made, then publish \
       one account's key as a test: pegasus kem-keys publish <account>"
      Util.Constants.pegasus_db_filepath ;
  Lwt.return_unit

let generate () =
  let%lwt db = connect () in
  let%lwt count = Kem_backfill.generate_keys db in
  let rec checkpoint tries =
    if%lwt Util.Sqlite.checkpoint db then Lwt.return_unit
    else if tries = 0 then
      stop
        "The keys were saved, but the database is in use, so they may still be \
         only in pegasus.db-wal. Run this again before you back up pegasus.db."
    else
      let%lwt () = Lwt_unix.sleep 1. in
      checkpoint (tries - 1)
  in
  let%lwt () = checkpoint 5 in
  if count = 0 then say "Every account already has a key."
  else say "Made keys for %s. They haven't been published." (accounts count) ;
  say
    "\n\
     Next, back up %s. %s. If a key is lost after it was published, apps can't \
     verify that account's space data until the key is replaced. To check your \
     copy: pegasus kem-keys check-backup <file>"
    Util.Constants.pegasus_db_filepath
    ( match Env.s3_config with
    | Some {backups_enabled= true; _} ->
        "Stop the server while you copy it, or download its next S3 backup"
    | _ ->
        "Stop the server while you copy it" ) ;
  Lwt.return_unit

let check_backup path =
  let%lwt db = connect () in
  if not (Sys.file_exists path) then stop "There's no file at %s." path ;
  let id file = Unix.((stat file).st_dev, (stat file).st_ino) in
  if id path = id Util.Constants.pegasus_db_filepath then
    stop "That's the database that's in use, not a copy of it." ;
  match%lwt Kem_backfill.missing_from_backup ~path db with
  | Error e ->
      stop "The keys in %s couldn't be read: %s" path e
  | Ok [] ->
      say "The copy has the key of every account that has one." ;
      Lwt.return_unit
  | Ok missing ->
      List.iter (fun actor -> say "%s" (name actor)) missing ;
      stop "\nThe copy doesn't have the current key of %s."
        (accounts (List.length missing))

type target = Account of string | Limit of int | All

let refuse_if_unsafe latest actor =
  let%lwt () = check_safety latest actor in
  if !is_safe = Some false then stop "%s" unsafe ;
  Lwt.return_unit

let without_key actor =
  stop
    "%s doesn't have a key yet. Run pegasus kem-keys generate, and back up the \
     database."
    (name actor)

let blocked actor reason =
  stop "Can't publish a key for %s: %s." (name actor) reason

(* none if it has a published key already. the other half is what publishing it needs the
   admin's permission for *)
let find_account_to_publish id db =
  let%lwt actor = find_account id db in
  let rec find permission =
    match%lwt inspect ~permission actor db with
    | Error {reason; _} ->
        blocked actor reason
    | Ok Listed ->
        say "%s has a published key already." (name actor) ;
        Lwt.return ([], permission)
    | Ok (Blocked Removed) when permission = Only_add ->
        find Restore
    | Ok (Blocked Foreign_key) when permission = Only_add ->
        find Replace
    | Ok (Blocked obstacle) ->
        blocked actor (Kem_backfill.obstacle_to_string obstacle)
    | Ok (Addable {operation= None; _}) ->
        without_key actor
    | Ok (Addable {latest; operation= Some _}) ->
        let%lwt () = refuse_if_unsafe latest actor in
        ( match permission with
        | Only_add ->
            ()
        | Restore ->
            say
              "\n\
               The DID document of %s had a KEM key before, which has been \
               removed. The account's owner may have done that on purpose, so \
               ask them before you put it back."
              (name actor)
        | Replace ->
            say
              "\n\
               The DID document of %s has a KEM key that this server doesn't \
               have. This happens when %s is restored from a copy made before \
               the key was published, or when another server made the key. A \
               newer copy of the database may still have it. Otherwise, \
               replace it: apps can't verify the account's space data until \
               then."
              (name actor) Util.Constants.pegasus_db_filepath ) ;
        Lwt.return ([actor], permission)
  in
  find Only_add

let find_accounts_to_publish ~limit db =
  say "Looking for accounts to publish keys for." ;
  let leave_out actor reason hint =
    say "Leaving out %s: %s%s." (name actor) reason hint
  in
  let trouble = ref 0 in
  let%lwt ready, count =
    fold_accounts
      (fun (ready, count) (actor : actor) ->
        let%lwt finding = inspect actor db in
        let%lwt earlier = Kem_backfill.get ~did:actor.did db in
        let unchanged = Lwt.return (`Continue (ready, count)) in
        match (finding, earlier) with
        | Ok (Addable {operation= None; _}), _ ->
            without_key actor
        | Ok (Addable _), Some {state= Failed; detail; _} ->
            leave_out actor
              (Option.value detail ~default:"unknown error")
              to_try_again ;
            unchanged
        | Ok (Addable {latest; operation= Some _}), _ ->
            let%lwt () = refuse_if_unsafe latest actor in
            let found = (actor :: ready, count + 1) in
            Lwt.return
              (if count + 1 >= limit then `Stop found else `Continue found)
        | Ok (Blocked Removed), _ ->
            leave_out actor
              (Kem_backfill.obstacle_to_string Removed)
              to_put_back ;
            unchanged
        | Ok (Blocked Foreign_key), _ ->
            leave_out actor
              (Kem_backfill.obstacle_to_string Foreign_key)
              to_replace ;
            unchanged
        | Error {reason; passing}, _ ->
            if passing then incr trouble ;
            leave_out actor reason "" ;
            unchanged
        | Ok (Listed | Blocked _), _ ->
            unchanged )
      ([], 0) db
  in
  if ready = [] then
    if !trouble > 0 then
      stop
        "No keys were published, because looking up %s in the PLC directory \
         failed."
        (accounts !trouble)
    else
      say
        "There are no keys to publish. To see why an account was left out: \
         pegasus kem-keys check" ;
  (* doesn't matter if there were enough others *)
  if count >= limit then trouble := 0 ;
  Lwt.return (List.rev ready, !trouble)

let confirm ~yes ~permission count =
  say
    "\n\
     This %s the DID %s of %s in the public PLC directory. It can be replaced \
     later, but the directory's audit log is permanent. If you haven't backed \
     up %s since the keys were made, do that first."
    (if permission = Replace then "replaces the KEM key in" else "adds a key to")
    (if count = 1 then "document" else "documents")
    (accounts count) Util.Constants.pegasus_db_filepath ;
  if yes then ()
  else if not (Unix.isatty Unix.stdin) then
    stop "To publish without being asked, add --yes."
  else (
    print_string "Type yes to continue: " ;
    flush stdout ;
    match String.lowercase_ascii (String.trim (read_line ())) with
    | "yes" ->
        ()
    | _ | (exception End_of_file) ->
        stop "Nothing was published." )

type result =
  | Published
  | Skipped of string
  | Failed of string
  | Stuck of string  (** the directory keeps having trouble with it *)

(* until the server is done with an account. none if the server doesn't seem to be
   running. [impatient] is for when there are others that can be done in the
   meantime *)
let wait ~impatient ~did db =
  let detail_of (publication : publication) =
    Option.value publication.detail ~default:"unknown error"
  in
  let last = ref None in
  let changed_at = ref 0 in
  let told = ref None in
  let warned = ref false in
  let rec poll () =
    match%lwt Kem_backfill.get ~did db with
    | None -> (
      match%lwt Data_store.get_actor_by_identifier did db with
      | None ->
          Lwt.return_some (Skipped "the account was deleted")
      | Some _ ->
          Lwt.return_some
            (Skipped "another kem-keys command withdrew the request") )
    | Some {state= Published; _} ->
        Lwt.return_some Published
    | Some ({state= Skipped; _} as p) ->
        Lwt.return_some (Skipped (detail_of p))
    | Some ({state= Failed; _} as p) ->
        Lwt.return_some (Failed (detail_of p))
    | Some ({state= Queued | Submitting; _} as p) -> (
        let now = Util.Time.now_ms () in
        if !last <> Some p then (
          last := Some p ;
          changed_at := now ;
          warned := false ) ;
        let due = Option.value p.next_attempt_at ~default:0 in
        let idle = now - max !changed_at due in
        match p.detail with
        | Some reason when impatient && p.attempts >= 2 && due > now ->
            Lwt.return_some (Stuck reason)
        | _ when idle > 195_000 ->
            Lwt.return_none
        | detail ->
            if due > now && !told <> Some due then (
              told := Some due ;
              Option.iter
                (fun reason ->
                  say "  Not yet: %s. The server will try again in %s." reason
                    (in_a_while (due - now)) )
                detail ) ;
            if idle > 15_000 && not !warned then (
              warned := true ;
              say
                "  The server hasn't %s. Is it running, and up to date? \
                 Waiting for another 3 minutes."
                ( if p.attempts = 0 then "started publishing this key"
                  else "finished publishing this key" ) ) ;
            let%lwt () = Lwt_unix.sleep 0.25 in
            poll () )
  in
  poll ()

let interrupted, interrupt = Lwt.wait ()

(* none if we were told to stop *)
let publish_one ~impatient ~permission (actor : actor) db =
  let did = actor.did in
  let%lwt earlier = Kem_backfill.get ~did db in
  let%lwt () = Kem_backfill.request_now ~permission ~did db in
  (* true if the server isn't going to do it by itself later *)
  let give_up () =
    match earlier with
    | Some {state= Queued | Submitting; _} ->
        (* an app asked for this one, not us *)
        Lwt.return_false
    | _ -> (
      try%lwt Kem_backfill.withdraw ?earlier ~did db
      with exn when Util.Sqlite.explain_error exn <> None ->
        (* the request is still there *)
        Lwt.return_false )
  in
  let result = wait ~impatient ~did db in
  match%lwt
    Lwt.choose [Lwt.map (fun result -> `Result result) result; interrupted]
  with
  | `Result (Some (Stuck reason)) ->
      let%lwt gave_up = give_up () in
      Lwt.return_some
        (Stuck
           ( if gave_up then reason
             else reason ^ ". The server will keep trying it" ) )
  | `Result None ->
      let%lwt gave_up = give_up () in
      if gave_up then
        stop
          "The server didn't process the request, so it doesn't seem to be \
           running."
      else
        stop
          "The server stopped processing the request, so it may not be running \
           anymore. It will finish publishing the key for %s when it's started \
           again."
          (name actor)
  | `Result (Some result) ->
      Lwt.return_some result
  | `Interrupted ->
      let%lwt gave_up = give_up () in
      if not gave_up then
        say
          "\n\
           The server had already started publishing the key for %s, and will \
           finish it."
          (name actor) ;
      Lwt.return_none

let publish ~yes target =
  let%lwt db = connect () in
  let impatient = match target with Account _ -> false | _ -> true in
  (* [left_out] is how many there was trouble with *)
  let%lwt ready, left_out, permission =
    match target with
    | Account id ->
        let%lwt ready, permission = find_account_to_publish id db in
        Lwt.return (ready, 0, permission)
    | Limit _ | All ->
        let limit = match target with Limit limit -> limit | _ -> max_int in
        let%lwt ready, left_out = find_accounts_to_publish ~limit db in
        Lwt.return (ready, left_out, Only_add)
  in
  let total = List.length ready in
  if total = 0 then Lwt.return_unit
  else (
    if total <= 20 then (
      print_newline () ;
      List.iter (fun actor -> say "%s" (name actor)) ready ) ;
    confirm ~yes ~permission total ;
    print_newline () ;
    let stop_for signal =
      Lwt_unix.on_signal signal (fun _ ->
          if Lwt.is_sleeping interrupted then
            Lwt.wakeup_later interrupt `Interrupted )
      |> ignore
    in
    List.iter stop_for Sys.[sigint; sigterm; sighup] ;
    let published = ref 0 in
    let stuck = ref left_out in
    let finish_early reason =
      stop "%s\nPublished %d of %d. To publish the rest, run this again." reason
        !published (total + left_out)
    in
    (* [stuck_in_a_row] is about the directory, [stuck] about what's left *)
    let rec go index stuck_in_a_row = function
      | [] when !stuck > 0 ->
          finish_early "\nSome accounts were left out or skipped for now."
      | [] ->
          say "\nPublished %d of %d." !published total ;
          Lwt.return_unit
      | actor :: rest -> (
          let show result =
            say "[%d/%d] %s: %s" index total (name actor) result
          in
          match%lwt publish_one ~impatient ~permission actor db with
          | exception Stop reason ->
              finish_early reason
          | exception exn when Util.Sqlite.explain_error exn <> None ->
              Util.Sqlite.explain_error exn
              |> Option.get
              |> Printf.sprintf "\nStopped, since %s."
              |> finish_early
          | None ->
              finish_early "\nStopped."
          | Some Published ->
              incr published ;
              show "published" ;
              go (index + 1) 0 rest
          | Some (Skipped reason)
            when permission <> Only_add
                 && List.mem reason
                      Kem_backfill.
                        [ obstacle_to_string Removed
                        ; obstacle_to_string Foreign_key ] ->
              stop
                "The key was sent to the PLC directory, but it isn't in the \
                 DID document of %s now. Either the operation failed, or the \
                 key has been changed back. To retry, run this again."
                (name actor)
          | Some (Skipped reason) when not impatient ->
              blocked actor reason
          | Some (Skipped reason) ->
              show ("skipped, since " ^ reason) ;
              go (index + 1) 0 rest
          | Some (Failed reason) ->
              show ("failed: " ^ reason) ;
              finish_early
                "Stopped, in case the same would happen to other accounts."
          | Some (Stuck reason) ->
              incr stuck ;
              show ("skipped for now: " ^ reason) ;
              if stuck_in_a_row >= 2 then
                finish_early
                  "Stopped, since 3 accounts in a row were skipped for now."
              else go (index + 1) (stuck_in_a_row + 1) rest )
    in
    go 1 0 ready )

let run args =
  let command =
    match args with
    | [] ->
        Some (fun () -> check ~operations:false ())
    | "check" :: args -> (
      match List.partition (( = ) "--operations") args with
      | flags, [] ->
          Some (fun () -> check ~operations:(flags <> []) ())
      | flags, [account] when not (String.starts_with ~prefix:"-" account) ->
          Some (fun () -> check ~account ~operations:(flags <> []) ())
      | _ ->
          None )
    | ["generate"] ->
        Some generate
    | ["check-backup"; path] ->
        Some (fun () -> check_backup path)
    | "publish" :: args -> (
        let flags, args = List.partition (( = ) "--yes") args in
        let publish target =
          Some (fun () -> publish ~yes:(flags <> []) target)
        in
        match args with
        | ["--all"] ->
            publish All
        | ["--limit"; n] -> (
          match int_of_string_opt n with
          | Some n when n > 0 ->
              publish (Limit n)
          | _ ->
              None )
        | [account] when not (String.starts_with ~prefix:"-" account) ->
            publish (Account account)
        | _ ->
            None )
    | _ ->
        None
  in
  match command with
  | None ->
      print_endline usage ;
      exit (match args with [("help" | "--help" | "-h")] -> 0 | _ -> 1)
  | Some command -> (
    try Lwt_main.run (command ()) with
    | Stop message ->
        prerr_endline message ; exit 1
    | exn -> (
      match Util.Sqlite.explain_error exn with
      | Some reason ->
          Printf.eprintf "This couldn't be finished: %s. Run it again later.\n"
            reason ;
          exit 1
      | None ->
          raise exn ) )
