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
can be stopped at any time with ctrl-c, and carries on where it was when it's
started again.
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
    Sqlite3.exec database "SELECT count(*) FROM sqlite_master"
    |> Sqlite3.Rc.check
  with
  | () ->
      ()
  | exception (Sqlite3.Error e | Sqlite3.SqliteError e) ->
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

(* the directory can have trouble for a moment. gives up after half a minute *)
let rec inspect ?(delay = 2) actor db =
  match%lwt Kem_backfill.inspect actor db with
  | Error (Unavailable reason | Outdated reason) ->
      if delay > 16 then
        stop
          "The PLC directory isn't answering: %s. Nothing was changed; try \
           again later."
          reason ;
      say "The PLC directory isn't answering: %s. Trying again in %s." reason
        (in_a_while (delay * 1000)) ;
      let%lwt () = Lwt_unix.sleep (float_of_int delay) in
      inspect ~delay:(delay * 2) actor db
  | Error (Refused reason) ->
      Lwt.return_error reason
  | Ok finding ->
      Lwt.return_ok finding

(* goes through every account, not too fast for the directory *)
let fold_accounts f acc db =
  let looked_up = ref 0 in
  Kem_backfill.fold_accounts
    (fun acc actor ->
      let%lwt acc = f acc actor in
      incr looked_up ;
      if !looked_up mod 100 = 0 then
        say "Looked up %s so far." (accounts !looked_up) ;
      let%lwt () = Lwt_unix.sleep 0.2 in
      Lwt.return acc )
    acc db

type counts =
  {published: int; ready: int; without_key: int; blocked: int; errors: int}

let no_accounts = {published= 0; ready= 0; without_key= 0; blocked= 0; errors= 0}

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
  let%lwt earlier = Kem_backfill.get ~did:actor.did db in
  match finding with
  | Error reason ->
      show "error" (": " ^ reason) ;
      Lwt.return {counts with errors= counts.errors + 1}
  | Ok Listed ->
      Lwt.return {counts with published= counts.published + 1}
  | Ok (Addable {operation= None; _}) ->
      show "needs key" "" ;
      Lwt.return {counts with without_key= counts.without_key + 1}
  | Ok (Addable {operation= Some operation; _}) ->
      show "ready"
        ( match earlier with
        | Some {state= Failed; detail= Some reason; _} ->
            ": didn't work last time: " ^ reason
        | _ ->
            "" ) ;
      if operations then show_operation operation ;
      Lwt.return {counts with ready= counts.ready + 1}
  | Ok (Blocked obstacle) ->
      let key =
        match (obstacle, actor.kem_key) with
        | (Did_web | No_rotation_key), Some key ->
            ". the key is " ^ Plc.did_key_of_multikey key
        | _ ->
            ""
      in
      show "skipped" (": " ^ Kem_backfill.obstacle_to_string obstacle ^ key) ;
      Lwt.return {counts with blocked= counts.blocked + 1}

let show_counts {published; ready; without_key; blocked; errors} =
  let show count description =
    if count > 0 then say "%s %s" (accounts count) description
  in
  show published "with a published key" ;
  show ready "with a key that's ready to be published" ;
  show without_key "without a key" ;
  show blocked "skipped" ;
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
          (fun counts actor -> check_account ~operations counts actor db)
          no_accounts db
  in
  print_newline () ;
  if counts = no_accounts then say "There are no accounts yet."
  else show_counts counts ;
  if counts.without_key > 0 then
    say "\nNext, make the missing keys: pegasus kem-keys generate"
  else if counts.ready > 0 then
    say
      "\n\
       Next, back up %s if you haven't since the keys were made, then publish \
       one account's key to try it out: pegasus kem-keys publish <account>"
      Util.Constants.pegasus_db_filepath ;
  Lwt.return_unit

let generate () =
  let%lwt db = connect () in
  let%lwt count = Kem_backfill.generate_keys db in
  let rec checkpoint tries =
    if%lwt Util.Sqlite.checkpoint db then Lwt.return_unit
    else if tries = 0 then
      stop
        "The keys were saved, but the server is too busy to put them in \
         pegasus.db itself, so a copy of that file might not have them yet. \
         Run this again before you back it up."
    else
      let%lwt () = Lwt_unix.sleep 1. in
      checkpoint (tries - 1)
  in
  let%lwt () = checkpoint 5 in
  if count = 0 then say "Every account already has a key."
  else say "Made keys for %s. They haven't been published." (accounts count) ;
  say
    "\n\
     Next, back up %s. Stop the server while you copy it. If a key is lost \
     after it was published, nobody can use that account's spaces until it \
     gets a new one. To check your copy: pegasus kem-keys check-backup <file>"
    Util.Constants.pegasus_db_filepath ;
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

(* the accounts to publish keys for *)
let find_ready target db =
  match target with
  | Account id -> (
      let%lwt actor = find_account id db in
      match%lwt inspect actor db with
      | Error reason ->
          stop "%s can't get a key: %s." (name actor) reason
      | Ok Listed ->
          say "%s has a published key already." (name actor) ;
          Lwt.return []
      | Ok (Blocked obstacle) ->
          stop "%s can't get a key right now: %s." (name actor)
            (Kem_backfill.obstacle_to_string obstacle)
      | Ok (Addable {operation= None; _}) ->
          stop
            "%s doesn't have a key yet. Run pegasus kem-keys generate, and \
             back up the database."
            (name actor)
      | Ok (Addable _) ->
          Lwt.return [actor] )
  | Limit _ | All ->
      let limit = match target with Limit n -> n | _ -> max_int in
      say "Looking for accounts to publish keys for." ;
      let%lwt ready, _ =
        fold_accounts
          (fun (ready, count) (actor : actor) ->
            if count >= limit then Lwt.return (ready, count)
            else
              let%lwt finding = inspect actor db in
              let%lwt earlier = Kem_backfill.get ~did:actor.did db in
              match (finding, earlier) with
              | Ok (Addable {operation= None; _}), _ ->
                  stop
                    "%s doesn't have a key yet. Run pegasus kem-keys generate, \
                     and back up the database."
                    (name actor)
              | Ok (Addable _), Some {state= Failed; detail; _} ->
                  say
                    "Leaving out %s, which didn't work last time: %s. To try \
                     it again, publish it by itself."
                    (name actor)
                    (Option.value detail ~default:"unknown error") ;
                  Lwt.return (ready, count)
              | Ok (Addable _), _ ->
                  Lwt.return (actor :: ready, count + 1)
              | Error reason, _ ->
                  say "Leaving out %s: %s." (name actor) reason ;
                  Lwt.return (ready, count)
              | Ok (Listed | Blocked _), _ ->
                  Lwt.return (ready, count) )
          ([], 0) db
      in
      if ready = [] then
        say
          "There are no keys to publish. To see why an account was left out: \
           pegasus kem-keys check" ;
      Lwt.return (List.rev ready)

let confirm ~yes count =
  say
    "\n\
     This adds a key to the DID %s of %s in the public PLC directory. It can \
     be replaced later, but the directory's history is permanent. If you \
     haven't backed up %s since the keys were made, do that first."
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

type result = Published | Skipped of string | Failed of string | Gone

(* until the server is done with an account *)
let rec wait ?(waited = 0.) ?told ~did db =
  let interval = 0.25 in
  let again ?(told = told) () =
    let%lwt () = Lwt_unix.sleep interval in
    wait ~waited:(waited +. interval) ?told ~did db
  in
  let detail_of (publication : publication) =
    Option.value publication.detail ~default:"unknown error"
  in
  match%lwt Kem_backfill.get ~did db with
  | None ->
      Lwt.return Gone
  | Some {state= Published; _} ->
      Lwt.return Published
  | Some ({state= Skipped; _} as p) ->
      Lwt.return (Skipped (detail_of p))
  | Some ({state= Failed; _} as p) ->
      Lwt.return (Failed (detail_of p))
  | Some {detail= Some reason; next_attempt_at= Some at; _} when told <> Some at
    ->
      say "  Not yet: %s. The server will try again in %s." reason
        (in_a_while (at - Util.Time.now_ms ())) ;
      again ~told:(Some at) ()
  | Some {attempts= 0; detail= None; _} when told = None && waited > 15. ->
      say
        "  The server hasn't started on this. Is it running, and up to date? \
         Waiting for another 3 minutes." ;
      again ~told:(Some 0) ()
  | Some {attempts= 0; detail= None; state; _} when waited > 195. ->
      let%lwt withdrawn = Kem_backfill.withdraw ~did db in
      if withdrawn || state = Submitting then
        stop "The server didn't answer, so it doesn't seem to be running."
      else again ()
  | Some _ ->
      again ()

let interrupted, interrupt = Lwt.wait ()

let publish_one (actor : actor) db =
  let did = actor.did in
  let%lwt earlier = Kem_backfill.get ~did db in
  let%lwt () = Kem_backfill.request_now ~did db in
  let result = wait ~did db in
  match%lwt Lwt.choose [Lwt.map Option.some result; interrupted] with
  | Some result ->
      Lwt.return_some result
  | None -> (
    match earlier with
    | Some {state= Queued | Submitting; _} ->
        (* an app asked for this one, not us *)
        Lwt.return_none
    | _ ->
        let%lwt withdrawn = Kem_backfill.withdraw ~did db in
        if not withdrawn then
          say "\nThe server had already started on %s, and will finish it."
            (name actor) ;
        Lwt.return_none )

let publish ~yes target =
  let%lwt db = connect () in
  let%lwt ready = find_ready target db in
  let total = List.length ready in
  if total = 0 then Lwt.return_unit
  else (
    if total <= 20 then (
      print_newline () ;
      List.iter (fun actor -> say "%s" (name actor)) ready ) ;
    confirm ~yes total ;
    print_newline () ;
    let stop_for signal =
      Lwt_unix.on_signal signal (fun _ ->
          if Lwt.is_sleeping interrupted then Lwt.wakeup_later interrupt None )
      |> ignore
    in
    List.iter stop_for Sys.[sigint; sigterm; sighup] ;
    let rec go index published = function
      | [] ->
          say "\nPublished %d of %d." published total ;
          Lwt.return_unit
      | actor :: rest -> (
          let show result =
            say "[%d/%d] %s: %s" index total (name actor) result
          in
          let finish_early reason =
            stop
              "%s\n\
               Published %d of %d. To carry on with the rest, run this again."
              reason published total
          in
          match%lwt publish_one actor db with
          | exception Stop reason ->
              finish_early reason
          | None ->
              finish_early "\nStopped."
          | Some Published ->
              show "published" ;
              go (index + 1) (published + 1) rest
          | Some (Skipped reason) ->
              show ("skipped, since " ^ reason) ;
              go (index + 1) published rest
          | Some Gone ->
              show "skipped, since the account was deleted" ;
              go (index + 1) published rest
          | Some (Failed reason) ->
              show ("failed: " ^ reason) ;
              finish_early
                "Stopped, in case the same would happen to other accounts." )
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
    try Lwt_main.run (command ())
    with Stop message -> prerr_endline message ; exit 1 )
