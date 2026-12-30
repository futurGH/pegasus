(* how far copying the spaces of an account that's moving here has got. it's kept in the
   account's database, and each step is saved together with what was copied in it, so a move
   can go on from wherever it was interrupted *)

open Util.Syntax
module Tid = Mist.Tid

(** the account's own repo in a space, as the server it's on describes it *)
type repo_state =
  | No_repo
  | Repo of {rev: string; data: string option  (** in base64, if it said *)}

(** a space on the server that the account is leaving *)
type listed =
  { uri: string  (** which isn't always one that this server understands *)
  ; repo: repo_state
  ; space_rev: string option
        (** when the space last changed, if it's the account's own *) }

type copied =
  { repo: repo_state option  (** none if there isn't a copy of it yet *)
  ; space_rev: string option
  ; meta: string option
        (** the hash of the archive with what isn't in a repo *)
  ; rules: string option
        (** the same of only the policy and the members, which don't change when somebody
            writes in it *)
  ; local_space_rev: Tid.t option
        (** the rev that the space got here by copying it *) }

(** how much there is of something in a space *)
type size = {records: int; members: int  (** if it's the account's own *)}

(** a space can already be here from an earlier stay, with much more in it *)
type older_copy =
  { here: size
  ; there: size
  ; choice: [`Here | `There] option
        (** which one the person wants. none if they haven't said it *) }

type t =
  { listed: listed
  ; listed_at: int  (** in milliseconds, like the other times *)
  ; copied: copied
  ; checked_at: int
        (** when it was last the same on both servers, or copying it last failed *)
  ; problem: string option  (** why it couldn't be copied *)
  ; is_accepted: bool  (** the person chose to go on without it *)
  ; must_ask: bool
        (** the person was asked which copy to use before, and the one that's here is still
            the old one *)
  ; older_copy: older_copy option }

(* states are compared as text. there's no space in a rev or in base64 *)
let string_of_state = function
  | No_repo ->
      "-"
  | Repo {rev; data} ->
      rev ^ " " ^ Option.value data ~default:""

let state_of_string text =
  match String.split_on_char ' ' text with
  | [rev; ""] ->
      Repo {rev; data= None}
  | [rev; data] ->
      Repo {rev; data= Some data}
  | _ ->
      No_repo

let choice_of_string = function "here" -> `Here | _ -> `There

(* whether what was copied is what's listed now. not every server says what's in a repo,
   but its rev changes with that *)
let is_same_repo ~(listed : repo_state) ~(copied : repo_state option) =
  match (listed, copied) with
  | No_repo, Some No_repo ->
      true
  | Repo {rev; data}, Some (Repo copied) -> (
      rev = copied.rev
      && match data with None -> true | Some _ -> data = copied.data )
  | _ ->
      false

module Queries = struct
  let delete_other_moves move =
    [%rapper
      execute {sql| DELETE FROM moving_space WHERE move <> %string{move} |sql}]
      ~move

  let put_listed =
    [%rapper
      execute
        {sql| INSERT INTO moving_space (uri, move, listed_at, repo, space_rev)
              SELECT json_extract(value, '$[0]'), %string{move},
                %int{listed_at}, json_extract(value, '$[1]'),
                json_extract(value, '$[2]')
              FROM json_each(%string{spaces}) WHERE TRUE
              ON CONFLICT (uri) DO UPDATE SET listed_at = excluded.listed_at,
                repo = excluded.repo, space_rev = excluded.space_rev
        |sql}]

  let list =
    [%rapper
      get_many
        {sql| SELECT @string{uri}, @int{listed_at}, @string{repo},
                @string?{space_rev}, @string?{copied_repo},
                @string?{copied_space_rev}, @string?{copied_meta},
                @string?{copied_rules}, @string?{local_space_rev},
                @int{checked_at}, @string?{problem}, @bool{is_accepted},
                @bool{must_ask},
                @int?{records_here}, @int?{records_there},
                @int?{members_here}, @int?{members_there}, @string?{choice}
              FROM moving_space WHERE move = %string{move}
              ORDER BY uri
        |sql}]

  let list_failed =
    [%rapper
      get_many
        {sql| SELECT @string{uri} FROM moving_space
              WHERE problem IS NOT NULL
              ORDER BY uri
        |sql}]
      ()

  let put_copied_meta =
    [%rapper
      execute
        {sql| UPDATE moving_space SET copied_meta = %string{meta},
                copied_rules = %string{rules},
                copied_space_rev = %string?{space_rev},
                local_space_rev = %string?{local_space_rev}
              WHERE uri = %string{uri}
        |sql}]

  let put_copied_repo =
    [%rapper
      execute
        {sql| UPDATE moving_space SET copied_repo = %string{repo}
              WHERE uri = %string{uri}
        |sql}]

  let put_local_space_rev =
    [%rapper
      execute
        {sql| UPDATE moving_space SET local_space_rev = %string?{local_space_rev}
              WHERE uri = %string{uri}
        |sql}]

  let put_kept =
    [%rapper
      execute
        {sql| UPDATE moving_space SET choice = 'here',
                copied_repo = %string{repo},
                copied_space_rev = %string?{space_rev},
                problem = NULL, is_accepted = 0
              WHERE uri = %string{uri}
        |sql}]

  let forget_meta uri =
    [%rapper
      execute
        {sql| UPDATE moving_space SET copied_meta = NULL
              WHERE uri = %string{uri}
        |sql}]
      ~uri

  let forget_repo uri =
    [%rapper
      execute
        {sql| UPDATE moving_space SET copied_repo = NULL
              WHERE uri = %string{uri}
        |sql}]
      ~uri

  let put_checked =
    [%rapper
      execute
        {sql| UPDATE moving_space SET checked_at = %int{checked_at},
                problem = NULL, is_accepted = 0,
                records_here = iif(choice IS NULL, NULL, records_here)
              WHERE uri = %string{uri}
        |sql}]

  let put_problem =
    [%rapper
      execute
        {sql| UPDATE moving_space SET checked_at = %int{checked_at},
                problem = %string{problem},
                must_ask = must_ask OR
                  (records_here IS NOT NULL AND choice IS NULL),
                records_here = iif(choice IS NULL, NULL, records_here)
              WHERE uri = %string{uri}
        |sql}]

  let put_older_copy =
    [%rapper
      execute
        {sql| UPDATE moving_space SET checked_at = %int{checked_at},
                problem = NULL, is_accepted = 0,
                records_here = %int{records_here},
                records_there = %int{records_there},
                members_here = %int{members_here},
                members_there = %int{members_there}, choice = NULL
              WHERE uri = %string{uri}
        |sql}]

  let put_replaced =
    [%rapper
      execute
        {sql| UPDATE moving_space SET choice = 'there',
                problem = %string{problem}, is_accepted = 0
              WHERE uri = %string{uri}
        |sql}]

  let accept_problems =
    [%rapper
      execute
        {sql| UPDATE moving_space SET is_accepted = 1
              WHERE problem IS NOT NULL
        |sql}]
      ()

  let start_over =
    [%rapper
      execute
        {sql| UPDATE moving_space SET problem = NULL, is_accepted = 0,
                must_ask = CASE
                  WHEN records_here IS NULL THEN must_ask
                  WHEN choice = 'here' OR copied_repo IS NULL THEN 1
                  ELSE 0 END,
                copied_repo = iif(choice = 'here', NULL, copied_repo),
                records_here = NULL, choice = NULL
        |sql}]
      ()

  let rename_move =
    [%rapper
      execute
        {sql| UPDATE moving_space SET move = %string{now}
              WHERE move = %string{before}
        |sql}]

  let delete uri =
    [%rapper
      execute {sql| DELETE FROM moving_space WHERE uri = %string{uri} |sql}]
      ~uri

  let delete_finished =
    [%rapper execute {sql| DELETE FROM moving_space WHERE problem IS NULL |sql}]
      ()
end

(* notes what the other server has. what's known from another move is of no use *)
let put_listed conn ~move ~now (spaces : listed list) : unit Lwt.t =
  let$! () = Queries.delete_other_moves move conn in
  let row ({uri; repo; space_rev} : listed) =
    `List
      [ `String uri
      ; `String (string_of_state repo)
      ; Option.fold space_rev ~none:`Null ~some:(fun rev -> `String rev) ]
  in
  let rec save = function
    | [] ->
        Lwt.return_unit
    | spaces ->
        let$! () =
          Queries.put_listed ~move ~listed_at:now
            ~spaces:
              (Yojson.Safe.to_string
                 (`List (List.map row (List.take 500 spaces))) )
            conn
        in
        save (List.drop 500 spaces)
  in
  save spaces

let list conn ~move : t list Lwt.t =
  let$! rows = Queries.list ~move conn in
  Lwt.return
    (List.map
       (fun ( uri
            , listed_at
            , repo
            , space_rev
            , copied_repo
            , copied_space_rev
            , meta
            , rules
            , local_space_rev
            , checked_at
            , problem
            , is_accepted
            , must_ask
            , records_here
            , records_there
            , members_here
            , members_there
            , choice ) ->
         { listed= {uri; repo= state_of_string repo; space_rev}
         ; listed_at
         ; copied=
             { repo= Option.map state_of_string copied_repo
             ; space_rev= copied_space_rev
             ; meta
             ; rules
             ; local_space_rev }
         ; checked_at
         ; problem
         ; is_accepted
         ; must_ask
         ; older_copy=
             Option.map
               (fun records ->
                 let size records members =
                   { records= Option.value records ~default:0
                   ; members= Option.value members ~default:0 }
                 in
                 { here= size (Some records) members_here
                 ; there= size records_there members_there
                 ; choice= Option.map choice_of_string choice } )
               records_here } )
       rows )

(* the addresses of the ones that couldn't be copied in the last move, also once that's
   over *)
let list_failed conn : string list Lwt.t =
  let$! uris = Queries.list_failed conn in
  Lwt.return uris

(* [space_rev] is the one it was listed with *)
let put_copied_meta conn ~uri ~meta ~rules ~space_rev ~local_space_rev :
    unit Lwt.t =
  let$! () =
    Queries.put_copied_meta ~uri ~meta ~rules ~space_rev ~local_space_rev conn
  in
  Lwt.return_unit

let put_copied_repo conn ~uri repo : unit Lwt.t =
  let$! () = Queries.put_copied_repo ~uri ~repo:(string_of_state repo) conn in
  Lwt.return_unit

(* the writers of a space that wasn't copied have other revs now, the last of which is this
   one *)
let put_local_space_rev conn ~uri local_space_rev : unit Lwt.t =
  let$! () = Queries.put_local_space_rev ~uri ~local_space_rev conn in
  Lwt.return_unit

(* for when something else than the migration page replaces what's here *)
let forget_meta conn ~uri : unit Lwt.t =
  let$! () = Queries.forget_meta uri conn in
  Lwt.return_unit

let forget_repo conn ~uri : unit Lwt.t =
  let$! () = Queries.forget_repo uri conn in
  Lwt.return_unit

let put_checked conn ~uri ~now : unit Lwt.t =
  let$! () = Queries.put_checked ~uri ~checked_at:now conn in
  Lwt.return_unit

let put_problem conn ~uri ~now problem : unit Lwt.t =
  let$! () = Queries.put_problem ~uri ~checked_at:now ~problem conn in
  Lwt.return_unit

(* the person has to say which copy of it to use *)
let put_older_copy conn ~uri ~now ~here ~there : unit Lwt.t =
  let$! () =
    Queries.put_older_copy ~uri ~checked_at:now ~records_here:here.records
      ~records_there:there.records ~members_here:here.members
      ~members_there:there.members conn
  in
  Lwt.return_unit

(* they've said that it's the one that's here. there's nothing to copy then, so what the
   other server has counts as copied *)
let put_kept conn ({uri; repo; space_rev} : listed) : unit Lwt.t =
  let$! () =
    Queries.put_kept ~uri ~repo:(string_of_state repo) ~space_rev conn
  in
  Lwt.return_unit

(* they've said that it's the other server's. that one isn't here yet, so that's a problem
   until it is *)
let put_replaced conn ~uri : unit Lwt.t =
  let$! () =
    Queries.put_replaced ~uri ~problem:"It hasn't been copied yet." conn
  in
  Lwt.return_unit

(* the person goes on without the ones that have a problem now *)
let accept_problems conn : unit Lwt.t =
  let$! () = Queries.accept_problems conn in
  Lwt.return_unit

(* what was copied stays known, but what the person chose doesn't. they're asked again then,
   also if there isn't much more here anymore *)
let start_over conn : unit Lwt.t =
  let$! () = Queries.start_over conn in
  Lwt.return_unit

(* the account wasn't used here since [before] *)
let rename_move conn ~before ~now : unit Lwt.t =
  let$! () = Queries.rename_move ~before ~now conn in
  Lwt.return_unit

let delete conn ~uri : unit Lwt.t =
  let$! () = Queries.delete uri conn in
  Lwt.return_unit

(* once the account has moved, only what's still on the other server is of interest *)
let delete_finished conn : unit Lwt.t =
  let$! () = Queries.delete_finished conn in
  Lwt.return_unit
