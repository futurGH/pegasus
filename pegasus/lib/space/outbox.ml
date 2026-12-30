(* notices about spaces that have to arrive, however long that takes. they're in the main
   database until they have, or until there's no point in trying anymore.

   they're added right before the change that they're about is saved. so none can get lost,
   but there can be one for a change that wasn't saved after all. that's why whoever sends
   them has to look at how things are by then *)

module Space_uri = Util.Space_uri

type kind =
  | Repo_changed  (** for the authority of the space *)
  | Space_deleted of Store.registration
  | Registration_expired of Store.registration * Mist.Tid.t
      (** with the space's rev when that was noticed *)

type notice =
  { id: int
  ; version: int
  ; did: string  (** the account that it's from *)
  ; space: string
  ; recipient: string
        (** the host that it goes to, or the authority's did if that isn't known *)
  ; kind: kind
  ; attempts: int  (** that have failed *)
  ; expires_at: int }

(* what it means to be sent by the same one, or to the same one. what's from an app's
   point of view a notice from the space's authority has nothing to do with what the same
   account writes to other spaces *)

let is_for_app = function
  | Repo_changed ->
      false
  | Space_deleted _ | Registration_expired _ ->
      true

let sender {did; kind; _} = if is_for_app kind then "app:" ^ did else did

module Queries = struct
  let put_repo_notices =
    [%rapper
      execute
        {sql| INSERT INTO space_notice (did, space, recipient, kind,
                next_attempt_at, expires_at)
              SELECT %string{did}, json_extract(value, '$[0]'),
                json_extract(value, '$[1]'), 'repo', %int{now},
                %int{expires_at}
              FROM json_each(%string{spaces}) WHERE TRUE
              ON CONFLICT (did, space, endpoint, token) DO UPDATE SET
                recipient = excluded.recipient,
                version = version + 1, attempts = 0,
                next_attempt_at = excluded.next_attempt_at,
                expires_at = excluded.expires_at
        |sql}]

  let put_app_notices =
    [%rapper
      execute
        {sql| INSERT INTO space_notice (did, space, endpoint, token, recipient,
                kind, space_rev, next_attempt_at, expires_at)
              SELECT %string{did}, %string{space}, json_extract(value, '$[0]'),
                json_extract(value, '$[1]'), json_extract(value, '$[2]'),
                %string{kind}, %string?{space_rev}, %int{now},
                %int{expires_at}
              FROM json_each(%string{apps}) WHERE TRUE
              ON CONFLICT (did, space, endpoint, token) DO UPDATE SET
                kind = excluded.kind, space_rev = excluded.space_rev,
                version = version + 1, attempts = 0,
                next_attempt_at = excluded.next_attempt_at,
                expires_at = excluded.expires_at
        |sql}]

  (* no notice has to wait until after [latest], so if one does, the clock was set
     back *)
  let list_due =
    [%rapper
      get_many
        {sql| SELECT @int{id}, @int{version}, @string{did}, @string{space},
                @string{endpoint}, @string{token}, @string{recipient},
                @string{kind}, @string?{space_rev}, @int{attempts},
                @int{expires_at}
              FROM space_notice
              WHERE (next_attempt_at <= %int{now}
                OR next_attempt_at > %int{latest})
              AND id NOT IN (SELECT value FROM json_each(%string{ids}))
              AND CASE WHEN endpoint = '' THEN did ELSE 'app:' || did END
                NOT IN (SELECT value FROM json_each(%string{senders}))
              AND recipient
                NOT IN (SELECT value FROM json_each(%string{hosts}))
              AND (
                recipient IN (SELECT value FROM json_each(%string{proven}))
                OR (
                  %int{for_unproven} = 1
                  AND CASE WHEN endpoint = '' THEN did ELSE 'app:' || did END
                    NOT IN (SELECT value FROM json_each(%string{to_proven}))
                )
              )
              ORDER BY next_attempt_at, id
              LIMIT %int{limit}
        |sql}]

  let remove =
    [%rapper
      execute
        {sql| DELETE FROM space_notice
              WHERE id = %int{id} AND version = %int{version}
        |sql}]

  let try_later =
    [%rapper
      execute
        {sql| UPDATE space_notice SET recipient = %string{recipient},
                attempts = attempts + 1,
                next_attempt_at = %int{next_attempt_at}
              WHERE id = %int{id} AND version = %int{version}
        |sql}]

  let renew_app_notices =
    [%rapper
      execute
        {sql| UPDATE space_notice SET version = version + 1, attempts = 0,
                next_attempt_at = %int{now}, expires_at = %int{expires_at}
              WHERE did = %string{did} AND endpoint <> ''
        |sql}]

  let get_deletion =
    [%rapper
      get_opt
        {sql| SELECT @int{id} FROM space_notice
              WHERE did = %string{did} AND space = %string{space}
              AND kind = 'deleted'
              LIMIT 1
        |sql}]
end

(* when to try again after this many failures, before it's shortened at random *)
let delay kind ~attempts =
  match kind with
  | Repo_changed ->
      Int.min Util.Time.hour (Util.Time.minute lsl Int.min 10 (attempts - 1))
  | Space_deleted _ | Registration_expired _ -> (
    match attempts with
    | 1 ->
        Util.Time.minute
    | 2 ->
        10 * Util.Time.minute
    | 3 ->
        Util.Time.hour
    | 4 ->
        6 * Util.Time.hour
    | _ ->
        12 * Util.Time.hour )

let max_delay = 12 * Util.Time.hour

(* the first failure after this time is the last one *)

let time_for_authorities = Util.Time.day

let time_for_apps = 3 * Util.Time.day

(* whether there could be something to send since the last look *)
let has_new = ref false

let woken : unit Lwt_condition.t = Lwt_condition.create ()

(* has to be called after notices were added, once what they're about is saved *)
let wake () = if !has_new then Lwt_condition.broadcast woken ()

(* adding notices. a new one replaces one that hasn't arrived yet, and is sent at once *)

let add_repo_notices ~did (spaces : Space_uri.space list) conn =
  if List.is_empty spaces then Lwt.return_ok ()
  else (
    has_new := true ;
    let now = !Clock.now () in
    let spaces =
      List.map
        (fun (space : Space_uri.space) ->
          `List
            [ `String (Space_uri.space_to_string space)
            ; `String
                (Option.value
                   (Remote.known_host space.authority)
                   ~default:space.authority ) ] )
        spaces
    in
    Queries.put_repo_notices ~did
      ~spaces:(Yojson.Safe.to_string (`List spaces))
      ~now
      ~expires_at:(now + time_for_authorities)
      conn )

(* what apps weren't told while the account [did] was deactivated is sent once it's active
   again, as if it was new *)
let renew_app_notices ~did conn =
  has_new := true ;
  let now = !Clock.now () in
  Queries.renew_app_notices ~did ~now ~expires_at:(now + time_for_apps) conn

let put_repo_notices ~did spaces db : unit Lwt.t =
  if List.is_empty spaces then Lwt.return_unit
  else Util.Sqlite.use_pool db (add_repo_notices ~did spaces)

let put_app_notices (space : Space_uri.space) ?space_rev
    (registrations : Store.registration list) db : unit Lwt.t =
  if List.is_empty registrations then Lwt.return_unit
  else (
    has_new := true ;
    let now = !Clock.now () in
    let host_of ({endpoint; _} : Store.registration) =
      Remote.host_of_endpoint endpoint
    in
    (* the ones that are most likely to answer are told first *)
    let registrations =
      List.map (fun app -> (Room.get_speed (host_of app), app)) registrations
      |> List.stable_sort (fun (a, _) (b, _) -> compare a b)
      |> List.map snd
    in
    let apps =
      List.map
        (fun ({endpoint; token} as app : Store.registration) ->
          `List [`String endpoint; `String token; `String (host_of app)] )
        registrations
    in
    Util.Sqlite.use_pool db
    @@ Queries.put_app_notices ~did:space.authority
         ~space:(Space_uri.space_to_string space)
         ~apps:(Yojson.Safe.to_string (`List apps))
         ~kind:(if space_rev = None then "deleted" else "expired")
         ~space_rev ~now ~expires_at:(now + time_for_apps) )

let put_deletions space registrations db =
  put_app_notices space registrations db

let put_expirations space ~space_rev registrations db =
  put_app_notices space ~space_rev registrations db

(* sending them *)

(* what it's time for, starting with what has waited the longest. except for [ids], and
   for what there's no place for now *)
let list_due ~ids ~(full : Room.full) ~limit db : notice list Lwt.t =
  let strings values =
    Yojson.Safe.to_string (`List (List.map (fun s -> `String s) values))
  in
  let now = !Clock.now () in
  let%lwt rows =
    Util.Sqlite.use_pool db
    @@ Queries.list_due ~limit ~now ~latest:(now + max_delay)
         ~ids:(Yojson.Safe.to_string (`List (List.map (fun id -> `Int id) ids)))
         ~senders:(strings full.senders) ~hosts:(strings full.hosts)
         ~proven:
           (strings
              (if full.unproven = `Senders [] then [] else Room.list_proven ()) )
         ~for_unproven:(Bool.to_int (full.unproven <> `Everyone))
         ~to_proven:
           (strings
              ( match full.unproven with
              | `Senders senders ->
                  senders
              | `Everyone ->
                  [] ) )
  in
  Lwt.return
    (List.map
       (fun ( id
            , version
            , did
            , space
            , endpoint
            , token
            , recipient
            , kind
            , space_rev
            , attempts
            , expires_at ) ->
         let app : Store.registration = {endpoint; token} in
         let kind =
           match (kind, space_rev) with
           | "expired", Some space_rev ->
               Registration_expired (app, space_rev)
           | "deleted", _ ->
               Space_deleted app
           | _ ->
               Repo_changed
         in
         {id; version; did; space; recipient; kind; attempts; expires_at} )
       rows )

(* these do nothing if the notice was replaced since it was read *)

let remove {id; version; _} db : unit Lwt.t =
  Util.Sqlite.use_pool db @@ Queries.remove ~id ~version

let try_later {id; version; space; recipient; kind; attempts; _} db : unit Lwt.t
    =
  let delay = !Clock.jitter (delay kind ~attempts:(attempts + 1)) in
  (* where it goes could be known by now, or have changed *)
  let recipient =
    match (kind, Space_uri.parse_space space) with
    | Repo_changed, Some {authority; _} ->
        Option.value (Remote.known_host authority) ~default:recipient
    | _ ->
        recipient
  in
  Util.Sqlite.use_pool db
  @@ Queries.try_later ~id ~version ~recipient
       ~next_attempt_at:(!Clock.now () + delay)

(* whether there's an app that still has to be told that a space was deleted *)
let has_deletion (space : Space_uri.space) db : bool Lwt.t =
  let%lwt id =
    Util.Sqlite.use_pool db
    @@ Queries.get_deletion ~did:space.authority
         ~space:(Space_uri.space_to_string space)
  in
  Lwt.return (Option.is_some id)
