open Util.Rapper

module Types = struct
  type actor =
    { id: int
    ; did: string
    ; handle: string
    ; email: string
    ; email_confirmed_at: int option
    ; password_hash: string
    ; signing_key: string
    ; preferences: Yojson.Safe.t
    ; created_at: int
    ; sessions_since: int
          (** whoever signed in before this isn't signed in anymore. the same as
              [created_at], unless everyone was signed out since then *)
    ; deactivated_at: int option
    ; pending_email: string option
    ; email_2fa_enabled: int
    ; totp_secret: bytes option
    ; totp_verified_at: int option
    ; kem_key: string option }

  type invite_code = {code: string; did: string; remaining: int}

  type email_code = {code: string; expires_at: int}

  type firehose_event = {seq: int; time: int; t: string; data: bytes}

  (* an account has one key of each kind *)
  type key_purpose = Signing | Kem

  type reserved_key =
    {key_did: string; did: string option; private_key: string; created_at: int}
end

open Types

module Queries = struct
  let create_actor =
    [%rapper
      execute
        {sql| INSERT INTO actors (
                has_older_cookies,
                did,
                handle,
                email,
                password_hash,
                signing_key,
                kem_key,
                preferences,
                created_at,
                deactivated_at
              ) VALUES (
                0,
                %string{did},
                %string{handle},
                %string{email},
                %string{password_hash},
                %string{signing_key},
                %string{kem_key},
                %Json{preferences},
                %int{created_at},
                %int?{deactivated_at}
              )
        |sql}]

  (* finds by whichever one is given *)
  let get_actor =
    [%rapper
      get_opt
        {sql| SELECT @int{id}, @string{did}, @string{handle}, @string{email}, @int?{email_confirmed_at}, @string{password_hash}, @string{signing_key}, @Json{preferences}, @int{created_at}, COALESCE(signed_out_at, created_at) AS @int{sessions_since}, @int?{deactivated_at}, @string?{pending_email}, COALESCE(@int{email_2fa_enabled}, 0), @Blob?{totp_secret}, @int?{totp_verified_at}, @string?{kem_key}
              FROM actors WHERE did = %string?{did} OR handle = %string?{handle} OR email = %string?{email}
              LIMIT 1
        |sql}
        record_out]

  let get_actor_keys =
    [%rapper
      get_opt
        {sql| SELECT @string{signing_key}, @string?{kem_key}
              FROM actors WHERE did = %string{did}
        |sql}]

  let get_session_starts =
    [%rapper
      get_many
        {sql| SELECT @string{did}, COALESCE(signed_out_at, created_at) AS @int{sessions_since}, @bool{has_older_cookies}
              FROM actors WHERE did IN (%list{%string{dids}})
        |sql}]

  let activate_actor =
    [%rapper
      execute
        {sql| UPDATE actors SET deactivated_at = NULL WHERE did = %string{did}
        |sql}]

  let deactivate_actor =
    [%rapper
      execute
        {sql| UPDATE actors SET deactivated_at = %int{deactivated_at} WHERE did = %string{did}
        |sql}]

  let is_identity_confirmed =
    [%rapper
      get_opt
        {sql| SELECT @bool{identity_confirmed} FROM actors WHERE did = %string{did}
        |sql}]

  let set_identity_confirmed =
    [%rapper
      execute
        {sql| UPDATE actors SET identity_confirmed = %bool{identity_confirmed}
              WHERE did = %string{did}
        |sql}]

  let delete_actor =
    [%rapper
      execute {sql| DELETE FROM actors WHERE did = %string{did}
        |sql}]

  let update_actor_handle =
    [%rapper
      execute
        {sql| UPDATE actors SET handle = %string{handle} WHERE did = %string{did}
        |sql}]

  let list_actors =
    [%rapper
      get_many
        {sql| SELECT @int{id}, @string{did}, @string{handle}, @string{email}, @int?{email_confirmed_at}, @string{password_hash}, @string{signing_key}, @Json{preferences}, @int{created_at}, COALESCE(signed_out_at, created_at) AS @int{sessions_since}, @int?{deactivated_at}, @string?{pending_email}, COALESCE(@int{email_2fa_enabled}, 0), @Blob?{totp_secret}, @int?{totp_verified_at}, @string?{kem_key}
              FROM actors
              WHERE did > %string{cursor}
              AND deactivated_at IS NULL
              ORDER BY did ASC LIMIT %int{limit}
        |sql}
        record_out]

  let put_preferences =
    [%rapper
      execute
        {sql| UPDATE actors SET preferences = %Json{preferences} WHERE did = %string{did}
        |sql}]

  (* invites *)
  let create_invite =
    [%rapper
      execute
        {sql| INSERT INTO invite_codes (code, did, remaining)
              VALUES (%string{code}, %string{did}, %int{remaining})
        |sql}]

  let get_invite =
    [%rapper
      get_opt
        {sql| SELECT @string{code}, @string{did}, @int{remaining}
              FROM invite_codes WHERE code = %string{code}
        |sql}
        record_out]

  let use_invite =
    [%rapper
      get_opt
        {sql| UPDATE invite_codes SET remaining = remaining - 1
              WHERE code = %string{code} AND remaining > 0
              RETURNING @int{remaining}
        |sql}]

  let return_invite =
    [%rapper
      execute
        {sql| UPDATE invite_codes SET remaining = remaining + 1
              WHERE code = %string{code}
        |sql}]

  let list_invites =
    [%rapper
      get_many
        {sql| SELECT @string{code}, @string{did}, @int{remaining}
              FROM invite_codes
              ORDER BY rowid DESC
              LIMIT %int{limit}
        |sql}
        record_out]

  let delete_invite =
    [%rapper
      execute
        {sql| DELETE FROM invite_codes WHERE code = %string{code}
        |sql}]

  let update_invite =
    [%rapper
      execute
        {sql| UPDATE invite_codes SET did = %string{did}, remaining = %int{remaining}
              WHERE code = %string{code}
        |sql}]

  let list_actors_filtered =
    [%rapper
      get_many
        {sql| SELECT @int{id}, @string{did}, @string{handle}, @string{email}, @int?{email_confirmed_at}, @string{password_hash}, @string{signing_key}, @Json{preferences}, @int{created_at}, COALESCE(signed_out_at, created_at) AS @int{sessions_since}, @int?{deactivated_at}, @string?{pending_email}, COALESCE(@int{email_2fa_enabled}, 0), @Blob?{totp_secret}, @int?{totp_verified_at}, @string?{kem_key}
              FROM actors
              WHERE (did LIKE '%' || %string{filter} || '%'
                  OR handle LIKE '%' || %string{filter} || '%'
                  OR email LIKE '%' || %string{filter} || '%')
              AND did > %string{cursor}
              ORDER BY did ASC LIMIT %int{limit}
        |sql}
        record_out]

  (* reads the table itself, because a damaged index can be missing some of them *)
  let list_dids =
    [%rapper
      get_many
        {sql| SELECT @string{did} FROM actors NOT INDEXED ORDER BY did |sql}
        syntax_off]
      ()

  let list_all_actors =
    [%rapper
      get_many
        {sql| SELECT @int{id}, @string{did}, @string{handle}, @string{email}, @int?{email_confirmed_at}, @string{password_hash}, @string{signing_key}, @Json{preferences}, @int{created_at}, COALESCE(signed_out_at, created_at) AS @int{sessions_since}, @int?{deactivated_at}, @string?{pending_email}, COALESCE(@int{email_2fa_enabled}, 0), @Blob?{totp_secret}, @int?{totp_verified_at}, @string?{kem_key}
              FROM actors
              WHERE did > %string{cursor}
              ORDER BY did ASC LIMIT %int{limit}
        |sql}
        record_out]

  (* reserved keys *)
  let create_reserved_key =
    [%rapper
      execute
        {sql| INSERT INTO reserved_keys (key_did, did, purpose, private_key, created_at)
              VALUES (%string{key_did}, %string?{did}, %string{purpose}, %string{private_key}, %int{created_at})
        |sql}]

  let get_reserved_key_by_did =
    [%rapper
      get_opt
        {sql| SELECT @string{key_did}, @string?{did}, @string{private_key}, @int{created_at}
              FROM reserved_keys
              WHERE did = %string{did} AND purpose = %string{purpose}
        |sql}
        record_out]

  let get_reserved_key key_did =
    [%rapper
      get_opt
        {sql| SELECT @string{key_did}, @string?{did}, @string{private_key}, @int{created_at}
              FROM reserved_keys WHERE key_did = %string{key_did}
        |sql}
        record_out]
      key_did

  let delete_reserved_key =
    [%rapper
      execute
        {sql| DELETE FROM reserved_keys WHERE key_did = %string{key_did}
        |sql}]

  let delete_reserved_keys_by_did =
    [%rapper
      execute
        {sql| DELETE FROM reserved_keys WHERE did = %string{did}
        |sql}]

  (* emailed codes *)
  let set_email_code =
    [%rapper
      execute
        {sql| INSERT INTO email_codes (did, purpose, code, expires_at)
              VALUES (%string{did}, %string{purpose}, %string{code}, %int{expires_at})
              ON CONFLICT (did, purpose)
              DO UPDATE SET code = excluded.code, expires_at = excluded.expires_at
        |sql}]

  let get_email_code =
    [%rapper
      get_opt
        {sql| SELECT @string{code}, @int{expires_at} FROM email_codes
              WHERE did = %string{did} AND purpose = %string{purpose}
        |sql}
        record_out]

  let get_did_by_email_code =
    [%rapper
      get_opt
        {sql| SELECT @string{did} FROM email_codes
              WHERE purpose = %string{purpose} AND code = %string{code}
              LIMIT 1
        |sql}]

  let delete_email_code =
    [%rapper
      execute
        {sql| DELETE FROM email_codes
              WHERE did = %string{did} AND purpose = %string{purpose}
        |sql}]

  let delete_email_codes =
    [%rapper
      execute {sql| DELETE FROM email_codes WHERE did = %string{did} |sql}]

  let set_pending_email =
    [%rapper
      execute
        {sql| UPDATE actors SET pending_email = %string?{pending_email}
              WHERE did = %string{did}
        |sql}]

  let add_kem_key =
    [%rapper
      execute
        {sql| UPDATE actors SET kem_key = %string{kem_key}
              WHERE did = %string{did} AND kem_key IS NULL
        |sql}]

  let update_password =
    [%rapper
      execute
        {sql| UPDATE actors SET password_hash = %string{password_hash}
              WHERE did = %string{did}
        |sql}]

  let update_email =
    [%rapper
      execute
        {sql| UPDATE actors SET email = %string{email}, email_confirmed_at = NULL, pending_email = NULL
              WHERE did = %string{did}
        |sql}]

  let confirm_email =
    [%rapper
      execute
        {sql| UPDATE actors SET email_confirmed_at = %int{confirmed_at}
              WHERE did = %string{did}
        |sql}]

  (* a trigger deletes the account's sessions and codes *)
  let set_signed_out_at =
    [%rapper
      execute
        {sql| UPDATE actors SET signed_out_at = %int{signed_out_at}, has_older_cookies = 0
              WHERE did = %string{did}
        |sql}]

  let replace_login =
    [%rapper
      execute
        {sql| UPDATE actors SET
                password_hash = %string{password_hash},
                email = %string{email},
                email_confirmed_at =
                  CASE email WHEN %string{email} THEN email_confirmed_at END,
                pending_email = NULL,
                email_2fa_enabled = 0,
                totp_secret = NULL,
                totp_verified_at = NULL
              WHERE did = %string{did}
        |sql}]

  let delete_passkeys =
    [%rapper execute {sql| DELETE FROM passkeys WHERE did = %string{did} |sql}]

  let delete_passkey_challenges =
    [%rapper
      execute
        {sql| DELETE FROM passkey_challenges WHERE did = %string{did} |sql}]

  let delete_security_keys =
    [%rapper
      execute {sql| DELETE FROM security_keys WHERE did = %string{did} |sql}]

  let delete_backup_codes =
    [%rapper
      execute {sql| DELETE FROM backup_codes WHERE did = %string{did} |sql}]

  (* firehose *)
  let firehose_insert =
    [%rapper
      get_one
        {sql| INSERT INTO firehose (time, t, data)
              VALUES (%int{time}, %string{t}, %Blob{data})
              RETURNING @int{seq}
        |sql}]

  let firehose_since =
    [%rapper
      get_many
        {sql| SELECT @int{seq}, @int{time}, @string{t}, @Blob{data}
              FROM firehose
              WHERE seq > %int{since}
              ORDER BY seq ASC
              LIMIT %int{limit}
        |sql}
        record_out]

  let firehose_next =
    [%rapper
      get_opt
        {sql| SELECT @int{seq}, @int{time}, @string{t}, @Blob{data}
              FROM firehose
              WHERE seq > %int{cursor}
              ORDER BY seq ASC
              LIMIT 1
        |sql}
        record_out]

  let firehose_latest_seq =
    [%rapper get_one {sql| SELECT MAX(seq) AS @int?{seq} FROM firehose |sql}] ()

  let get_revoked_token =
    [%rapper
      get_opt
        {sql| SELECT @int{revoked_at} FROM revoked_tokens WHERE did = %string{did} AND jti = %string{jti} |sql}]

  let revoke_token =
    [%rapper
      execute
        {sql| INSERT INTO revoked_tokens (did, jti, revoked_at) VALUES (%string{did}, %string{jti}, %int{now}) |sql}]

  (* tokens for spaces. these times are in seconds *)
  let use_space_token =
    [%rapper
      get_opt
        {sql| INSERT INTO space_used_token (key, expires_at)
              VALUES (%string{key}, %int{expires_at})
              ON CONFLICT DO NOTHING
              RETURNING @string{key}
        |sql}]

  let delete_expired_space_tokens =
    [%rapper
      execute
        {sql| DELETE FROM space_used_token WHERE expires_at < %int{now} |sql}]

  let get_revoked_space_credential =
    [%rapper
      get_opt
        {sql| SELECT @int{expires_at} FROM space_revoked_credential
              WHERE space = %string{space} AND jti = %string{jti}
        |sql}]

  let revoke_space_credential =
    [%rapper
      execute
        {sql| INSERT INTO space_revoked_credential (space, jti, expires_at)
              VALUES (%string{space}, %string{jti}, %int{expires_at})
              ON CONFLICT DO UPDATE
                SET expires_at = max(expires_at, excluded.expires_at)
        |sql}]

  let delete_expired_space_credentials =
    [%rapper
      execute
        {sql| DELETE FROM space_revoked_credential
              WHERE expires_at < %int{now}
        |sql}]
end

type t = Util.Sqlite.pool

let pool : t option ref = ref None

let pool_mutex = Lwt_mutex.create ()

let connect ?create () : t Lwt.t =
  match !pool with
  | Some pool ->
      Lwt.return pool
  | None ->
      Lwt_mutex.with_lock pool_mutex (fun () ->
          (* pool might've been initialized while we were waiting for the mutex *)
          match !pool with
          | Some pool ->
              Lwt.return pool
          | None ->
              if create = Some true then
                Util.mkfile_p Util.Constants.pegasus_db_filepath ~perm:0o644 ;
              let%lwt db =
                Util.Sqlite.connect ?create ~write:true
                  Util.Constants.pegasus_db_location
              in
              let%lwt () = Migrations.run_migrations Data_store db in
              pool := Some db ;
              Lwt.return db )

let connect_readonly ?create () =
  if create = Some true then
    Util.mkfile_p Util.Constants.pegasus_db_filepath ~perm:0o644 ;
  let%lwt db =
    Util.Sqlite.connect ?create ~write:false Util.Constants.pegasus_db_location
  in
  let%lwt () = Migrations.run_migrations Data_store db in
  Lwt.return db

(* the private half, and the public half as a did:key *)
let generate_key = function
  | Signing ->
      let privkey, pubkey = Kleidos.K256.generate_keypair () in
      Kleidos.K256.(privkey_to_multikey privkey, pubkey_to_did_key pubkey)
  | Kem ->
      let privkey, pubkey = Kleidos.P256.generate_keypair () in
      Kleidos.P256.(privkey_to_multikey privkey, pubkey_to_did_key pubkey)

let key_purpose_to_string = function Signing -> "signing" | Kem -> "kem"

let get_reserved_key_by_did ~purpose ~did db =
  Queries.get_reserved_key_by_did ~did
    ~purpose:(key_purpose_to_string purpose)
    db

(* what [deactivated_at] is until a new account has a repo, which only takes a
   moment, unless the server stops right then *)
let being_created = 0

(* someone else used it up in the meantime *)
exception Invite_unavailable

(* in the same step as adding the account, so that the code isn't lost if the server
   stops *)
let use_invite_for_actor invite_code db =
  match invite_code with
  | None ->
      Lwt.return_ok ()
  | Some code -> (
    match%lwt Queries.use_invite ~code db with
    | Ok (Some _) ->
        Lwt.return_ok ()
    | Ok None ->
        Lwt.fail Invite_unavailable
    | Error e ->
        Lwt.return_error e )

let create_actor ?deactivated_at ?invite_code ~did ~handle ~email ~password
    ~signing_key ~kem_key conn =
  let password_hash = Bcrypt.hash password |> Bcrypt.string_of_hash in
  let now = Util.Time.now_ms () in
  (* the keys are published right after this *)
  Util.Sqlite.transaction ~immediate:true ~to_disk:true conn (fun db ->
      let open Util.Syntax in
      let$! () = use_invite_for_actor invite_code db in
      let$! () =
        Queries.create_actor ~did ~handle ~email ~password_hash ~signing_key
          ~kem_key ~created_at:now ~deactivated_at
          ~preferences:(Yojson.Safe.from_string "[]")
          db
      in
      Lwt.return_unit )

(* for a did that already exists, and is moving here. uses the keys reserved for
   it, which its owner may be about to publish. returns the signing key. the
   account isn't active yet, and its keys stay reserved until it is, so that it
   gets the same ones if it has to be created again *)
let insert_migrating_actor ?deactivated_at ~did ~handle ~email ~password_hash db
    =
  let open Lwt_result.Syntax in
  let created_at = Util.Time.now_ms () in
  let find_or_generate_key purpose =
    get_reserved_key_by_did ~purpose ~did db
    |> Lwt_result.map (function
      | Some {private_key; _} ->
          private_key
      | None ->
          fst (generate_key purpose) )
  in
  let* signing_key = find_or_generate_key Signing in
  let* kem_key = find_or_generate_key Kem in
  let* () =
    Queries.create_actor ~did ~handle ~email ~password_hash ~signing_key
      ~kem_key ~created_at
      ~deactivated_at:(Some (Option.value deactivated_at ~default:created_at))
      ~preferences:(Yojson.Safe.from_string "[]")
      db
  in
  let* () = Queries.set_identity_confirmed ~did ~identity_confirmed:false db in
  Lwt.return_ok signing_key

let create_migrating_actor ?deactivated_at ?invite_code ~did ~handle ~email
    ~password conn =
  let password_hash = Bcrypt.hash password |> Bcrypt.string_of_hash in
  Util.Sqlite.transaction ~immediate:true ~to_disk:true conn (fun db ->
      let open Util.Syntax in
      let$! () = use_invite_for_actor invite_code db in
      let$! signing_key =
        insert_migrating_actor ?deactivated_at ~did ~handle ~email
          ~password_hash db
      in
      Lwt.return signing_key )

(* whether the did has pointed here since the account was created. always true if it was
   created before that was saved *)
let is_identity_confirmed ~did conn =
  Util.Sqlite.use_pool conn @@ Queries.is_identity_confirmed ~did
  |> Lwt.map (Option.value ~default:false)

(* handles and email addresses are in lower case, except for a few that already
   differed from another one only by case *)
let or_in_lowercase find id =
  let lowercase = String.lowercase_ascii id in
  match%lwt find id with
  | None when lowercase <> id ->
      find lowercase
  | actor ->
      Lwt.return actor

let get_actor_by_handle handle conn =
  handle
  |> or_in_lowercase (fun handle ->
      Util.Sqlite.use_pool conn
      @@ Queries.get_actor ~did:None ~handle:(Some handle) ~email:None )

let get_actor_by_email email conn =
  email
  |> or_in_lowercase (fun email ->
      Util.Sqlite.use_pool conn
      @@ Queries.get_actor ~did:None ~handle:None ~email:(Some email) )

(* an identifier is a did or a handle *)
let get_actor_by_identifier id conn =
  if String.starts_with ~prefix:"did:" id then
    Util.Sqlite.use_pool conn
    @@ Queries.get_actor ~did:(Some id) ~handle:None ~email:None
  else get_actor_by_handle id conn

(* people can log in with their did, handle or email address *)
let get_actor_by_login id conn =
  let find id =
    let first, second =
      if String.contains id '@' then
        (get_actor_by_email, get_actor_by_identifier)
      else (get_actor_by_identifier, get_actor_by_email)
    in
    match%lwt first id conn with
    | Some actor ->
        Lwt.return_some actor
    | None ->
        second id conn
  in
  match%lwt or_in_lowercase find id with
  (* some email addresses were saved with the characters that this removes *)
  | None when Util.trim id <> id ->
      or_in_lowercase find (Util.trim id)
  | actor ->
      Lwt.return actor

(* the keys that were reserved for the account are its own from then on *)
let mark_as_active ~did db =
  let open Lwt_result.Syntax in
  let* () = Queries.activate_actor ~did db in
  Queries.delete_reserved_keys_by_did ~did db

(* since when people can be signed in to each account, and whether they can have cookies
   from before those said that *)
let get_session_starts dids conn : (string * (int * bool)) list Lwt.t =
  if dids = [] then Lwt.return []
  else
    Util.Sqlite.use_pool conn @@ Queries.get_session_starts ~dids
    |> Lwt.map
         (List.map (fun (did, sessions_since, has_older_cookies) ->
              (did, (sessions_since, has_older_cookies)) ) )

let get_sessions_since ~did conn : int option Lwt.t =
  get_session_starts [did] conn
  |> Lwt.map (fun starts -> List.assoc_opt did starts |> Option.map fst)

(* saves [events] for the firehose in the same step, and returns their numbers. [also] is
   done in that step too *)
let activate_actor_with_events ?(also = fun _ -> Lwt.return_ok ()) ~events did
    conn : int list Lwt.t =
  Util.Sqlite.use_pool conn
  @@ fun db ->
  Util.Sqlite.transact ~immediate:true db (fun () ->
      let open Util.Syntax in
      let$! () = mark_as_active ~did db in
      let$! () = also db in
      let rec save seqs = function
        | [] ->
            Lwt.return_ok (List.rev seqs)
        | (t, time, data) :: rest ->
            let$! seq = Queries.firehose_insert ~time ~t ~data db in
            save (seq :: seqs) rest
      in
      save [] events )

let activate_actor did conn =
  Util.Sqlite.use_pool conn (fun conn ->
      Util.Sqlite.transact conn (fun () -> mark_as_active ~did conn) )

let deactivate_actor did conn =
  let deactivated_at = Util.Time.now_ms () in
  Util.Sqlite.use_pool conn @@ Queries.deactivate_actor ~did ~deactivated_at

(* [unused_invite] can be used again then *)
let delete_actor ?unused_invite did conn =
  Util.Sqlite.transaction ~immediate:true conn (fun db ->
      let open Util.Syntax in
      let$! () = Queries.delete_actor ~did db in
      match unused_invite with
      | Some code ->
          let$! () = Queries.return_invite ~code db in
          Lwt.return_unit
      | None ->
          Lwt.return_unit )

let update_actor_handle ~did ~handle conn =
  Util.Sqlite.use_pool conn @@ Queries.update_actor_handle ~did ~handle

let try_login ~id ~password conn =
  match%lwt get_actor_by_login id conn with
  | None ->
      Lwt.return_none
  | Some actor -> (
      let password_hash = actor.password_hash |> Bcrypt.hash_of_string in
      match Bcrypt.verify password password_hash with
      | true ->
          Lwt.return_some actor
      | _ ->
          Lwt.return_none )

let list_actors ?(cursor = "") ?(limit = 100) conn =
  Util.Sqlite.use_pool conn @@ Queries.list_actors ~cursor ~limit

(* of every account, also deactivated ones *)
let list_dids conn = Util.Sqlite.use_pool conn Queries.list_dids

let put_preferences ~did ~prefs conn =
  Util.Sqlite.use_pool conn @@ Queries.put_preferences ~did ~preferences:prefs

(* invite codes *)
let create_invite ~code ~did ~remaining conn =
  Util.Sqlite.use_pool conn @@ Queries.create_invite ~code ~did ~remaining

let get_invite ~code conn =
  Util.Sqlite.use_pool conn @@ Queries.get_invite ~code

(* for a code that someone typed, where a phone may have added a capital letter. a
   code that an admin chose can have some too, so an exact match goes first *)
let find_invite ~code conn =
  match%lwt get_invite ~code conn with
  | Some invite ->
      Lwt.return_some invite
  | None ->
      get_invite ~code:(String.lowercase_ascii code) conn

(* newest first *)
let list_invites ?(limit = 100) conn =
  Util.Sqlite.use_pool conn @@ Queries.list_invites ~limit

let delete_invite ~code conn =
  Util.Sqlite.use_pool conn @@ Queries.delete_invite ~code

let update_invite ~code ~did ~remaining conn =
  Util.Sqlite.use_pool conn @@ Queries.update_invite ~code ~did ~remaining

let list_actors_filtered ?(cursor = "") ?(limit = 100) ~filter conn =
  if String.length filter = 0 then
    Util.Sqlite.use_pool conn @@ Queries.list_all_actors ~cursor ~limit
  else
    Util.Sqlite.use_pool conn
    @@ Queries.list_actors_filtered ~filter ~cursor ~limit

(* reserved keys *)

(* returns the private half of the key that an account with this did will be
   created with, or of the one it has if it's already here; none if it's here but
   has no such key. like an account's own keys, it's safely on disk by then, and
   can be published *)
let reserve_key ~purpose ~did conn =
  Util.Sqlite.use_pool conn
  @@ fun db ->
  Util.Sqlite.commit_to_disk db
  @@ fun db ->
  Util.Sqlite.transact ~immediate:true db (fun () ->
      let open Lwt_result.Syntax in
      let* actor_keys = Queries.get_actor_keys ~did db in
      let* reserved = get_reserved_key_by_did ~purpose ~did db in
      match (actor_keys, reserved) with
      | Some (signing_key, kem_key), _ ->
          Lwt.return_ok
            (match purpose with Signing -> Some signing_key | Kem -> kem_key)
      | None, Some {private_key; _} ->
          Lwt.return_ok (Some private_key)
      | None, None ->
          let private_key, key_did = generate_key purpose in
          let* () =
            Queries.create_reserved_key ~key_did ~did:(Some did)
              ~purpose:(key_purpose_to_string purpose)
              ~private_key ~created_at:(Util.Time.now_ms ()) db
          in
          Lwt.return_ok (Some private_key) )

let get_reserved_key ~key_did conn =
  Util.Sqlite.use_pool conn @@ Queries.get_reserved_key ~key_did

let delete_reserved_key ~key_did conn =
  Util.Sqlite.use_pool conn @@ Queries.delete_reserved_key ~key_did

let delete_reserved_keys_by_did ~did conn =
  Util.Sqlite.use_pool conn @@ Queries.delete_reserved_keys_by_did ~did

(* emailed codes *)
let set_email_code ~did ~purpose ~code ~expires_at conn =
  Util.Sqlite.use_pool conn
  @@ Queries.set_email_code ~did ~purpose ~code ~expires_at

let get_email_code ~did ~purpose conn =
  Util.Sqlite.use_pool conn @@ Queries.get_email_code ~did ~purpose

let get_did_by_email_code ~purpose ~code conn =
  Util.Sqlite.use_pool conn @@ Queries.get_did_by_email_code ~purpose ~code

let delete_email_code ~did ~purpose conn =
  Util.Sqlite.use_pool conn @@ Queries.delete_email_code ~did ~purpose

let set_pending_email ~did ~pending_email conn =
  Util.Sqlite.use_pool conn @@ Queries.set_pending_email ~did ~pending_email

(* codes sent before a change of password or email address don't work after it *)
let updating_credentials ~did conn update =
  Util.Sqlite.use_pool conn (fun conn ->
      Util.Sqlite.transact conn (fun () ->
          let open Util.Syntax in
          let$! () = update conn in
          let$! () = Queries.delete_email_codes ~did conn in
          Lwt.return_ok () ) )

(* does nothing if the account already has one. the key is safely on disk when
   this returns, and can be published: people could encrypt something to it right
   away, and a power cut can otherwise undo recent writes *)
let add_kem_key ~did ~kem_key conn =
  Util.Sqlite.use_pool conn
  @@ fun db -> Util.Sqlite.commit_to_disk db (Queries.add_kem_key ~did ~kem_key)

let update_email ~did ~email conn =
  updating_credentials ~did conn (Queries.update_email ~did ~email)

(* one at a time for each account. if two ended in the same moment, the second one
   wouldn't sign out who signed in after the first *)
let ending_sessions = Util.Keyed_lock.create ()

(* how far a [sessions_since] can be ahead of the clock. it's further if the clock was set
   back since *)
let max_seconds_ahead = 3

(* there's enough time for requests that are being answered. it's always another one than
   [previous], which can be ahead: cookies from then would work again otherwise *)
let find_next_sessions_since ~previous =
  let now = Util.Time.now_ms () in
  let next = ((now + 500) / 1000) + 1 in
  let after_previous = (previous / 1000) + 1 in
  if after_previous <= (now / 1000) + max_seconds_ahead then
    max next after_previous * 1000
  else next * 1000

(* for when [ending_sessions] is locked. returns the account's new [sessions_since] *)
let end_sessions_now ?(also = fun _ -> Lwt.return_ok ()) ~did conn : int Lwt.t =
  let update find_time =
    Util.Sqlite.use_pool conn
    @@ fun db ->
    Util.Sqlite.transact ~immediate:true db (fun () ->
        let open Util.Syntax in
        let$! () = also db in
        let$! starts = Queries.get_session_starts ~dids:[did] db in
        let previous = match starts with [(_, since, _)] -> since | _ -> 0 in
        let signed_out_at = find_time ~previous in
        let$! () = Queries.set_signed_out_at ~did ~signed_out_at db in
        Lwt.return_ok signed_out_at )
  in
  (* all tokens that were made until now are older than that, unless it took too long
     to save it. the ones from later would work then, and could be used to get new
     ones *)
  let rec start () =
    let%lwt since = update find_next_sessions_since in
    if since > Util.Time.now_ms () then Lwt.return since else start ()
  in
  let%lwt since = start () in
  let left = since - Util.Time.now_ms () in
  let%lwt () =
    Lwt_unix.sleep
      (float_of_int (max 0 (min left (max_seconds_ahead * 1000)) + 5) /. 1000.)
  in
  (* they can have saved something after the first time *)
  update (fun ~previous:_ -> since + 1)

(* nobody is signed in to the account anymore after this. tokens and cookies have to be
   from after it, and tokens only know the second they were made in. so this returns in
   the next one. [also] is done in the same step, and has to work twice *)
let end_sessions ?also ~did conn =
  Util.Keyed_lock.with_lock ending_sessions did (fun () ->
      end_sessions_now ?also ~did conn |> Lwt.map ignore )

(* signs everyone out too, because the old password can be known to someone else. returns
   the account's new [sessions_since], or none if [current_hash] isn't its password
   anymore *)
let change_password ~did ~current_hash ~password conn : int option Lwt.t =
  let password_hash = Bcrypt.hash password |> Bcrypt.string_of_hash in
  Util.Keyed_lock.with_lock ending_sessions did
  @@ fun () ->
  match%lwt get_actor_by_identifier did conn with
  | Some actor when actor.password_hash = current_hash ->
      end_sessions_now ~did conn
        ~also:(Queries.update_password ~did ~password_hash)
      |> Lwt.map Option.some
  | _ ->
      Lwt.return_none

(* the same for someone who doesn't need the current one *)
let update_password ~did ~password conn =
  let password_hash = Bcrypt.hash password |> Bcrypt.string_of_hash in
  end_sessions ~did conn ~also:(Queries.update_password ~did ~password_hash)

(* the only way to sign in from now on is with this password. [also] is done in the
   same step *)
let replace_login ?(also = fun _ -> Lwt.return_ok ()) ~did ~email ~password_hash
    conn =
  end_sessions ~did conn ~also:(fun db ->
      let open Util.Syntax in
      let$! () = Queries.replace_login ~did ~email ~password_hash db in
      let$! () = Queries.delete_passkeys ~did db in
      let$! () = Queries.delete_passkey_challenges ~did db in
      let$! () = Queries.delete_security_keys ~did db in
      let$! () = Queries.delete_backup_codes ~did db in
      also db )

let confirm_email ~did conn =
  let confirmed_at = Util.Time.now_ms () in
  Util.Sqlite.use_pool conn @@ Queries.confirm_email ~did ~confirmed_at

(* firehose helpers *)
let append_firehose_event conn ~time ~t ~data : int Lwt.t =
  Util.Sqlite.use_pool conn @@ Queries.firehose_insert ~time ~t ~data

let list_firehose_since conn ~since ~limit : firehose_event list Lwt.t =
  Util.Sqlite.use_pool conn @@ Queries.firehose_since ~since ~limit

let next_firehose_event conn ~cursor : firehose_event option Lwt.t =
  Util.Sqlite.use_pool conn @@ Queries.firehose_next ~cursor

let latest_firehose_seq conn : int option Lwt.t =
  Util.Sqlite.use_pool conn @@ Queries.firehose_latest_seq

let next_firehose_seq conn : int Lwt.t =
  let%lwt seq = Util.Sqlite.use_pool conn Queries.firehose_latest_seq in
  Option.map succ seq |> Option.value ~default:0 |> Lwt.return

(* jwts *)
let is_token_revoked conn ~did ~jti =
  Util.Sqlite.use_pool conn @@ Queries.get_revoked_token ~did ~jti

let revoke_token conn ~did ~jti =
  Util.Sqlite.use_pool conn
  @@ Queries.revoke_token ~did ~jti ~now:(Util.Time.now_ms ())

(* tokens for spaces *)

(* false if it was called with this key before. remembers it until [until], which is
   in seconds *)
let use_space_token ~key ~until conn : bool Lwt.t =
  let%lwt is_new =
    Util.Sqlite.use_pool conn (fun conn ->
        Util.Sqlite.transact ~immediate:true conn (fun () ->
            let open Lwt_result.Syntax in
            let now = Util.Time.now_s () in
            let* () = Queries.delete_expired_space_tokens ~now conn in
            Queries.use_space_token ~key ~expires_at:until conn ) )
  in
  Lwt.return (Option.is_some is_new)

let is_space_credential_revoked ~space ~jti conn : bool Lwt.t =
  let%lwt revoked =
    Util.Sqlite.use_pool conn
    @@ Queries.get_revoked_space_credential ~space ~jti
  in
  Lwt.return (Option.is_some revoked)

(* the ones that would be refused anyway by now. using a token or revoking a credential
   deletes them too *)
let delete_expired_space_tokens conn : unit Lwt.t =
  let now = Util.Time.now_s () in
  let%lwt () =
    Util.Sqlite.use_pool conn @@ Queries.delete_expired_space_tokens ~now
  in
  Util.Sqlite.use_pool conn @@ Queries.delete_expired_space_credentials ~now

(* [until] is when all of them will have expired, in seconds *)
let revoke_space_credentials ~space ~until jtis conn : unit Lwt.t =
  Util.Sqlite.use_pool conn (fun conn ->
      Util.Sqlite.transact ~immediate:true conn (fun () ->
          let open Util.Syntax in
          let now = Util.Time.now_s () in
          let$! () = Queries.delete_expired_space_credentials ~now conn in
          let%lwt () =
            Lwt_list.iter_s
              (fun jti ->
                let$! () =
                  Queries.revoke_space_credential ~space ~jti ~expires_at:until
                    conn
                in
                Lwt.return_unit )
              jtis
          in
          Lwt.return_ok () ) )
