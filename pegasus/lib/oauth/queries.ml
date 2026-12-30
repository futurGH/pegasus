[@@@warning "-missing-record-field-pattern"]

open Types

let insert_par_request conn req =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       execute
         {sql|
        INSERT INTO oauth_requests (request_id, client_id, request_data, dpop_jkt, client_auth, expires_at, created_at)
        VALUES (%string{request_id}, %string{client_id}, %string{request_data}, %string?{dpop_jkt}, %string?{client_auth}, %int{expires_at}, %int{created_at})
      |sql}
         record_in]
       req

let get_par_request conn request_id =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       get_opt
         {sql|
        SELECT @string{request_id}, @string{client_id}, @string{request_data},
               @string?{dpop_jkt}, @string?{client_auth}, @int{expires_at}, @int{created_at}
        FROM oauth_requests
        WHERE request_id = %string{request_id}
        AND expires_at > %int{now}
      |sql}
         record_out]
       ~request_id ~now:(Util.Time.now_ms ())

let insert_auth_code conn code =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       execute
         {sql|
        INSERT INTO oauth_codes (code, request_id, scope, shown_to, authorized_by, authorized_at, expires_at, used)
        VALUES (%string{code}, %string{request_id}, %string?{scope}, %string?{shown_to}, %string?{authorized_by}, %int?{authorized_at}, %int{expires_at}, 0)
      |sql}
         record_in]
       code

let get_auth_code conn code =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       get_opt
         {sql|
        SELECT @string{code}, @string{request_id}, @string?{scope}, @string?{shown_to}, @string?{authorized_by},
               @int?{authorized_at}, @string?{authorized_ip},
               @string?{authorized_user_agent}, @int{expires_at}, @bool{used}
        FROM oauth_codes
        WHERE code = %string{code}
      |sql}
         record_out]
       ~code

let activate_auth_code conn code did ~ip ~user_agent =
  let authorized_at = Util.Time.now_ms () in
  Util.Sqlite.use_pool conn
  @@ [%rapper
       execute
         {sql|
        UPDATE oauth_codes
        SET authorized_by = %string{did},
            authorized_at = %int{authorized_at},
            authorized_ip = %string{ip},
            authorized_user_agent = %string?{user_agent}
        WHERE code = %string{code}
      |sql}]
       ~did ~authorized_at ~ip ~user_agent ~code

let delete_auth_code conn code =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       execute {sql| DELETE FROM oauth_codes WHERE code = %string{code} |sql}]
       ~code

let consume_auth_code conn code =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       get_opt
         {sql|
        UPDATE oauth_codes
        SET used = 1
        WHERE code = %string{code} AND used = 0
        RETURNING @string{code}, @string{request_id}, @string?{scope}, @string?{shown_to}, @string?{authorized_by},
                  @int?{authorized_at}, @string?{authorized_ip},
                  @string?{authorized_user_agent}, @int{expires_at}, @bool{used}
      |sql}
         record_out]
       ~code

let insert_token =
  [%rapper
    execute
      {sql|
         INSERT INTO oauth_tokens (session_id, refresh_token, client_id, did, dpop_jkt, client_auth, scope, created_at, last_refreshed_at, session_expires_at, expires_at, last_ip, last_user_agent)
         VALUES (%string{session_id}, %string{refresh_token}, %string{client_id}, %string{did}, %string{dpop_jkt}, %string?{client_auth}, %string{scope}, %int{created_at}, %int{last_refreshed_at}, %int{session_expires_at}, %int{expires_at}, %string{last_ip}, %string?{last_user_agent})
      |sql}
      record_in]

let insert_oauth_token conn token =
  Util.Sqlite.use_pool conn @@ insert_token token

(* for a consumed code, which is still there unless everyone was signed out of the
   account since it was authorized. returns whether it is *)
let insert_oauth_token_for_code conn ~code token =
  let has_code =
    [%rapper
      get_one
        {sql| SELECT EXISTS (
                SELECT 1 FROM oauth_codes WHERE code = %string{code}
              ) AS @bool{has_code}
        |sql}]
  in
  Util.Sqlite.use_pool conn
  @@ fun db ->
  Util.Sqlite.transact ~immediate:true db (fun () ->
      let open Lwt_result.Syntax in
      let* has_code = has_code ~code db in
      let* () = if has_code then insert_token token db else Lwt.return_ok () in
      Lwt.return_ok has_code )

let get_oauth_token_by_refresh conn refresh_token =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       get_opt
         {sql|
        SELECT @string{session_id}, @string{refresh_token}, @string{client_id}, @string{did},
               @string{dpop_jkt}, @string?{client_auth}, @string{scope}, @int{created_at},
               @int{last_refreshed_at}, @int{session_expires_at}, @int{expires_at},
               @string{last_ip}, @string?{last_user_agent}
        FROM oauth_tokens
        WHERE refresh_token = %string{refresh_token}
      |sql}
         record_out]
       ~refresh_token

let get_oauth_token_by_session conn ~session_id ~did ~dpop_jkt =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       get_opt
         {sql|
        SELECT @string{scope}, @string{client_id}, @int{session_expires_at}
        FROM oauth_tokens
        WHERE session_id = %string{session_id}
          AND did = %string{did} AND dpop_jkt = %string{dpop_jkt}
      |sql}]
       ~session_id ~did ~dpop_jkt

(* false if the session ended or was refreshed by another request meanwhile *)
let update_oauth_token conn ~old_refresh_token ~new_refresh_token ~client_auth
    ~expires_at : bool Lwt.t =
  let now_ms = Util.Time.now_ms () in
  Lwt.map Option.is_some @@ Util.Sqlite.use_pool conn
  @@ [%rapper
       get_opt
         {sql|
        UPDATE oauth_tokens
        SET refresh_token = %string{new_refresh_token},
            client_auth = %string{client_auth},
            expires_at = %int{expires_at},
            last_refreshed_at = %int{now_ms}
        WHERE refresh_token = %string{old_refresh_token}
        RETURNING @string{session_id}
      |sql}]
       ~new_refresh_token ~client_auth ~expires_at ~now_ms ~old_refresh_token

let delete_oauth_token_by_refresh conn refresh_token =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       execute
         {sql|
        DELETE FROM oauth_tokens WHERE refresh_token = %string{refresh_token}
      |sql}]
       ~refresh_token

let get_oauth_tokens_by_did conn did =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       get_many
         {sql|
        SELECT @string{session_id}, @string{refresh_token}, @string{client_id}, @string{did},
                @string{dpop_jkt}, @string?{client_auth}, @string{scope}, @int{created_at},
               @int{last_refreshed_at}, @int{session_expires_at}, @int{expires_at},
               @string{last_ip}, @string?{last_user_agent}
        FROM oauth_tokens
        WHERE did = %string{did}
        ORDER BY session_expires_at ASC
      |sql}
         record_out]
       ~did

let get_distinct_clients_by_did conn did =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       get_many
         {sql|
        SELECT DISTINCT @string{client_id}, MAX(@int{last_refreshed_at}) as last_refreshed_at
        FROM oauth_tokens
        WHERE did = %string{did}
        GROUP BY client_id
        ORDER BY last_refreshed_at DESC
      |sql}]
       ~did

let get_distinct_devices_by_did conn did =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       get_many
         {sql|
        SELECT @string{last_ip}, @string?{last_user_agent},
               MAX(@int{last_refreshed_at}) as last_refreshed_at
        FROM oauth_tokens
        WHERE did = %string{did}
        GROUP BY last_ip, last_user_agent
        ORDER BY last_refreshed_at DESC
      |sql}]
       ~did

let delete_oauth_tokens_by_client conn ~did ~client_id =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       execute
         {sql|
        DELETE FROM oauth_tokens
        WHERE did = %string{did} AND client_id = %string{client_id}
      |sql}]
       ~did ~client_id

let delete_oauth_tokens_by_device conn ~did ~last_ip ~last_user_agent =
  Util.Sqlite.use_pool conn
  @@ [%rapper
       execute
         {sql|
        DELETE FROM oauth_tokens
        WHERE did = %string{did} AND last_ip = %string{last_ip}
          AND (last_user_agent = %string?{last_user_agent} OR (last_user_agent IS NULL AND %string?{last_user_agent} IS NULL))
      |sql}]
       ~did ~last_ip ~last_user_agent
