(* remote pds xrpc calls for account migration *)
open Lexicons

type auth_result =
  | AuthSuccess of Hermes.client
  | AuthNeeds2FA
  | AuthError of string

(* the text is shown to the user. [retry] is what they can do if trying again later could
   work, or none if nothing on their page can try again. [what] is left out if it's
   empty, for a title above that already says what failed *)
let describe_failure ?(pds = "current PDS")
    ?(retry = Some "Try again in a few minutes.") what exn =
  let retry = match retry with Some text -> " " ^ text | None -> "" in
  let lead = if what = "" then "" else what ^ ". " in
  match exn with
  | Hermes.Xrpc_error {status= 429; _} ->
      Printf.sprintf "%sYour %s returned HTTP 429 (too many requests).%s" lead
        pds retry
  | Hermes.Xrpc_error {status; error; message} when status > 0 -> (
      let reason =
        (* the message is the whole response if that isn't an xrpc error *)
        if status >= 400 && status < 500 && error <> "UnknownError" then
          Option.bind message (Util.Syntax.display_text ~max_length:200)
        else None
      in
      match reason with
      | Some reason ->
          let reason =
            if String.ends_with ~suffix:"." reason then
              String.sub reason 0 (String.length reason - 1)
            else reason
          in
          Printf.sprintf "%sYour %s returned: \"%s\"." lead pds reason
      | None ->
          let error =
            match Util.Syntax.display_text ~max_length:64 error with
            | Some error when error <> "UnknownError" ->
                Printf.sprintf "%d (%s)" status error
            | _ ->
                string_of_int status
          in
          Printf.sprintf "%sYour %s returned HTTP %s.%s" lead pds error
            (if status >= 500 then retry else "") )
  | exn ->
      Log.warn (fun log ->
          log "migration: %s: %s"
            (if what = "" then pds else what)
            (Printexc.to_string exn) ) ;
      Printf.sprintf "%sYour %s couldn't be reached.%s" lead pds retry

let is_private_address address =
  match Ipaddr.of_string address with
  | Ok address ->
      not (Util.Http.is_public_address address)
  | Error _ ->
      true

let validate_service_endpoint endpoint =
  let uri = Uri.of_string endpoint in
  match (Uri.scheme uri, Uri.host uri, Uri.userinfo uri) with
  | Some "https", Some host, None -> (
      let port = Uri.port uri |> Option.value ~default:443 |> string_of_int in
      try%lwt
        let%lwt addresses =
          Lwt_unix.getaddrinfo host port [Unix.AI_SOCKTYPE Unix.SOCK_STREAM]
        in
        if addresses = [] then Lwt.return_error "PDS host did not resolve"
        else
          let has_private =
            List.exists
              (fun (info : Unix.addr_info) ->
                match info.ai_addr with
                | ADDR_INET (address, _) ->
                    is_private_address (Unix.string_of_inet_addr address)
                | ADDR_UNIX _ ->
                    true )
              addresses
          in
          if has_private then
            Lwt.return_error
              "PDS endpoint resolves to a private network address"
          else Lwt.return_ok (Uri.to_string uri)
      with exn ->
        Lwt.return_error
          ("Could not resolve PDS endpoint: " ^ Printexc.to_string exn) )
  | Some "https", Some _, Some _ ->
      Lwt.return_error "PDS endpoint must not contain embedded credentials"
  | _ ->
      Lwt.return_error "PDS endpoint must be an HTTPS URL with a hostname"

(* the first name of an identity that's a handle, the way handles are saved *)
let find_handle =
  List.find_map (fun name ->
      match String.sub name 5 (String.length name - 5) with
      | handle
        when String.starts_with ~prefix:"at://" name
             && Record_validator.is_handle handle ->
          Some (String.lowercase_ascii handle)
      | _ | (exception Invalid_argument _) ->
          None )

let resolve_identity identifier =
  let%lwt did =
    if String.starts_with ~prefix:"did:" identifier then
      Lwt.return_ok identifier
    else
      match%lwt Id_resolver.Handle.resolve ~skip_cache:true identifier with
      | Ok did ->
          Lwt.return_ok did
      | Error e ->
          Log.info (fun log ->
              log "migration: could not resolve identifier %s: %s" identifier e ) ;
          Lwt.return_error
            "We couldn't resolve that handle. Check it and try again, or enter \
             the account DID instead."
  in
  match did with
  | Error e ->
      Lwt.return_error e
  | Ok did -> (
    match%lwt Id_resolver.Did.resolve ~skip_cache:true did with
    | Error e ->
        Log.info (fun log ->
            log "migration: could not resolve DID document %s: %s" did e ) ;
        Lwt.return_error
          ( if String.starts_with ~prefix:"did:" identifier then
              "Failed to load the DID document for that DID. Check it and try \
               again."
            else
              "Failed to load the DID document for that handle. Try again in a \
               few minutes." )
    | Ok doc -> (
      match Id_resolver.Did.Document.get_service doc "#atproto_pds" with
      | None ->
          Lwt.return_error "No PDS service found in DID document"
      | Some pds_endpoint -> (
          let handle =
            Option.bind doc.also_known_as find_handle
            |> Option.value ~default:did
          in
          match%lwt validate_service_endpoint pds_endpoint with
          | Error e ->
              Lwt.return_error ("Invalid PDS service endpoint: " ^ e)
          | Ok pds_endpoint ->
              let signing_key =
                Id_resolver.Did.Document.get_verification_key doc "#atproto"
              in
              Lwt.return_ok (did, handle, pds_endpoint, signing_key) ) ) )

let create_session ~service ~identifier ~password ?auth_factor_token () =
  match%lwt validate_service_endpoint service with
  | Error e ->
      Lwt.return (AuthError ("Invalid PDS endpoint: " ^ e))
  | Ok service -> (
    try%lwt
      let%lwt client =
        Hermes.login
          (Hermes.make_credential_manager ~service ())
          ~identifier ~password ?auth_factor_token ()
      in
      Lwt.return (AuthSuccess client)
    with
    | Hermes.Xrpc_error {status; error; _}
      when Http.Status.of_int status = `Unauthorized -> (
      match error with
      | "AuthFactorTokenRequired" ->
          Lwt.return AuthNeeds2FA
      | _ ->
          Lwt.return (AuthError "Invalid credentials") )
    | Hermes.Xrpc_error {status= 400; error= "InvalidRequest"; _} ->
        Lwt.return (AuthError "Invalid credentials")
    | exn ->
        Lwt.return (AuthError (describe_failure "Failed to sign in" exn)) )

let get_service_auth client =
  try%lwt
    let%lwt res =
      [%xrpc get "com.atproto.server.getServiceAuth"]
        ~aud:Env.did ~lxm:"com.atproto.server.createAccount"
        ~exp:(int_of_float (Unix.gettimeofday ()) + 300)
        client
    in
    Lwt.return_ok res.token
  with exn ->
    Lwt.return_error (describe_failure "Failed to start the migration" exn)

(* how every error from the identity update starts, before it points here *)
let not_updated =
  "Failed to update your identity, so your account hasn't been migrated yet"

let get_recommended_credentials client =
  try%lwt
    let%lwt res =
      [%xrpc get "com.atproto.identity.getRecommendedDidCredentials"] client
    in
    Lwt.return_ok res
  with exn -> Lwt.return_error (describe_failure not_updated exn)

let request_plc_signature client =
  try%lwt
    let%lwt () =
      [%xrpc post "com.atproto.identity.requestPlcOperationSignature"] client
    in
    Lwt.return_ok ()
  with exn ->
    Lwt.return_error
      (describe_failure ~retry:(Some "Resend the code in a few minutes.")
         "Failed to request a confirmation code" exn )

let is_about_token text =
  Util.str_contains ~affix:"token" (String.lowercase_ascii text)

let sign_plc_operation ~token ~(credentials : Plc.credentials) client =
  try%lwt
    let verification_methods =
      `Assoc
        (List.map
           (fun (k, v) -> (k, `String v))
           credentials.verification_methods )
    in
    let services = Plc.service_map_to_yojson credentials.services in
    let%lwt res =
      [%xrpc post "com.atproto.identity.signPlcOperation"]
        ~token ~rotation_keys:credentials.rotation_keys ~verification_methods
        ~also_known_as:credentials.also_known_as ~services client
    in
    Lwt.return_ok res.operation
  with
  | Hermes.Xrpc_error {status= 400; error; message}
    when is_about_token error
         || Option.fold ~none:false ~some:is_about_token message ->
      Lwt.return_error
        "Invalid or expired confirmation code. Check it, or resend the code \
         below."
  | exn ->
      Lwt.return_error (describe_failure not_updated exn)

let get_latest_commit ~did client =
  try%lwt
    let%lwt res = [%xrpc get "com.atproto.sync.getLatestCommit"] ~did client in
    Lwt.return_ok res.cid
  with exn ->
    Lwt.return_error (describe_failure "Failed to get latest commit" exn)

(* whether the public repo has something new since [head]. asks again if that fails, but
   not for long, because whoever has just moved is waiting *)
let look_for_changes ?(max_duration = 15.) ~did ~head client :
    [`Up_to_date | `Behind | `Unknown] Lwt.t =
  let rec ask attempts =
    match%lwt [%xrpc get "com.atproto.sync.getLatestCommit"] ~did client with
    | {cid; _} ->
        Lwt.return (if Some cid = head then `Up_to_date else `Behind)
    (* nothing can be written there *)
    | exception
        Hermes.Xrpc_error
          {error= "RepoDeactivated" | "RepoTakendown" | "RepoSuspended"; _} ->
        Lwt.return `Up_to_date
    | exception _ when attempts > 1 ->
        let%lwt () = Lwt_unix.sleep 0.5 in
        ask (attempts - 1)
    | exception exn ->
        Log.warn (fun log ->
            log "migration %s: failed to look for changes in the repo: %s" did
              (describe_failure "Failed to get latest commit" exn) ) ;
        Lwt.return `Unknown
  in
  try%lwt Lwt_unix.with_timeout max_duration (fun () -> ask 3)
  with Lwt_unix.Timeout -> Lwt.return `Unknown

(* seconds *)
let max_silence = ref 60.

let max_repo_duration = 1800.

(* bytes per second *)
let min_repo_speed = 20_000.

(* what's in the body of a large response. fails with [too_large] or [too_slow], because
   one that never ends would keep others waiting for their turn. only the time that it
   takes the old PDS counts *)
let read_limited ~max_size ~too_large ~too_slow body : bytes Lwt_seq.t =
  let stream = Cohttp_lwt.Body.to_stream body in
  let waited = ref 0. and total = ref 0 in
  let rec read () =
    let started = Unix.gettimeofday () in
    match%lwt
      Lwt_unix.with_timeout !max_silence (fun () -> Lwt_stream.get stream)
    with
    | exception Lwt_unix.Timeout ->
        Lwt.fail too_slow
    | None ->
        Lwt.return Lwt_seq.Nil
    | Some chunk ->
        waited := !waited +. (Unix.gettimeofday () -. started) ;
        if String.length chunk > max_size - !total then Lwt.fail too_large
        else (
          total := !total + String.length chunk ;
          if
            !waited > max_repo_duration
            || !waited > !max_silence
               && float_of_int !total < min_repo_speed *. !waited
          then Lwt.fail too_slow
          else Lwt.return (Lwt_seq.Cons (Bytes.unsafe_of_string chunk, read)) )
  in
  read

(* whether that's clear before any of it has arrived *)
let is_larger_than max_size response =
  match Cohttp.Response.encoding response with
  | Fixed size ->
      Int64.compare size (Int64.of_int max_size) > 0
  | Chunked | Unknown ->
      false

let repo_too_large =
  "it's larger than this PDS allows. The administrator of this PDS can raise \
   the limit."

(* also returns how to stop downloading it, which has to be done whenever the rest of it
   isn't needed. [pds] is what the person calls the old PDS at this point, and [what]
   is how an error that describe_failure gives starts *)
let fetch_repo ?(pds = "current PDS") ?(what = "Failed to copy your repository")
    ~did client =
  try%lwt
    let%lwt {response; body; close}, content_type =
      Hermes.query_stream client "com.atproto.sync.getRepo"
        (`Assoc [("did", `String did)])
    in
    let media_type =
      String.split_on_char ';' content_type
      |> List.hd |> String.trim |> String.lowercase_ascii
    in
    if
      media_type <> "application/vnd.ipld.car"
      && media_type <> "application/octet-stream"
    then
      let%lwt () = close () in
      Lwt.return_error
        ("Failed to fetch repo: unexpected content type " ^ content_type)
    else if is_larger_than Env.max_repo_import_size response then
      let%lwt () = close () in
      Lwt.return_error ("Failed to import repository: " ^ repo_too_large)
    else
      let stream =
        read_limited body ~max_size:Env.max_repo_import_size
          ~too_large:(Failure repo_too_large)
          ~too_slow:
            (Failure
               (Printf.sprintf "your %s sent it too slowly. Try again later."
                  pds ) )
      in
      Lwt.return_ok (stream, close)
  with exn -> Lwt.return_error (describe_failure ~pds what exn)

exception Blob_too_large

type blob_error =
  | Unavailable of string
  | Too_large  (** for this server *)
  | Wait_until of float
      (** the old PDS has a limit on requests, and doesn't send more before that *)

(* when to go on after having had too many requests. hosts can be wrong about it, or
   have a different time than we do *)
let get_wait_until client =
  let now = Unix.gettimeofday () in
  let seconds =
    match Hermes.get_rate_limited_until client with
    | Some time when Float.is_finite time ->
        time -. now
    | _ ->
        60.
  in
  now +. Float.min 3600. (Float.max 30. seconds)

(* writes it to [file]. [space] is where the account uses the blob, if that isn't in its
   public repo. the mimetype is none if it came from somewhere other than the old PDS, like
   its cdn, which might not know what it is *)
let fetch_blob ?space ~did ~cid client (file : Util.Temp_file.t) :
    (string option, blob_error) Lwt_result.t =
  let is_redirected = ref false in
  let get_redirected ~headers uri =
    is_redirected := true ;
    Util.Http.get ~public_only:true ~headers uri
  in
  let query () =
    match space with
    | None ->
        Hermes.query_stream ~get_redirected client "com.atproto.sync.getBlob"
          (`Assoc [("did", `String did); ("cid", `String cid)])
    | Some space ->
        (* nobody else should have these, so they don't come from anywhere else *)
        Hermes.query_stream client "com.atproto.space.getBlob"
          (`Assoc
             [ ("space", `String space)
             ; ("repo", `String did)
             ; ("cid", `String cid) ] )
  in
  try%lwt
    let%lwt {response; body; close}, content_type =
      Lwt_unix.with_timeout 30.0 query
    in
    let stream = Cohttp_lwt.Body.to_stream body in
    let size = ref 0 in
    let rec parts () =
      match%lwt Lwt_stream.get stream with
      | None ->
          Lwt.return Lwt_seq.Nil
      | Some part ->
          size := !size + String.length part ;
          if !size > Env.blob_upload_limit then Lwt.fail Blob_too_large
          else Lwt.return (Lwt_seq.Cons (Bytes.unsafe_of_string part, parts))
    in
    let read () =
      Lwt_seq.iter_s (Util.Temp_file.write file) (Util.Contents.gather parts)
    in
    let%lwt () =
      Lwt.finalize
        (fun () ->
          if is_larger_than Env.blob_upload_limit response then
            Lwt.fail Blob_too_large
          else Lwt_unix.with_timeout 120.0 read )
        close
    in
    let mimetype = if !is_redirected then None else Some content_type in
    Lwt.return_ok mimetype
  with
  | Hermes.Xrpc_error {status= 429; _} ->
      Lwt.return_error (Wait_until (get_wait_until client))
  | Blob_too_large ->
      Lwt.return_error Too_large
  | exn ->
      Lwt.return_error
        (Unavailable (describe_failure ("Failed to fetch blob " ^ cid) exn))

let fetch_preferences client =
  try%lwt
    let%lwt res = [%xrpc get "app.bsky.actor.getPreferences"] client in
    Lwt.return_ok res.preferences
  with
  | Hermes.Xrpc_error {status; error; _} ->
      Log.warn (fun log ->
          log "migration: failed to fetch preferences: %d %s" status error ) ;
      Lwt.return_error
        (Printf.sprintf "Failed to fetch preferences: %d %s" status error)
  | exn ->
      Log.warn (fun log ->
          log "migration: exception fetching preferences: %s"
            (Printexc.to_string exn) ) ;
      Lwt.return_error ("Failed to fetch preferences: " ^ Printexc.to_string exn)

(* whoever has just moved is waiting for this too *)
let deactivate_account ?(max_duration = 10.) client =
  let deactivate () =
    [%xrpc post "com.atproto.server.deactivateAccount"] client
  in
  match%lwt Lwt_unix.with_timeout max_duration deactivate with
  | () ->
      Lwt.return_ok ()
  | exception Lwt_unix.Timeout ->
      Lwt.return_error
        "The request to your old PDS timed out, so your account there may \
         still be active."
  | exception exn ->
      Lwt.return_error
        (* nothing on the last page tries again, and its title says what failed *)
        (describe_failure ~pds:"old PDS" ~retry:None "" exn)

type plc_data =
  { rotation_keys: string list
  ; handle: string option  (** can have changed since the move was started *) }

let get_plc_data ~did =
  if not (String.starts_with ~prefix:"did:plc:" did) then
    Lwt.return_ok {rotation_keys= []; handle= None}
  else
    let uri =
      Uri.make ~scheme:"https" ~host:"plc.directory" ~path:(did ^ "/log/last")
        ()
    in
    let not_usable =
      not_updated
      ^ ". The PLC directory returned an unexpected response. Contact the \
         administrator of this PDS."
    in
    let rec attempt remaining =
      try%lwt
        let%lwt status, body_str =
          Util.Http.fetch ~timeout:15.0
            ~headers:(Http.Header.of_list [("Accept", "application/json")])
            uri
        in
        let status = Cohttp.Code.code_of_status status in
        if status = 200 then (
          try
            let json = Json_input.of_existing_string body_str in
            let open Yojson.Safe.Util in
            let rotation_keys =
              json |> member "rotationKeys" |> to_list |> List.map to_string
            in
            if rotation_keys = [] then Lwt.return_error not_usable
            else
              let handle =
                json |> member "alsoKnownAs" |> to_list
                |> List.filter_map to_string_option
                |> find_handle
              in
              Lwt.return_ok {rotation_keys; handle}
          with exn ->
            Log.warn (fun log ->
                log "migration %s: invalid PLC directory response: %s" did
                  (Printexc.to_string exn) ) ;
            Lwt.return_error not_usable )
        else if remaining > 1 && (status = 429 || status >= 500) then
          let%lwt () = Lwt_unix.sleep 0.2 in
          attempt (remaining - 1)
        else
          Lwt.return_error
            (Printf.sprintf "%s. The PLC directory returned HTTP %d%s"
               not_updated status
               ( if status = 429 then
                   " (too many requests). Try again in a few minutes."
                 else if status >= 500 then
                   ". It might be down or unreachable; try again in a few \
                    minutes."
                 else ". Contact the administrator of this PDS." ) )
      with exn ->
        if remaining > 1 then
          let%lwt () = Lwt_unix.sleep 0.2 in
          attempt (remaining - 1)
        else (
          Log.warn (fun log ->
              log "migration %s: PLC directory request failed: %s" did
                (Printexc.to_string exn) ) ;
          Lwt.return_error
            ( not_updated
            ^ ". The PLC directory couldn't be reached. Try again in a few \
               minutes." ) )
    in
    attempt 3
