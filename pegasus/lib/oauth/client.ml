open Types

(* something that an app publishes about itself isn't right. the text is for the app's
   developer. a [Failure] is for what couldn't be loaded, which could work later *)
exception Invalid of string

let invalid reason = raise (Invalid reason)

type error = Unavailable of string | Wrong of string

let error_of_exn = function
  | Invalid reason ->
      Wrong (Log.short reason)
  | Yojson.Json_error _ | Yojson.Safe.Util.Type_error _ ->
      Wrong "the json isn't what it has to be"
  | Failure reason ->
      Unavailable (Log.short reason)
  | e ->
      (* what goes wrong in between isn't for others to know *)
      Log.err (fun log -> log "%s" (Log.short (Printexc.to_string e))) ;
      Unavailable "it can't be loaded"

let reverse_domain domain =
  String.split_on_char '.' domain |> List.rev |> String.concat "."

(* checks a redirect uri a client registers. web clients redirect to https, or to
   loopback over http. native apps may also use a private-use uri scheme (rfc 8252 s.7.1)
   (the client_id's hostname reversed, followed by a single slash) *)
let validate_redirect_uri ~client_id ~application_type uri =
  let invalid reason =
    invalid (Printf.sprintf "invalid redirect_uri, %s: %s" reason uri)
  in
  let u = Uri.of_string uri in
  let host = Uri.host u in
  match Option.map String.lowercase_ascii (Uri.scheme u) with
  | Some "https" when host <> Some "localhost" ->
      ()
  | Some "http"
    when host = Some "127.0.0.1" || host = Some "localhost"
         (* uri gives an ipv6 literal's host without its brackets *)
         || host = Some "::1"
         || host = Some "[::1]" ->
      ()
  | Some scheme when String.contains scheme '.' ->
      let expected =
        Uri.host (Uri.of_string client_id)
        |> Option.map (fun h -> reverse_domain (String.lowercase_ascii h))
      in
      if application_type <> "native" then
        invalid "private-use uri schemes are only allowed for native apps"
      else if Some scheme <> expected then
        invalid
          ( "private-use uri scheme must be the client_id's hostname reversed ("
          ^ Option.value expected ~default:"?"
          ^ ")" )
      else if
        String.starts_with ~prefix:(scheme ^ "://") (String.lowercase_ascii uri)
        || host <> None
        || Uri.userinfo u <> None
        || Uri.port u <> None
      then invalid ("must be in the form " ^ scheme ^ ":/<path>")
      else ()
  | _ ->
      invalid "unsupported scheme"

(* uri gives an ipv6 literal's host without its brackets *)
let is_loopback_host = function
  | Some ("127.0.0.1" | "::1" | "[::1]" | "localhost") ->
      true
  | _ ->
      false

(* whether a request can redirect to [requested], which the app registered as
   [registered]. apps that redirect to a loopback address get a free port from the system
   when they start signing in, so a registered one without a port allows any port
   (rfc 8252 s.7.3) *)
let allows_redirect_uri ~registered requested =
  registered = requested
  ||
  let registered = Uri.of_string registered in
  let requested = Uri.of_string requested in
  Option.map String.lowercase_ascii (Uri.scheme registered) = Some "http"
  && is_loopback_host (Uri.host registered)
  && Uri.port registered = None
  && Uri.equal (Uri.with_port requested None) registered

(* apps that run on people's own computers, like command line tools, have no website to
   publish their metadata on. atproto lets them use http://localhost as their client_id
   and gives them metadata from its query instead: any number of redirect_uri, and at most
   one scope *)
let localhost_prefix = "http://localhost"

let is_localhost_client_id client_id =
  String.starts_with ~prefix:localhost_prefix client_id

(* a query's names and values, the way that forms send them, with "+" for a space *)
let parse_query query =
  let decode part =
    Uri.pct_decode (String.map (function '+' -> ' ' | c -> c) part)
  in
  String.split_on_char '&' query
  |> List.filter (( <> ) "")
  |> List.map (fun pair ->
      match String.index_opt pair '=' with
      | Some i ->
          ( decode (String.sub pair 0 i)
          , decode (String.sub pair (i + 1) (String.length pair - i - 1)) )
      | None ->
          (decode pair, "") )

(* a localhost client redirects back to the computer that it runs on, by its ip address.
   "localhost" could resolve to another one (rfc 8252 s.8.3) *)
let validate_localhost_redirect_uri uri =
  let u = Uri.of_string uri in
  match (Option.map String.lowercase_ascii (Uri.scheme u), Uri.host u) with
  | Some "http", Some ("127.0.0.1" | "::1" | "[::1]") when Uri.fragment u = None
    ->
      ()
  | _ ->
      invalid
        ( "invalid redirect_uri, a localhost client has to redirect to \
           http://127.0.0.1 or http://[::1]: " ^ uri )

let localhost_client_metadata client_id : client_metadata =
  let after prefix s =
    String.sub s (String.length prefix) (String.length s - String.length prefix)
  in
  let rest = after localhost_prefix client_id in
  let rest =
    if String.starts_with ~prefix:"/" rest then after "/" rest else rest
  in
  if String.contains rest '#' then
    invalid "a localhost client_id can't have a fragment" ;
  let params =
    if rest = "" then []
    else if String.starts_with ~prefix:"?" rest then
      parse_query (after "?" rest)
    else invalid "a localhost client_id can't have a port or a path"
  in
  let values name =
    List.filter_map (fun (n, v) -> if n = name then Some v else None) params
  in
  List.iter
    (fun (name, _) ->
      if name <> "redirect_uri" && name <> "scope" then
        invalid ("a localhost client_id can't have " ^ name ^ " in its query") )
    params ;
  let scope =
    match values "scope" with
    | [] ->
        "atproto"
    | [scope] ->
        scope
    | _ ->
        invalid "a localhost client_id can have only one scope"
  in
  if not (List.mem "atproto" (String.split_on_char ' ' scope)) then
    invalid "scope must include 'atproto'" ;
  let redirect_uris =
    match values "redirect_uri" with
    | [] ->
        ["http://127.0.0.1/"; "http://[::1]/"]
    | uris ->
        List.iter validate_localhost_redirect_uri uris ;
        uris
  in
  let strings list = `List (List.map (fun s -> `String s) list) in
  match
    client_metadata_of_yojson
      (`Assoc
         [ ("client_id", `String client_id)
         ; ("redirect_uris", strings redirect_uris)
         ; ("scope", `String scope)
         ; ("grant_types", strings ["authorization_code"; "refresh_token"])
         ; ("response_types", strings ["code"])
         ; ("token_endpoint_auth_method", `String "none")
         ; ("application_type", `String "native")
         ; ("dpop_bound_access_tokens", `Bool true) ] )
  with
  | Ok metadata ->
      metadata
  | Error err ->
      invalid err

(* gets a document that an app publishes about itself. [needs_type] is for whether its type
   has to be given *)
let fetch_json ?max_size ?(needs_type = true) url : Yojson.Safe.t Lwt.t =
  if not (Util.Syntax.is_public_url url) then
    invalid "its address has to start with https" ;
  let%lwt response, body =
    (* the app is who controls this address, not where it leads to *)
    Util.Http.fetch_response ~public_only:true ~max_redirects:0 ?max_size
      ~headers:(Http.Header.of_list [("Accept", "application/json")])
      (Uri.of_string url)
  in
  let has_type =
    Http.Header.mem (Http.Response.headers response) "content-type"
  in
  if Http.Response.status response <> `OK then
    failwith
      ("got http " ^ Http.Status.to_string (Http.Response.status response))
  else if (has_type || needs_type) && not (Util.Http.is_json response) then
    (* others could have uploaded it to the same server *)
    failwith "it isn't served as application/json"
  else Lwt.return (Json_input.of_existing_string body)

let fetch_published_metadata client_id : client_metadata Lwt.t =
  let%lwt json = fetch_json client_id in
  let metadata =
    match client_metadata_of_yojson json with
    | Ok metadata ->
        metadata
    | Error err ->
        invalid err
  in
  if metadata.client_id <> Some client_id then invalid "client_id mismatch"
  else
    let scopes =
      String.split_on_char ' ' (Option.value metadata.scope ~default:"")
    in
    if not (List.mem "atproto" scopes) then
      invalid "scope must include 'atproto'"
    else
      List.iter
        (function
          | "authorization_code" | "refresh_token" ->
              ()
          | grant ->
              invalid ("invalid grant type: " ^ grant) )
        metadata.grant_types ;
    List.iter
      (validate_redirect_uri ~client_id
         ~application_type:metadata.application_type )
      metadata.redirect_uris ;
    Lwt.return metadata

(* a localhost client's metadata comes from its client_id, so it isn't fetched *)
let fetch_client_metadata client_id : client_metadata Lwt.t =
  if is_localhost_client_id client_id then
    Lwt.wrap1 localhost_client_metadata client_id
  else fetch_published_metadata client_id
