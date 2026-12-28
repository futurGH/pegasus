exception Forbidden_destination of string

let non_public_v4 =
  List.map Ipaddr.V4.Prefix.of_string_exn
    [ "0.0.0.0/8"
    ; "10.0.0.0/8"
    ; "100.64.0.0/10"
    ; "127.0.0.0/8"
    ; "169.254.0.0/16"
    ; "172.16.0.0/12"
    ; "192.0.0.0/24"
    ; "192.0.2.0/24"
    ; "192.88.99.0/24"
    ; "192.168.0.0/16"
    ; "198.18.0.0/15"
    ; "198.51.100.0/24"
    ; "203.0.113.0/24"
    ; "224.0.0.0/3" ]

let global_unicast_v6 = Ipaddr.V6.Prefix.of_string_exn "2000::/3"

(* protocol assignments (incl. teredo), documentation, 6to4 *)
let non_public_v6 =
  List.map Ipaddr.V6.Prefix.of_string_exn
    ["2001::/23"; "2001:db8::/32"; "2002::/16"; "3fff::/20"]

(* how ipv6-only networks reach ipv4 hosts; ends with the ipv4 address *)
let nat64 = Ipaddr.V6.Prefix.of_string_exn "64:ff9b::/96"

let is_public_v4 addr =
  not (List.exists (fun p -> Ipaddr.V4.Prefix.mem addr p) non_public_v4)

let is_public_address = function
  | Ipaddr.V4 addr ->
      is_public_v4 addr
  | Ipaddr.V6 addr -> (
    match Ipaddr.v4_of_v6 addr with
    | Some v4 ->
        is_public_v4 v4
    | None when Ipaddr.V6.Prefix.mem addr nat64 ->
        let octets = Ipaddr.V6.to_octets addr in
        is_public_v4 (Ipaddr.V4.of_octets_exn (String.sub octets 12 4))
    | None ->
        Ipaddr.V6.Prefix.mem addr global_unicast_v6
        && not
             (List.exists (fun p -> Ipaddr.V6.Prefix.mem addr p) non_public_v6)
    )

(* the address checked here is the one connected to, so a hostname can't pass
   the check and then resolve to something else *)
let public_resolver (service : Resolver_lwt.svc) uri =
  let forbid reason =
    Lwt.fail (Forbidden_destination (Uri.to_string uri ^ " " ^ reason))
  in
  if not service.tls then forbid "does not use https"
  else
    match%lwt Resolver_lwt_unix.system_resolver service uri with
    | `TCP (addr, _) as endp ->
        if is_public_address addr then Lwt.return endp
        else forbid "is not at a public address"
    | _ ->
        forbid "could not be resolved"

let public_ctx =
  lazy
    (Cohttp_lwt_unix.Net.init
       ~resolver:
         (Resolver_lwt.init ~service:Resolver_lwt_unix.static_service
            ~rewrites:[("", public_resolver)]
            () )
       () )

(* for requests to hosts chosen by users: requires https and a public address,
   including for any redirects *)
let ctx_for ~public_only =
  if public_only && not Env.disable_ssrf_protection then
    Some (Lazy.force public_ctx)
  else None

let rec get ?(max_redirects = 5) ?(no_drain = false) ?(public_only = false)
    ?headers uri =
  let ua = "pegasus (" ^ Env.host_endpoint ^ ")" in
  let headers =
    match headers with
    | Some headers ->
        Http.Header.add_unless_exists headers "User-Agent" ua
    | None ->
        Http.Header.of_list [("User-Agent", ua)]
  in
  let%lwt ans =
    Cohttp_lwt_unix.Client.get ?ctx:(ctx_for ~public_only) ~headers uri
  in
  follow_redirect ~max_redirects ~no_drain ~public_only uri ans

and follow_redirect ~max_redirects ~no_drain ~public_only request_uri
    (response, body) =
  let status = Http.Response.status response in
  (* the unconsumed body would otherwise leak memory *)
  let%lwt () =
    if status <> `OK && not no_drain then Cohttp_lwt.Body.drain_body body
    else Lwt.return_unit
  in
  match status with
  | `Permanent_redirect | `Moved_permanently ->
      handle_redirect ~permanent:true ~max_redirects ~public_only request_uri
        response
  | `Found | `Temporary_redirect ->
      handle_redirect ~permanent:false ~max_redirects ~public_only request_uri
        response
  | _ ->
      Lwt.return (response, body)

and handle_redirect ~permanent ~max_redirects ~public_only request_uri response
    =
  if max_redirects <= 0 then failwith "too many redirects"
  else
    let headers = Http.Response.headers response in
    let location = Http.Header.get headers "location" in
    match location with
    | None ->
        failwith "redirection without Location header"
    | Some url ->
        let uri = Uri.of_string url in
        let%lwt () =
          if permanent then
            Logs_lwt.warn (fun m ->
                m "Permanent redirection from %s to %s"
                  (Uri.to_string request_uri)
                  url )
          else Lwt.return_unit
        in
        get uri ~max_redirects:(max_redirects - 1) ~public_only

let post ?(public_only = false) ~headers ~body uri =
  Cohttp_lwt_unix.Client.post ?ctx:(ctx_for ~public_only) ~headers ~body uri

(* xrpc client for services chosen by users *)
module Public_xrpc = Hermes.Client.Make (struct
  let get ~headers uri =
    Cohttp_lwt_unix.Client.get ?ctx:(ctx_for ~public_only:true) ~headers uri

  let post ~headers ~body uri = post ~public_only:true ~headers ~body uri
end)

let copy_query req = Dream.all_queries req |> List.map (fun (k, v) -> (k, [v]))

let make_headers headers =
  List.fold_left
    (fun headers (k, v) ->
      match v with
      | Some value ->
          Http.Header.add headers k value
      | None ->
          headers )
    (Http.Header.init ()) headers
