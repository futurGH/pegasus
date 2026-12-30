(* requests to other servers about spaces. who they're for, and so where they go, is up
   to people that this server knows nothing about *)

module Document = Id_resolver.Did.Document

type answer =
  | Accepted of string  (** the body, which is empty unless it's json *)
  | Rejected of {reason: string; error: string option}
      (** there's no point in sending the same again now. [error] is the name of what's
          wrong. if there's none, this can be from whatever is in front of the server *)
  | Unavailable of string  (** it could work later *)

(* in seconds *)
let timeout = ref 10.

(* only what comes from a server that has to do with spaces is taken for an answer to
   the question. whatever is in front of it can have trouble of its own *)
let is_temporary status =
  match Http.Status.to_int status with
  | 408 | 425 | 429 ->
      true
  | 501 | 505 ->
      false
  | code ->
      (code >= 300 && code < 400) || code >= 500

(* where a service has this method. like for other implementations, a path in its address
   has no meaning *)
let method_uri ?query ~nsid endpoint : Uri.t option =
  let base = Uri.of_string endpoint in
  match (Uri.scheme base, Uri.host base) with
  | Some (("http" | "https") as scheme), Some host when host <> "" ->
      Some
        (Uri.make ~scheme ~host ?port:(Uri.port base) ~path:("/xrpc/" ^ nsid)
           ?query () )
  | _ ->
      None

(* the host that it's at, to not send too much to it *)
let host_of_endpoint endpoint =
  Uri.of_string endpoint |> Uri.host
  |> Option.fold ~none:"" ~some:String.lowercase_ascii

(* the name of the error that an xrpc method answered with *)
let error_of_body body =
  match Json_input.of_existing_string body with
  | `Assoc fields -> (
    match List.assoc_opt "error" fields with
    | Some (`String error) when error <> "" ->
        Some error
    | _ ->
        None )
  | _ | (exception _) ->
      None

(* [token] is for service auth *)
let call ?token ~endpoint ~nsid (input : Yojson.Safe.t) : answer Lwt.t =
  match method_uri ~nsid endpoint with
  | None ->
      Lwt.return (Unavailable "invalid endpoint")
  | Some uri -> (
      let headers =
        Http.Header.of_list
          ( [ ("Accept", "application/json")
            ; ("Content-Type", "application/json") ]
          @ Option.fold token ~none:[] ~some:(fun token ->
              [("Authorization", "Bearer " ^ token)] ) )
      in
      match%lwt
        Util.Http.fetch_response uri ~timeout:!timeout ~public_only:true
          ~max_size:(64 * 1024) ~headers
          ~body:(Cohttp_lwt.Body.of_string (Yojson.Safe.to_string input))
      with
      | exception (Lwt.Canceled as exn) ->
          Lwt.reraise exn
      | exception exn ->
          Lwt.return (Unavailable (Printexc.to_string exn))
      | response, body ->
          let status = Http.Response.status response in
          let body = if Util.Http.is_json response then body else "" in
          Lwt.return
            ( if Cohttp.Code.is_success (Http.Status.to_int status) then
                Accepted body
              else
                let reason = "got http " ^ Http.Status.to_string status in
                if is_temporary status then Unavailable reason
                else
                  let error = error_of_body body in
                  let reason =
                    Option.fold error ~none:reason ~some:(fun error ->
                        Printf.sprintf "%s (%s)" reason (Log.short error) )
                  in
                  Rejected {reason; error} ) )

(* [call] for notices. how long that takes decides how many others can be sent there *)
let tell ?token ~endpoint ~nsid input : answer Lwt.t =
  let started = Unix.gettimeofday () in
  let%lwt answer = call ?token ~endpoint ~nsid input in
  Room.note_speed
    (host_of_endpoint endpoint)
    ~answered:
      ( match answer with
      | Accepted _ | Rejected _ ->
          true
      | Unavailable _ ->
          false )
    ~seconds:(Unix.gettimeofday () -. started) ;
  Lwt.return answer

(* where the spaces of an account are *)
type host =
  | Here of Data_store.Types.actor
  | Elsewhere of string  (** the endpoint of that server *)
  | Nowhere
      (** this server is where they should be, but the account isn't here *)

let own_origin = lazy (Uri.of_string Env.host_endpoint)

let is_this_server endpoint =
  let own = Lazy.force own_origin and other = Uri.of_string endpoint in
  let port uri =
    match (Uri.port uri, Uri.scheme uri) with
    | (Some _ as port), _ ->
        port
    | None, Some "http" ->
        Some 80
    | None, _ ->
        Some 443
  in
  host_of_endpoint endpoint = host_of_endpoint Env.host_endpoint
  && port own = port other

let find_endpoint ?skip_cache did : (string, string) result Lwt.t =
  match%lwt Id_resolver.Did.resolve_issuer ?skip_cache did with
  | Error reason ->
      Lwt.return_error reason
  | Ok document ->
      Document.get_service document "#atproto_pds"
      |> Option.to_result ~none:"no #atproto_pds service in the did document"
      |> Lwt.return

(* an account that's deactivated here can have moved away. what's known about where it is
   can be older than that *)
let find_host ?(skip_cache = false) ~did db : (host, string) result Lwt.t =
  match%lwt Data_store.get_actor_by_identifier did db with
  | Some ({deactivated_at= None; _} as actor) ->
      Lwt.return_ok (Here actor)
  | actor -> (
      let find ~skip_cache =
        match%lwt find_endpoint ~skip_cache did with
        | Error reason ->
            Lwt.return_error reason
        | Ok endpoint when not (is_this_server endpoint) ->
            Lwt.return_ok (Elsewhere endpoint)
        | Ok _ ->
            Option.fold actor ~none:Nowhere ~some:(fun actor -> Here actor)
            |> Lwt.return_ok
      in
      match%lwt find ~skip_cache:(skip_cache || Option.is_some actor) with
      | Ok Nowhere when not skip_cache ->
          find ~skip_cache:true
      | found ->
          Lwt.return found )

(* the host of the server that an account's spaces are on, if that's known without asking
   anyone, and isn't this one *)
let known_host did : string option =
  match
    Option.bind (Id_resolver.Did.get_known did) (fun document ->
        Document.get_service document "#atproto_pds" )
  with
  | Some endpoint when not (is_this_server endpoint) ->
      Some (host_of_endpoint endpoint)
  | _ ->
      None
