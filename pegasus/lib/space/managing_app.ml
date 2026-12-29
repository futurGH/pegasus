(* asking the managing app of a space who may use it *)

module Lexicon = Lexicons.Com.Atproto.Managedspace.CheckAccess.Main
module Document = Id_resolver.Did.Document

(* in seconds, for everything together. whoever wants to use the space is waiting *)
let timeout = ref 20.

let find_endpoint ?skip_cache ~did ~id () : (string, string) result Lwt.t =
  match%lwt Id_resolver.Did.resolve_issuer ?skip_cache did with
  | Error e ->
      Lwt.return_error e
  | Ok document ->
      (* ids can be written with or without the did *)
      List.find_map (Document.get_service document) ["#" ^ id; did ^ "#" ^ id]
      |> Option.to_result ~none:"no such service in its did document"
      |> Lwt.return

let request ~token ~query endpoint : (Policy.access, string) result Lwt.t =
  let base = Uri.of_string endpoint in
  match (Uri.scheme base, Uri.host base) with
  | Some (("http" | "https") as scheme), Some host -> (
      let uri =
        Uri.make ~scheme ~host ?port:(Uri.port base)
          ~path:("/xrpc/" ^ Lexicon.nsid) ~query ()
      in
      let%lwt response, body =
        (* the token isn't for anyone else *)
        Util.Http.fetch_response uri ~public_only:true ~max_redirects:0
          ~max_size:(64 * 1024)
          ~headers:
            (Http.Header.of_list
               [ ("Accept", "application/json")
               ; ("Authorization", "Bearer " ^ token) ] )
      in
      let status = Http.Response.status response in
      if not (Cohttp.Code.is_success (Http.Status.to_int status)) then
        Lwt.return_error ("got http " ^ Http.Status.to_string status)
      else if not (Util.Http.is_json response) then
        Lwt.return_error "its answer isn't served as json"
      else
        match Lexicon.output_of_yojson (Json_input.of_existing_string body) with
        | Ok {read; write} ->
            Lwt.return_ok ({read; write} : Policy.access)
        | Error _ ->
            Lwt.return_error "invalid answer" )
  | _ ->
      Lwt.return_error "invalid endpoint in its did document"

(* what the account [did] can do in [space] when it uses the app [client_id], as far as
   those are known. [signing_key] is the one of the space's authority.

   without an answer, this isn't for us to decide, so it raises an error that isn't the
   same as being refused *)
let check_access ~signing_key (space : Util.Space_uri.space) ~managing_app ~did
    ~client_id : Policy.access Lwt.t =
  let query =
    List.filter_map
      (fun (name, value) -> Option.map (fun value -> (name, [value])) value)
      [ ("space", Some (Util.Space_uri.space_to_string space))
      ; ("repo", did)
      ; ("clientId", client_id) ]
  in
  let ask ~did ~id =
    let token =
      Jwt.generate_service_jwt ~did:space.authority ~aud:managing_app
        ~lxm:Lexicon.nsid ~signing_key
    in
    let request endpoint =
      try%lwt request ~token ~query endpoint with
      | Lwt.Canceled as e ->
          Lwt.reraise e
      | e ->
          Lwt.return_error (Printexc.to_string e)
    in
    let%lwt endpoint = find_endpoint ~did ~id () in
    let%lwt result = Lwt_result.bind (Lwt.return endpoint) request in
    if Result.is_ok result then Lwt.return result
    else
      (* it could have moved *)
      match%lwt find_endpoint ~skip_cache:true ~did ~id () with
      | Ok _ as newer when newer <> endpoint ->
          Lwt_result.bind (Lwt.return newer) request
      | Ok _ | Error _ ->
          Lwt.return result
  in
  let%lwt result =
    match Util.Syntax.parse_service_ref managing_app with
    | None ->
        Lwt.return_error "invalid reference"
    | Some (did, id) -> (
      try%lwt Lwt_unix.with_timeout !timeout (fun () -> ask ~did ~id)
      with Lwt_unix.Timeout -> Lwt.return_error "timed out" )
  in
  match result with
  | Ok access ->
      Lwt.return access
  | Error reason ->
      Log.warn (fun log ->
          log "the managing app %s didn't answer: %s" managing_app reason ) ;
      Errors.upstream_failure
        "the app that manages this space didn't say who can use it"
