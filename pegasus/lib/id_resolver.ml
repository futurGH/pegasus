module Handle = struct
  let dns_client = Dns_client_lwt.create (Happy_eyeballs_lwt.create ())

  let resolve_well_known handle =
    try%lwt
      let uri =
        Uri.of_string ("https://" ^ handle ^ "/.well-known/atproto-did")
      in
      match%lwt Util.Http.fetch ~public_only:true uri with
      | `OK, did ->
          if
            String.starts_with ~prefix:"did:plc:" did
            || String.starts_with ~prefix:"did:web:" did
          then Lwt.return_ok (String.trim did)
          else Lwt.return_error "invalid did in .well-known/atproto-did"
      | _ ->
          Lwt.return_error "failed to resolve"
    with exn -> Lwt.return_error (Printexc.to_string exn)

  let resolve_dns handle =
    try%lwt
      let%lwt result =
        Dns_client_lwt.getaddrinfo dns_client Dns.Rr_map.Txt
          (Domain_name.of_string_exn ("_atproto." ^ handle))
      in
      match result with
      | Ok (_, t) -> (
          let txt = Dns.Rr_map.Txt_set.choose t in
          match String.split_on_char '=' txt with
          | ["did"; did]
            when String.starts_with ~prefix:"did:plc:" did
                 || String.starts_with ~prefix:"did:web:" did ->
              Lwt.return_ok (String.trim did)
          | _ ->
              Lwt.return_error "invalid did in dns record" )
      | Error (`Msg e) ->
          Lwt.return_error e
    with exn -> Lwt.return_error (Printexc.to_string exn)

  let cache =
    Ttl_cache.String_cache.create
      ~max_size:(16 * 1024 * 1024)
      ~max_entry_size:(4 * 1024)
      (3 * 60 * 60 * 1000)
      ()

  let resolve ?(skip_cache = false) handle =
    match Ttl_cache.String_cache.get cache handle with
    | Some from_cache when skip_cache = false ->
        Lwt.return_ok from_cache
    | _ -> (
        (* run well-known and dns in parallel, error if they return different values, if only one returns just return that value *)
        let%lwt result =
          match%lwt Lwt.all [resolve_well_known handle; resolve_dns handle] with
          | [Ok did1; Ok did2] when did1 = did2 ->
              Lwt.return_ok did1
          | [Ok _; Ok _] ->
              Lwt.return_error "conflicting dids"
          | [Ok did1; _] ->
              Lwt.return_ok did1
          | [_; Ok did2] ->
              Lwt.return_ok did2
          | [Error e1; Error e2] ->
              Lwt.return_error
                (Printf.sprintf
                   "well-known resolution error: %s\ndns resolution error: %s"
                   e1 e2 )
          | _ ->
              Lwt.return_error "unexpected error"
        in
        match result with
        | Ok did ->
            Ttl_cache.String_cache.set cache handle did ;
            Lwt.return_ok did
        | Error e ->
            Lwt.return_error e )
end

module Did = struct
  open Util.Types

  module Document = struct
    type service =
      { id: string
      ; type': string_or_strings [@key "type"]
      ; service_endpoint: string_or_string_map_or_either_list
            [@key "serviceEndpoint"] }
    [@@deriving yojson {strict= false}]

    type verification_method =
      { id: string
      ; type': string [@key "type"]
      ; controller: string
      ; public_key_multibase: string option
            [@key "publicKeyMultibase"] [@default None] }
    [@@deriving yojson {strict= false}]

    type string_or_verification_method =
      [`String of string | `VerificationMethod of verification_method]

    let string_or_verification_method_to_yojson = function
      | `String s ->
          `String s
      | `VerificationMethod vm ->
          verification_method_to_yojson vm

    let string_or_verification_method_of_yojson = function
      | `String s ->
          Ok (`String s)
      | `Assoc m ->
          verification_method_of_yojson (`Assoc m)
          |> Result.map (fun x -> `VerificationMethod x)
      | _ ->
          Error "invalid field value"

    type t =
      { context: Yojson.Safe.t option [@key "@context"] [@default None]
      ; id: string
      ; controller: string_or_strings option [@default None]
      ; also_known_as: string list option [@key "alsoKnownAs"] [@default None]
      ; verification_method: verification_method list option
            [@key "verificationMethod"] [@default None]
      ; authentication: string_or_verification_method list option
            [@default None]
      ; service: service list option [@default None] }
    [@@deriving yojson {strict= false}]

    let get_service_endpoint s =
      match s.service_endpoint with
      | `String e | `List (`String e :: _) ->
          Some e
      | `String_map ((_, e) :: _) | `List (`String_map ((_, e) :: _) :: _) ->
          Some e
      | `String_map [] | `List [] | `List (`String_map [] :: _) ->
          None

    let get_service t fragment =
      match t.service with
      | None ->
          None
      | Some services ->
          List.find_map
            (fun (s : service) ->
              if s.id = fragment || s.id = t.id ^ fragment then
                get_service_endpoint s
              else None )
            services

    let get_verification_key t fragment =
      match t.verification_method with
      | None ->
          None
      | Some methods ->
          List.find_map
            (fun (vm : verification_method) ->
              if vm.id = fragment || vm.id = t.id ^ fragment then
                vm.public_key_multibase
              else None )
            methods
  end

  type document = Document.t

  let cache =
    Ttl_cache.String_cache.create
      ~max_size:(32 * 1024 * 1024)
      ~max_entry_size:(64 * 1024)
      (12 * 60 * 60 * 1000)
      ()

  let resolve_plc did =
    if not (String.starts_with ~prefix:"did:plc:" did) then
      Lwt.return_error "invalid did method"
    else
      try%lwt
        let uri =
          Uri.make ~scheme:"https" ~host:"plc.directory"
            ~path:(Uri.pct_encode did) ()
        in
        match%lwt
          Util.Http.fetch uri
            ~headers:(Cohttp.Header.of_list [("Accept", "application/json")])
        with
        | `OK, body ->
            body |> Json_input.of_existing_string |> Document.of_yojson
            |> Lwt.return
        | _ ->
            Lwt.return_error "failed to resolve"
      with e -> Lwt.return_error (Printexc.to_string e)

  let resolve_web did =
    if not (String.starts_with ~prefix:"did:web:" did) then
      Lwt.return_error "invalid did method"
    else
      try%lwt
        let uri =
          Uri.make ~scheme:"https" ~host:(Str.string_after did 8)
            ~path:"/.well-known/did.json" ()
        in
        match%lwt
          Util.Http.fetch uri ~public_only:true
            ~headers:(Cohttp.Header.of_list [("Accept", "application/json")])
        with
        | `OK, body ->
            body |> Json_input.of_existing_string |> Document.of_yojson
            |> Lwt.return
        | _ ->
            Lwt.return_error "failed to resolve"
      with e -> Lwt.return_error (Printexc.to_string e)

  let resolve ?(skip_cache = false) did =
    match Ttl_cache.String_cache.get cache did with
    | Some from_cache when skip_cache = false ->
        Lwt.return_ok from_cache
    | _ -> (
        let%lwt result =
          match did with
          | did when String.starts_with ~prefix:"did:plc:" did ->
              resolve_plc did
          | did when String.starts_with ~prefix:"did:web:" did ->
              resolve_web did
          | _ ->
              Lwt.return_error "invalid did method"
        in
        match result with
        | Ok doc ->
            Ttl_cache.String_cache.set cache did doc ;
            Lwt.return_ok doc
        | Error err ->
            Lwt.return_error err )

  (* dids that [resolve_issuer] doesn't look up again yet, with the error if it couldn't *)
  let settled : string option Ttl_cache.String_cache.t =
    Ttl_cache.String_cache.create ~max_size:(8 * 1024 * 1024) (30 * 1000) ()

  let time_after_failure = 5 * 1000

  (* for when a did has just changed *)
  let forget did =
    Ttl_cache.String_cache.remove cache did ;
    Ttl_cache.String_cache.remove settled did

  (* the ones that [resolve_issuer] is waiting for *)
  let lookups : (string, (document, string) result Lwt.t) Hashtbl.t =
    Hashtbl.create 16

  (* [resolve] for the issuers of tokens. anyone can send lots of tokens that claim to
     be from some did, so this looks it up only once at a time. with [skip_cache], or if
     that failed, it doesn't do it again right away *)
  let resolve_issuer ?(skip_cache = false) ?(resolve = resolve ~skip_cache:true)
      did : (document, string) result Lwt.t =
    let settle ?ttl_ms error =
      Ttl_cache.String_cache.set settled did error ?ttl_ms
    in
    let look_up () =
      let%lwt result = resolve did in
      ( match result with
      | Error error ->
          settle (Some error) ~ttl_ms:time_after_failure
      | Ok _ ->
          if skip_cache then settle None ) ;
      Lwt.return result
    in
    let stop_waiting () = Hashtbl.remove lookups did ; Lwt.return_unit in
    match
      ( Ttl_cache.String_cache.get cache did
      , Ttl_cache.String_cache.get settled did )
    with
    | Some doc, _ when not skip_cache ->
        Lwt.return_ok doc
    | _, Some (Some error) ->
        Lwt.return_error error
    | Some doc, Some None ->
        Lwt.return_ok doc
    | _ -> (
      match Hashtbl.find_opt lookups did with
      | Some lookup ->
          Lwt.no_cancel lookup
      | None ->
          let lookup = Lwt.finalize look_up stop_waiting in
          if Lwt.is_sleeping lookup then Hashtbl.replace lookups did lookup ;
          Lwt.no_cancel lookup )

  (* the key that signs an account's repo and tokens, as a multikey *)
  let get_signing_key ?skip_cache did : (string, string) result Lwt.t =
    match%lwt resolve_issuer ?skip_cache did with
    | Ok doc ->
        Document.get_verification_key doc "#atproto"
        |> Option.to_result ~none:"no #atproto key in the did document"
        |> Lwt.return
    | Error e ->
        Lwt.return_error e
end
