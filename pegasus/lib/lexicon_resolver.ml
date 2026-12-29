(* [params] is everything else in the entry. what's allowed there depends on the
   resource, and is up to Oauth.Scopes *)
type permission = {resource: string; params: (string * Yojson.Safe.t) list}

let permission_of_yojson = function
  | `Assoc fields -> (
    match List.assoc_opt "resource" fields with
    | Some (`String resource) ->
        let params =
          List.filter
            (fun (key, _) -> key <> "type" && key <> "resource")
            fields
        in
        Ok {resource; params}
    | _ ->
        Error "permission has no resource" )
  | _ ->
      Error "permission isn't an object"

let permission_to_yojson {resource; params} =
  `Assoc (("resource", `String resource) :: params)

type permission_set =
  { title: string option [@default None]
  ; title_lang: (string * string) list option [@default None]
  ; detail: string option [@default None]
  ; detail_lang: (string * string) list option [@default None]
  ; permissions: permission list }
[@@deriving yojson {strict= false}]

type lexicon_def =
  { type_: string [@key "type"]
  ; title: string option [@default None]
  ; detail: string option [@default None]
  ; permissions: permission list option [@default None] }
[@@deriving yojson {strict= false}]

(* in bytes, as json. far more than any real one needs *)
let max_lexicon_size = 512 * 1024

let cache : permission_set Ttl_cache.String_cache.t =
  Ttl_cache.String_cache.create
    ~max_size:(32 * 1024 * 1024)
    (3 * Util.Time.hour) ()

let schema_cache : Hermes_cli.Lexicon_types.lexicon_doc Ttl_cache.String_cache.t
    =
  Ttl_cache.String_cache.create
    ~max_size:(32 * 1024 * 1024)
    (3 * Util.Time.hour) ()

(* reuse dns client from id_resolver *)
let dns_client = Id_resolver.Handle.dns_client

(* resolve did authority for nsid *)
let resolve_did_authority nsid =
  let domain = "_lexicon." ^ Util.Syntax.nsid_domain nsid in
  (* the details are about how this server is set up, not about the lexicon *)
  let failed details =
    Log.warn (fun log -> log "couldn't look up %s: %s" domain details) ;
    Lwt.return_error ("couldn't look up " ^ domain)
  in
  try%lwt
    let%lwt result =
      Dns_client_lwt.getaddrinfo dns_client Dns.Rr_map.Txt
        (Domain_name.of_string_exn domain)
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
        failed e
  with exn -> failed (Printexc.to_string exn)

(* fetch lexicon document from authority's repo *)
let fetch_lexicon ~did ~nsid =
  try%lwt
    match%lwt Id_resolver.Did.resolve did with
    | Error e ->
        Lwt.return_error ("failed to resolve DID: " ^ e)
    | Ok doc -> (
      match Id_resolver.Did.Document.get_service doc "#atproto_pds" with
      | None ->
          Lwt.return_error "no PDS service in DID document"
      | Some pds -> (
        try%lwt
          Remote_record.fetch_up_to ~max_size:max_lexicon_size ~pds ~did
            ~collection:"com.atproto.lexicon.schema" ~rkey:nsid
          |> Lwt.map Result.ok
        with _ -> Lwt.return_error ("failed to fetch lexicon record " ^ nsid) )
      )
  with exn -> Lwt.return_error (Printexc.to_string exn)

(* extract defs.main from a lexicon schema document *)
let extract_main_def record =
  match Yojson.Safe.Util.(member "defs" record |> member "main") with
  | exception Yojson.Safe.Util.Type_error (e, _) ->
      Error ("lexicon parse failed: " ^ e)
  | `Null ->
      Error "lexicon has no defs.main"
  | main -> (
    match lexicon_def_of_yojson main with
    | Error e ->
        Error ("failed to parse defs.main: " ^ e)
    | Ok def ->
        Ok def )

(* parse lexicon record into permission_set *)
let parse_permission_set record =
  match extract_main_def record with
  | Error e ->
      Error e
  | Ok def -> (
      if def.type_ <> "permission-set" then
        Error ("not a permission-set lexicon: " ^ def.type_)
      else
        match def.permissions with
        | None ->
            Error "permission-set has no permissions"
        | Some permissions ->
            Ok
              { title= def.title
              ; title_lang= None (* skip localized titles for now *)
              ; detail= def.detail
              ; detail_lang= None (* skip localized details for now *)
              ; permissions } )

(* resolve and parse permission set from nsid *)
let resolve nsid =
  match Ttl_cache.String_cache.get cache nsid with
  | Some cached ->
      Lwt.return_ok cached
  | None -> (
    match%lwt resolve_did_authority nsid with
    | Error e ->
        Lwt.return_error ("DNS resolution failed: " ^ e)
    | Ok did -> (
      match%lwt fetch_lexicon ~did ~nsid with
      | Error e ->
          Lwt.return_error ("lexicon fetch failed: " ^ e)
      | Ok json -> (
        match parse_permission_set json with
        | Error e ->
            Lwt.return_error e
        | Ok ps ->
            Ttl_cache.String_cache.set cache nsid ps ;
            Lwt.return_ok ps ) ) )

let clear_cache nsid = Ttl_cache.String_cache.remove cache nsid

(* resolve and parse a lexicon document from nsid *)
let resolve_schema nsid =
  match Ttl_cache.String_cache.get schema_cache nsid with
  | Some cached ->
      Lwt.return_ok cached
  | None -> (
    match%lwt resolve_did_authority nsid with
    | Error e ->
        Lwt.return_error ("DNS resolution failed: " ^ e)
    | Ok did -> (
      match%lwt fetch_lexicon ~did ~nsid with
      | Error e ->
          Lwt.return_error ("lexicon fetch failed: " ^ e)
      | Ok json -> (
        try
          let doc = Hermes_cli.Parser.parse_lexicon_doc json in
          Ttl_cache.String_cache.set schema_cache nsid doc ;
          Lwt.return_ok doc
        with Failure e | Yojson.Safe.Util.Type_error (e, _) ->
          Lwt.return_error ("lexicon parse failed: " ^ e) ) ) )

(* resolve the declaration of a space type *)
let resolve_space nsid :
    (Hermes_cli.Lexicon_types.space_spec, string) Lwt_result.t =
  match%lwt resolve_schema nsid with
  | Error e ->
      Lwt.return_error e
  | Ok doc -> (
    match
      List.find_map
        (function
          | {Hermes_cli.Lexicon_types.name= "main"; type_def= Space spec} ->
              Some spec
          | _ ->
              None )
        doc.defs
    with
    | Some spec ->
        Lwt.return_ok spec
    | None ->
        Lwt.return_error ("not a space lexicon: " ^ nsid) )

let is_schema_cached nsid = Ttl_cache.String_cache.mem schema_cache nsid

let clear_schema_cache nsid = Ttl_cache.String_cache.remove schema_cache nsid

(* the collections that a space type declares are part of what some apps may do, so
   this can't be as easily upset as other lookups. a declaration that worked before
   is used until there's a new one, everyone who's waiting shares one lookup, and one
   that failed isn't tried again right away *)

let last_declarations : string list Ttl_cache.String_cache.t =
  Ttl_cache.String_cache.create ~capacity:1000
    ~max_size:(64 * 1024 * 1024)
    (7 * Util.Time.day) ()

let failed_declarations : string Ttl_cache.String_cache.t =
  Ttl_cache.String_cache.create ~capacity:1000
    ~max_size:(4 * 1024 * 1024)
    Util.Time.minute ()

let declaration_lookups : (string, (string list, string) result Lwt.t) Hashtbl.t
    =
  Hashtbl.create 16

(* in seconds *)
let declaration_timeout = ref 10.

(* in bytes, for all of the names together. many times what a space type needs *)
let max_declaration_size = 65536

let check_declaration collections : (string list, string) result =
  let size =
    List.fold_left (fun size name -> size + String.length name) 0 collections
  in
  if size > max_declaration_size then Error "it declares too many collections"
  else Ok collections

let look_up_declaration ~resolve nsid : (string list, string) Lwt_result.t =
  let%lwt result =
    try%lwt
      Lwt_unix.with_timeout !declaration_timeout (fun () ->
          let%lwt spec = resolve nsid in
          Lwt.return
            (Result.bind spec
               (fun ({collections; _} : Hermes_cli.Lexicon_types.space_spec) ->
                 check_declaration collections ) ) )
    with
    | Lwt_unix.Timeout ->
        Lwt.return_error "timed out"
    | exn ->
        Lwt.return_error (Printexc.to_string exn)
  in
  ( match result with
  | Ok collections ->
      Ttl_cache.String_cache.set last_declarations nsid collections
  | Error e ->
      Log.warn (fun log -> log "couldn't look up the space type %s: %s" nsid e) ;
      Ttl_cache.String_cache.set failed_declarations nsid e ) ;
  Hashtbl.remove declaration_lookups nsid ;
  Lwt.return result

(* returns the declaration that's known right away if it has all of [wanted], and gets
   the current one for the next time *)
let declared_collections ?(resolve = resolve_space) ~wanted nsid :
    (string list, string) Lwt_result.t =
  let lookup =
    match
      ( Hashtbl.find_opt declaration_lookups nsid
      , Ttl_cache.String_cache.get failed_declarations nsid )
    with
    | Some lookup, _ ->
        lookup
    | None, Some e ->
        Lwt.return_error e
    | None, None ->
        let lookup = look_up_declaration ~resolve nsid in
        if Lwt.is_sleeping lookup then
          Hashtbl.replace declaration_lookups nsid lookup ;
        lookup
  in
  let last () = Ttl_cache.String_cache.get last_declarations nsid in
  match last () with
  | Some known when List.for_all (fun name -> List.mem name known) wanted ->
      Lwt.return_ok known
  | _ -> (
      let%lwt result = Lwt.no_cancel lookup in
      match (result, last ()) with
      | Error _, Some known ->
          Lwt.return_ok known
      | _ ->
          Lwt.return result )
