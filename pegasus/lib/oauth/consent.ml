(* works out what an app is asking for, and explains it to the user. the grant is
   made from the same values that are shown, so nothing can be granted that the
   user didn't see *)

module Page = Frontend.OauthAuthorizePage

type permission_set =
  { nsid: string
  ; title: string option
  ; detail: string option
  ; scopes: Scopes.scope list }

type request = {scopes: Scopes.scope list; permission_sets: permission_set list}

type problem =
  | Unavailable  (** a permission set couldn't be loaded *)
  | Too_many  (** more than can sensibly be shown *)

let max_permission_sets = 20

(* counting everything a scope lists, like each of its collections *)
let max_permissions = 500

(* a type of space that declares more kinds of content than this has them
   counted instead of listed *)
let max_declared_collections = 100

let max_space_lines = 1000

(* the most space types and accounts to look up for a single request *)
let max_space_lookups = 50

let set_timeout = 10.0

let name_timeout = 3.0

let problem_to_string = function
  | Unavailable ->
      "We couldn't load the list of permissions this app is asking for, so you \
       can't authorize it right now. Try again later."
  | Too_many ->
      "This app is asking for more permissions than we can show you, so it \
       can't be authorized."

let space_permissions scopes =
  List.filter_map (function Scopes.Space perm -> Some perm | _ -> None) scopes

let all_scopes {scopes; permission_sets} =
  scopes
  @ List.concat_map (fun (set : permission_set) -> set.scopes) permission_sets

let count_permissions scopes =
  let count = function
    | Scopes.Repo {collections; _}
    | Space {collections= SpaceCollections collections; _} ->
        List.length collections
    | Rpc {lxm; _} ->
        List.length lxm
    | Blob {accept} ->
        List.length accept
    | Static _ | Account _ | Identity _ | Space _ | Include _ ->
        1
  in
  List.fold_left (fun total scope -> total + max 1 (count scope)) 0 scopes

(* the grant to store when the user approves. "self" is only resolved when a
   token is issued, once it's certain who that is *)
let granted_scope request = Scopes.scopes_to_string (all_scopes request)

(* parses a requested scope and looks up the permission sets it includes.
   anything we don't understand is left out, and so isn't granted *)
let resolve_request ?(resolve_set = Lexicon_resolver.resolve) scope =
  let includes, scopes =
    Scopes.of_string scope |> List.sort_uniq compare
    |> List.partition_map (function
      | Scopes.Include inc ->
          Left inc
      | scope ->
          Right scope )
  in
  if List.length includes > max_permission_sets then Lwt.return_error Too_many
  else
    let%lwt sets =
      Lwt_list.map_p
        (fun (inc : Scopes.include_scope) ->
          match%lwt
            Lwt_unix.with_timeout set_timeout (fun () -> resolve_set inc.nsid)
          with
          | Ok (set : Lexicon_resolver.permission_set) ->
              Lwt.return_some
                { nsid= inc.nsid
                ; title=
                    Option.bind set.title
                      (Util.Syntax.display_text ~max_length:64)
                ; detail=
                    Option.bind set.detail
                      (Util.Syntax.display_text ~max_length:300)
                ; scopes=
                    Scopes.expand_include_scope inc set
                    |> List.sort_uniq compare }
          | Error e ->
              Log.warn (fun log ->
                  log "failed to resolve permission set %s: %s" inc.nsid e ) ;
              Lwt.return_none
          | exception e ->
              Log.warn (fun log ->
                  log "failed to resolve permission set %s: %s" inc.nsid
                    (Printexc.to_string e) ) ;
              Lwt.return_none )
        includes
    in
    if List.mem None sets then Lwt.return_error Unavailable
    else
      let permission_sets =
        List.filter_map Fun.id sets
        |> List.filter (fun (set : permission_set) -> set.scopes <> [])
      in
      let request = {scopes; permission_sets} in
      let all = all_scopes request in
      let lookups =
        List.concat_map
          (fun (perm : Scopes.space_permission) ->
            ( match perm.space_type with
              | SpaceType nsid ->
                  [nsid]
              | AnySpaceType ->
                  [] )
            @
            match perm.authority with
            | Authority did ->
                [did]
            | SelfAuthority | AnyAuthority ->
                [] )
          (space_permissions all)
        |> List.sort_uniq String.compare
      in
      if
        count_permissions all > max_permissions
        || List.length lookups > max_space_lookups
      then Lwt.return_error Too_many
      else Lwt.return_ok request

(* permissions other than for spaces *)

let describe_scope (scope : Scopes.scope) : Page.permission list =
  match scope with
  | Static Atproto | Space _ | Include _ ->
      []
  | Static TransitionEmail ->
      [Email {manage= false}]
  | Static TransitionGeneric ->
      [ Bluesky
      ; Repo {collection= None; create= true; update= true; delete= true}
      ; Rpc {call= None; service= None}
      ; Upload "*/*" ]
  | Static TransitionChatBsky ->
      [Chat]
  | Account {attr= Email; actions} ->
      [Email {manage= List.mem Scopes.Manage actions}]
  | Account {attr= Repo; actions} ->
      [ Other
          ( if List.mem Scopes.Manage actions then
              "Replace all of your public data, including your posts, with an \
               uploaded copy"
            else "See information about your public data" ) ]
  | Account {attr= Status; actions} ->
      [ Other
          ( if List.mem Scopes.Manage actions then "Deactivate your account"
            else "See whether your account is active" ) ]
  | Identity {attr} ->
      [Identity {full= attr = Any}]
  | Repo {collections; actions} ->
      List.map
        (fun collection ->
          Page.Repo
            { collection=
                ( match collection with
                | Scopes.All ->
                    None
                | Collection nsid ->
                    Some nsid )
            ; create= List.mem Scopes.Create actions
            ; update= List.mem Scopes.Update actions
            ; delete= List.mem Scopes.Delete actions } )
        collections
  | Rpc {lxm; aud} ->
      List.map
        (fun lxm ->
          Page.Rpc
            { call=
                (match lxm with Scopes.AnyLxm -> None | Lxm nsid -> Some nsid)
            ; service= (match aud with AnyAud -> None | Aud aud -> Some aud) } )
        lxm
  | Blob {accept} ->
      List.map
        (fun pattern -> Page.Upload (Scopes.show_accept_pattern pattern))
        accept

(* spaces *)

let join_words = Page.join_words ~conjunction:"and"

type space_names =
  { declared: string list option
        (** the collections the type lists, if that could be loaded *)
  ; authority: string -> string  (** refers to an account by name *) }

(* the grants of one kind of access to the same spaces, together *)
type space_access =
  { space_type: Scopes.space_type
  ; owner: Scopes.space_authority
  ; skey: Scopes.space_key
  ; reads: Scopes.space_action list
  ; writes: (Scopes.space_collections * Scopes.repo_action list) list
  ; manage: Scopes.repo_action list }

let merge_space_permissions ~did (perms : Scopes.space_permission list) =
  let union a b = List.sort_uniq compare (a @ b) in
  let owner (perm : Scopes.space_permission) =
    if perm.authority = Authority did then Scopes.SelfAuthority
    else perm.authority
  in
  List.map
    (fun (perm : Scopes.space_permission) ->
      (perm.space_type, owner perm, perm.skey) )
    perms
  |> List.sort_uniq compare
  |> List.map (fun (space_type, owner', skey) ->
      List.filter
        (fun (perm : Scopes.space_permission) ->
          (perm.space_type, owner perm, perm.skey) = (space_type, owner', skey) )
        perms
      |> List.fold_left
           (fun access (perm : Scopes.space_permission) ->
             let reads, writes =
               List.partition_map
                 (function
                   | Scopes.SpaceWrite action ->
                       Right action
                   | (SpaceRead | SpaceReadSelf) as read ->
                       Left read )
                 perm.actions
             in
             { access with
               reads= union access.reads reads
             ; manage= union access.manage perm.manage
             ; writes=
                 ( if writes = [] then access.writes
                   else
                     let same =
                       List.assoc_opt perm.collections access.writes
                       |> Option.value ~default:[]
                     in
                     (perm.collections, union same writes)
                     :: List.remove_assoc perm.collections access.writes ) } )
           {space_type; owner= owner'; skey; reads= []; writes= []; manage= []}
      |> fun access -> {access with writes= List.sort compare access.writes} )

(* e.g. every space of this kind that you're in. the name of the type is only
   used as a heading. its author could choose one that changes the meaning of
   a sentence that has it in the middle *)
let describe_spaces ~names {space_type; owner; skey; _} =
  let kind, that =
    match space_type with
    | AnySpaceType ->
        ("private space", "")
    | SpaceType _ ->
        ("space of this kind", "that ")
  in
  let which =
    match owner with
    | SelfAuthority ->
        that ^ "you own"
    | AnyAuthority ->
        that ^ "you're in"
    | Authority did ->
        "run by " ^ names.authority did
  in
  match skey with
  | AnySpaceKey ->
      Printf.sprintf "every %s %s" kind which
  | SpaceKey skey ->
      (* a name can be used once per type and owner *)
      let is_single = space_type <> AnySpaceType && owner <> AnyAuthority in
      Printf.sprintf "%s %s named \"%s\" %s"
        (if is_single then "the" else "every")
        kind skey which

let managed access =
  match access.owner with
  | AnyAuthority ->
      {access with owner= SelfAuthority}
  | SelfAuthority | Authority _ ->
      access

let describe_space_access ~names access : Page.space_access list =
  let where = describe_spaces ~names access in
  let line ?(collections = []) ?note text : Page.space_access =
    {text; collections; note}
  in
  let read =
    if List.mem Scopes.SpaceRead access.reads then
      [ line
          (Printf.sprintf
             "See everything in %s, including what other members post" where )
      ]
    else if access.reads <> [] then
      [line (Printf.sprintf "See only what you've posted in %s" where)]
    else []
  in
  let write =
    List.filter_map
      (fun ((collections : Scopes.space_collections), actions) ->
        let verbs =
          List.map
            (function
              | Scopes.Create -> "add" | Update -> "edit" | Delete -> "delete" )
            actions
          |> join_words |> String.capitalize_ascii
        in
        match (collections, access.space_type) with
        | SpaceCollections collections, _ when List.mem Scopes.All collections
          ->
            Some
              (line
                 (Printf.sprintf "%s your content of any kind in %s" verbs where) )
        | SpaceCollections collections, _ ->
            Some
              (line
                 (Printf.sprintf "%s your content of these kinds in %s:" verbs
                    where )
                 ~collections:(List.map Scopes.show_repo_collection collections) )
        | DeclaredCollections, SpaceType _ ->
            let text =
              Printf.sprintf "%s your posts and other content in %s" verbs where
            in
            Some
              ( match names.declared with
              | Some collections
                when List.length collections > max_declared_collections ->
                  line text
                    ~note:
                      (Printf.sprintf
                         "This covers %d kinds of content, which are too many \
                          to list."
                         (List.length collections) )
              | Some [] ->
                  line text
                    ~note:
                      "This kind of space doesn't list any kinds of content \
                       yet, so this doesn't allow anything for now."
              | Some collections ->
                  line (text ^ ":") ~collections
                    ~note:"This list can change if this kind of space does."
              | None ->
                  line text
                    ~note:
                      "We couldn't check which kinds of content this covers." )
        | DeclaredCollections, AnySpaceType ->
            (* nothing to take the kinds of content from, so nothing is granted *)
            None )
      access.writes
  in
  let manage =
    (* spaces can only be managed by the account that owns them *)
    let where = describe_spaces ~names (managed access) in
    let kind =
      match access.space_type with
      | AnySpaceType ->
          "private spaces"
      | SpaceType _ ->
          "spaces of this kind"
    in
    List.map
      (function
        | Scopes.Create ->
            let which =
              match access.owner with
              | Authority did ->
                  " run by " ^ names.authority did
              | SelfAuthority | AnyAuthority ->
                  ""
            in
            line
              ( match access.skey with
              | AnySpaceKey ->
                  Printf.sprintf "Create new %s%s" kind which
              | SpaceKey skey ->
                  Printf.sprintf "Create new %s named \"%s\"%s" kind skey which
              )
        | Update ->
            line ("Change the settings and members of " ^ where)
        | Delete ->
            line
              (Printf.sprintf "Permanently delete %s, with everything in it"
                 where ) )
      access.manage
  in
  read @ write @ manage

(* the access itself is already described. this is for what's easy to miss about
   it when it's broad or can't be undone *)
let warn_about_space_access accesses =
  let is_any access = access.space_type = AnySpaceType in
  let writes_all access =
    List.exists
      (fun ((collections : Scopes.space_collections), _) ->
        match collections with
        | SpaceCollections collections ->
            List.mem Scopes.All collections
        | DeclaredCollections ->
            false )
      access.writes
  in
  let sees_all access = is_any access && List.mem Scopes.SpaceRead access.reads
  and deletes access = List.mem Scopes.Delete access.manage in
  let is_broad access =
    is_any access
    && ( sees_all access || writes_all access || deletes access
       || List.mem Scopes.Update access.manage )
  in
  let sentences =
    List.filter_map
      (fun (applies, sentence) ->
        if List.exists applies accesses then Some sentence else None )
      [ ( is_broad
        , "It will have this access to every kind of private space, now and in \
           the future." )
      ; (sees_all, "That includes other people's messages.")
      ; (deletes, "Spaces that it deletes can't be recovered.") ]
  in
  if sentences = [] then None
  else
    Some
      (String.concat " "
         ("Only continue if you fully trust this app." :: sentences) )

(* gives up on a lookup that's only for display when it takes too long *)
let lookup name f =
  try%lwt Lwt_unix.with_timeout name_timeout f
  with e ->
    Log.warn (fun log ->
        log "consent page: failed to look up %s: %s" name (Printexc.to_string e) ) ;
    Lwt.return_none

(* refer to an account by its handle, if the handle points back at it *)
let name_account ~db did =
  let%lwt handle =
    lookup did (fun () ->
        match%lwt Data_store.get_actor_by_identifier did db with
        | Some {handle; deactivated_at= None; _} ->
            Lwt.return_some handle
        | _ -> (
          match%lwt Id_resolver.Did.resolve did with
          | Ok {also_known_as= Some (aka :: _); _}
            when String.starts_with ~prefix:"at://" aka -> (
              let handle = String.sub aka 5 (String.length aka - 5) in
              if not (Record_validator.is_handle handle) then Lwt.return_none
              else
                match%lwt Id_resolver.Handle.resolve handle with
                | Ok resolved when resolved = did ->
                    Lwt.return_some handle
                | _ ->
                    Lwt.return_none )
          | _ ->
              Lwt.return_none ) )
  in
  Lwt.return
    ( match handle with
    | Some handle ->
        "@" ^ handle
    | None ->
        Printf.sprintf "an account we couldn't verify (%s)" did )

let load_space_type nsid =
  lookup nsid (fun () ->
      Lexicon_resolver.resolve_space nsid |> Lwt.map Result.to_option )

(* one block for each type of space *)
let describe_space_permissions ~name_account
    ?(load_space_type = load_space_type) ~did scopes :
    Page.space_display list Lwt.t =
  let accesses = merge_space_permissions ~did (space_permissions scopes) in
  let%lwt account_names =
    List.filter_map
      (fun access ->
        match access.owner with
        | Scopes.Authority did ->
            Some did
        | SelfAuthority | AnyAuthority ->
            None )
      accesses
    |> List.sort_uniq String.compare
    |> Lwt_list.map_p (fun did ->
        let%lwt name = name_account did in
        Lwt.return (did, name) )
  in
  let authority did =
    List.assoc_opt did account_names |> Option.value ~default:did
  in
  List.map (fun access -> access.space_type) accesses
  |> List.sort_uniq compare
  |> Lwt_list.map_p (fun space_type ->
      let%lwt (spec : Hermes_cli.Lexicon_types.space_spec option) =
        match space_type with
        | Scopes.AnySpaceType ->
            Lwt.return_none
        | SpaceType nsid ->
            load_space_type nsid
      in
      let title =
        Option.bind spec (fun spec -> spec.title)
        |> Fun.flip Option.bind (Util.Syntax.display_text ~max_length:64)
      in
      let nsid =
        match space_type with
        | AnySpaceType ->
            None
        | SpaceType nsid ->
            Some nsid
      in
      let names =
        { declared=
            Option.map
              (fun (spec : Hermes_cli.Lexicon_types.space_spec) ->
                List.filter Util.Syntax.is_nsid spec.collections
                |> List.sort_uniq String.compare )
              spec
        ; authority }
      in
      let accesses =
        List.filter (fun access -> access.space_type = space_type) accesses
      in
      let display : Page.space_display =
        { name=
            Option.value title
              ~default:(Option.value nsid ~default:"private spaces of any kind")
        ; space_type= (if title = None then None else nsid)
        ; named_by=
            ( if title = None then None
              else Option.map Util.Syntax.nsid_domain nsid )
        ; access=
            (* managing spaces is described the same way for different owners *)
            List.concat_map (describe_space_access ~names) accesses
            |> List.fold_left
                 (fun lines line ->
                   if List.mem line lines then lines else line :: lines )
                 []
            |> List.rev
        ; warning= warn_about_space_access accesses }
      in
      Lwt.return display )
  |> Lwt.map
       (List.filter (fun (space : Page.space_display) -> space.access <> []))

let describe_permission_sets request : Page.permission_set_display list =
  List.map
    (fun ({nsid; title; detail; scopes} : permission_set) :
         Page.permission_set_display ->
      { nsid
      ; title
      ; detail
      ; described_by=
          ( if title = None && detail = None then None
            else Some (Util.Syntax.nsid_domain nsid) )
      ; permissions= List.concat_map describe_scope scopes } )
    request.permission_sets

(* what to show the user, and what they grant by approving it. none if they
   can't *)
let describe_request ~name_account ?load_space_type ~did request :
    (Page.request * string option) Lwt.t =
  let refuse problem =
    Lwt.return (Page.Refused (problem_to_string problem), None)
  in
  match request with
  | Error problem ->
      refuse problem
  | Ok request ->
      let%lwt spaces =
        describe_space_permissions ~name_account ?load_space_type ~did
          (all_scopes request)
      in
      let lines =
        List.concat_map
          (fun (space : Page.space_display) -> space.access)
          spaces
        |> List.fold_left
             (fun total ({collections; _} : Page.space_access) ->
               total + 1 + List.length collections )
             0
      in
      if lines > max_space_lines then refuse Too_many
      else
        Lwt.return
          ( Page.Asks_for
              { permissions= List.concat_map describe_scope request.scopes
              ; permission_sets= describe_permission_sets request
              ; spaces }
          , Some (granted_scope request) )
