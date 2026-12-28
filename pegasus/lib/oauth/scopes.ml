type account_attr = Email | Repo

type account_action = Read | Manage

type account_permission = {attr: account_attr; actions: account_action list}

type identity_attr = Handle | Any

type identity_permission = {attr: identity_attr}

type repo_action = Create | Update | Delete

let show_repo_action = function
  | Create ->
      "create"
  | Update ->
      "update"
  | Delete ->
      "delete"

type repo_collection = All | Collection of string

type repo_permission =
  {collections: repo_collection list; actions: repo_action list}

type rpc_lxm = AnyLxm | Lxm of string

type rpc_aud = AnyAud | Aud of string

type rpc_permission = {lxm: rpc_lxm list; aud: rpc_aud}

type accept_pattern =
  | AnyMime  (** */* *)
  | TypeWildcard of string  (** e.g. image/* *)
  | ExactMime of string * string  (** e.g. image/png *)

type blob_permission = {accept: accept_pattern list}

(* read covers every repo in a space, read_self only the user's own *)
type space_action = SpaceReadSelf | SpaceRead | SpaceWrite of repo_action

type space_type = AnySpaceType | SpaceType of string

type space_authority =
  | SelfAuthority  (** the granting user; resolved when a token is issued *)
  | AnyAuthority
  | Authority of string

type space_key = AnySpaceKey | SpaceKey of string

type space_collections =
  | DeclaredCollections
      (** whatever the space type's lexicon declares when the grant is used *)
  | SpaceCollections of repo_collection list

type space_permission =
  { space_type: space_type
  ; authority: space_authority
  ; skey: space_key
  ; collections: space_collections
  ; actions: space_action list
  ; manage: repo_action list }

type include_scope = {nsid: string; aud: string option}

type static_scope =
  | Atproto
  | TransitionEmail
  | TransitionGeneric
  | TransitionChatBsky

type scope =
  | Static of static_scope
  | Account of account_permission
  | Identity of identity_permission
  | Repo of repo_permission
  | Rpc of rpc_permission
  | Blob of blob_permission
  | Space of space_permission
  | Include of include_scope

let is_valid_nsid s =
  let segments = String.split_on_char '.' s in
  let valid_segment seg =
    String.length seg > 0
    && String.for_all
         (fun c ->
           (c >= 'a' && c <= 'z')
           || (c >= 'A' && c <= 'Z')
           || (c >= '0' && c <= '9')
           || c = '-' )
         seg
  in
  List.length segments >= 3 && List.for_all valid_segment segments

let is_valid_did s =
  match String.split_on_char ':' s with
  | "did" :: method_ :: (_ :: _ as id) ->
      String.length method_ > 0
      && String.for_all (fun c -> c >= 'a' && c <= 'z') method_
      && List.for_all
           (String.for_all (function
             | 'a' .. 'z' | 'A' .. 'Z' | '0' .. '9' | '.' | '_' | '-' | '%' ->
                 true
             | _ ->
                 false ))
           id
      && (not (String.ends_with ~suffix:":" s))
      && not (String.ends_with ~suffix:"%" s)
  | _ ->
      false

(* space keys have the same syntax as record keys *)
let is_valid_space_key s =
  let len = String.length s in
  len > 0 && len <= 512 && s <> "." && s <> ".."
  && String.for_all
       (function
         | 'a' .. 'z' | 'A' .. 'Z' | '0' .. '9' | '.' | '_' | ':' | '~' | '-' ->
             true
         | _ ->
             false )
       s

(* check if permission_nsid is under include_nsid's authority *)
let is_parent_authority_of ~include_nsid ~permission_nsid =
  let include_authority = Util.Syntax.nsid_authority include_nsid in
  let permission_authority = Util.Syntax.nsid_authority permission_nsid in
  String.equal include_authority permission_authority
  || String.starts_with ~prefix:(include_authority ^ ".") permission_authority

let parse_params s =
  if s = "" then []
  else
    String.split_on_char '&' s
    |> List.filter (fun pair -> pair <> "")
    |> List.map (fun pair ->
        match String.index_opt pair '=' with
        | Some i ->
            ( Uri.pct_decode (String.sub pair 0 i)
            , Uri.pct_decode
                (String.sub pair (i + 1) (String.length pair - i - 1)) )
        | None ->
            (Uri.pct_decode pair, "") )

let get_all_params key params =
  List.filter_map (fun (k, v) -> if k = key then Some v else None) params

let get_single_param key params =
  match get_all_params key params with [v] -> Some v | _ -> None

let parse_scope_syntax s =
  let qmark_idx = String.index_opt s '?' in
  let colon_idx = String.index_opt s ':' in
  let prefix_end =
    match (qmark_idx, colon_idx) with
    | None, None ->
        String.length s
    | Some q, None ->
        q
    | None, Some c ->
        c
    | Some q, Some c ->
        min q c
  in
  let prefix = String.sub s 0 prefix_end in
  let positional =
    match colon_idx with
    | Some c when c = prefix_end ->
        let end_pos =
          match qmark_idx with Some q -> q | None -> String.length s
        in
        if end_pos > c + 1 then
          Some (Uri.pct_decode (String.sub s (c + 1) (end_pos - c - 1)))
        else None
    | _ ->
        None
  in
  let params =
    match qmark_idx with
    | Some q when q < String.length s - 1 ->
        parse_params (String.sub s (q + 1) (String.length s - q - 1))
    | _ ->
        []
  in
  (prefix, positional, params)

let parse_account_attr = function
  | "email" ->
      Some Email
  | "repo" ->
      Some Repo
  | _ ->
      None

let parse_account_action = function
  | "read" ->
      Some Read
  | "manage" ->
      Some Manage
  | _ ->
      None

let parse_account_permission positional params =
  let attr = positional |> Option.map parse_account_attr |> Option.join in
  let action_strs = get_all_params "action" params in
  let actions =
    if action_strs = [] then [Read]
    else List.filter_map parse_account_action action_strs
  in
  match (actions, attr) with
  | _action :: _, Some attr ->
      Some {attr; actions}
  | _ ->
      None

let parse_identity_attr = function
  | "handle" ->
      Some Handle
  | "*" ->
      Some Any
  | _ ->
      None

let parse_identity_permission positional _params =
  positional
  |> Option.map parse_identity_attr
  |> Option.join
  |> Option.map (fun attr -> {attr})

let parse_repo_action = function
  | "create" ->
      Some Create
  | "update" ->
      Some Update
  | "delete" ->
      Some Delete
  | _ ->
      None

let all_repo_actions = [Create; Update; Delete]

let parse_repo_collection s =
  if s = "*" then Some All
  else if is_valid_nsid s then Some (Collection s)
  else None

let parse_repo_permission positional params =
  (* duplicate positional and query parameters not allowed *)
  let has_collection_param = get_all_params "collection" params <> [] in
  if positional <> None && has_collection_param then None
  else
    let collection_strs =
      match positional with
      | Some p ->
          [p]
      | None ->
          get_all_params "collection" params
    in
    if collection_strs = [] then None
    else
      let collections = List.filter_map parse_repo_collection collection_strs in
      if collections = [] then None
      else
        let action_strs = get_all_params "action" params in
        let actions =
          if action_strs = [] then all_repo_actions
          else List.filter_map parse_repo_action action_strs
        in
        if actions = [] then None else Some {collections; actions}

let parse_rpc_lxm s =
  if s = "*" then Some AnyLxm
  else if is_valid_nsid s then Some (Lxm s)
  else None

let is_valid_atproto_audience s =
  let parts = String.split_on_char '#' s in
  match parts with
  | [did] | [did; _] -> (
    match String.split_on_char ':' did with
    | "did" :: method_ :: _ when String.length method_ > 0 ->
        true
    | _ ->
        false )
  | _ ->
      false

let parse_rpc_aud s =
  if s = "*" then Some AnyAud
  else if is_valid_atproto_audience s then Some (Aud s)
  else None

let parse_rpc_permission positional params =
  (* duplicate positional and query parameters not allowed *)
  let has_lxm_param = get_all_params "lxm" params <> [] in
  if positional <> None && has_lxm_param then None
  else
    let lxm_strs =
      match positional with
      | Some p ->
          [p]
      | None ->
          get_all_params "lxm" params
    in
    if lxm_strs = [] then None
    else
      let lxms = List.filter_map parse_rpc_lxm lxm_strs in
      if lxms = [] then None
      else
        match get_single_param "aud" params with
        | None ->
            None (* aud is required *)
        | Some aud_str -> (
          match parse_rpc_aud aud_str with
          | None ->
              None
          | Some aud ->
              (* rpc:*?aud=* is forbidden *)
              if aud = AnyAud && List.mem AnyLxm lxms then None
              else Some {lxm= lxms; aud} )

let parse_accept_pattern s =
  if s = "*/*" then Some AnyMime
  else
    match String.split_on_char '/' s with
    | [type_; "*"] when String.length type_ > 0 ->
        Some (TypeWildcard type_)
    | [type_; subtype]
      when String.length type_ > 0
           && String.length subtype > 0
           && (not (String.contains type_ '*'))
           && not (String.contains subtype '*') ->
        Some (ExactMime (type_, subtype))
    | _ ->
        None

let parse_blob_permission positional params =
  (* duplicate positional and query parameters not allowed *)
  let has_accept_param = get_all_params "accept" params <> [] in
  if positional <> None && has_accept_param then None
  else
    let accept_strs =
      match positional with
      | Some p ->
          [p]
      | None ->
          get_all_params "accept" params
    in
    if accept_strs = [] then None
    else
      let accepts = List.filter_map parse_accept_pattern accept_strs in
      if accepts = [] then None else Some {accept= accepts}

let default_space_actions =
  [SpaceRead; SpaceWrite Create; SpaceWrite Update; SpaceWrite Delete]

let parse_space_action = function
  | "read_self" ->
      Some SpaceReadSelf
  | "read" ->
      Some SpaceRead
  | s ->
      Option.map (fun a -> SpaceWrite a) (parse_repo_action s)

(* unlike the other resources, a space scope with any unknown or invalid
   parameter is rejected as a whole. dropping only the bad part could leave a
   broader grant than was asked for, since omitted parameters have defaults *)
let parse_space_permission positional params =
  let ( let* ) = Option.bind in
  let known =
    ["spaceType"; "authority"; "skey"; "collection"; "action"; "manage"]
  in
  let single key ~default parse =
    match get_all_params key params with
    | [] ->
        default
    | [v] ->
        parse v
    | _ ->
        None
  in
  let multi key ~default parse =
    match get_all_params key params with
    | [] ->
        Some default
    | values ->
        let parsed = List.filter_map parse values in
        if List.compare_lengths parsed values = 0 then
          Some (List.sort_uniq compare parsed)
        else None
  in
  let parse_type = function
    | "*" ->
        Some AnySpaceType
    | s when is_valid_nsid s ->
        Some (SpaceType s)
    | _ ->
        None
  in
  if List.exists (fun (k, _) -> not (List.mem k known)) params then None
  else
    let* space_type =
      match (positional, get_all_params "spaceType" params) with
      | Some s, [] | None, [s] ->
          parse_type s
      | _ ->
          None
    in
    let* authority =
      single "authority" ~default:(Some SelfAuthority) (function
        | "self" ->
            Some SelfAuthority
        | "*" ->
            Some AnyAuthority
        | s when is_valid_did s ->
            Some (Authority s)
        | _ ->
            None )
    in
    let* skey =
      single "skey" ~default:(Some AnySpaceKey) (function
        | "*" ->
            Some AnySpaceKey
        | s when is_valid_space_key s ->
            Some (SpaceKey s)
        | _ ->
            None )
    in
    let* collections = multi "collection" ~default:[] parse_repo_collection in
    let collections =
      if collections = [] then DeclaredCollections
      else if List.mem All collections then SpaceCollections [All]
      else SpaceCollections collections
    in
    let* actions =
      multi "action" ~default:default_space_actions parse_space_action
    in
    let* manage = multi "manage" ~default:[] parse_repo_action in
    Some {space_type; authority; skey; collections; actions; manage}

let show_space_action = function
  | SpaceReadSelf ->
      "read_self"
  | SpaceRead ->
      "read"
  | SpaceWrite action ->
      show_repo_action action

let show_repo_collection = function All -> "*" | Collection c -> c

let space_permission_to_string perm =
  let params =
    ( match perm.authority with
      | SelfAuthority ->
          []
      | AnyAuthority ->
          [("authority", "*")]
      | Authority did ->
          [("authority", did)] )
    @ ( match perm.skey with
      | AnySpaceKey ->
          []
      | SpaceKey skey ->
          [("skey", skey)] )
    @ ( match perm.collections with
      | DeclaredCollections ->
          []
      | SpaceCollections collections ->
          List.map (fun c -> ("collection", show_repo_collection c)) collections
      )
    @ ( if perm.actions = default_space_actions then []
        else List.map (fun a -> ("action", show_space_action a)) perm.actions )
    @ List.map (fun a -> ("manage", show_repo_action a)) perm.manage
  in
  let space_type =
    match perm.space_type with AnySpaceType -> "*" | SpaceType t -> t
  in
  "space:" ^ space_type
  ^
  if params = [] then ""
  else
    "?"
    ^ String.concat "&"
        (List.map (fun (k, v) -> k ^ "=" ^ Uri.pct_encode v) params)

(* explain a space grant in plain words, one line per kind of access.
   [authority_name] is how to refer to the authority if it's a specific did *)
let describe_space_permission ?authority_name perm =
  let where =
    ( match perm.authority with
      | SelfAuthority ->
          "your own spaces"
      | AnyAuthority ->
          "any of your spaces, including ones hosted by others"
      | Authority did ->
          "spaces hosted by " ^ Option.value authority_name ~default:did )
    ^
    match perm.skey with
    | AnySpaceKey ->
        ""
    | SpaceKey skey ->
        Printf.sprintf " (only \"%s\")" skey
  in
  let show_actions actions =
    String.concat ", " (List.map show_repo_action actions)
    |> String.capitalize_ascii
  in
  let read =
    if List.mem SpaceRead perm.actions then ["Read everything in " ^ where]
    else if List.mem SpaceReadSelf perm.actions then
      ["Read only your own records in " ^ where]
    else []
  in
  let write =
    let actions =
      List.filter_map
        (function SpaceWrite a -> Some a | _ -> None)
        perm.actions
    in
    let what =
      match (perm.collections, perm.space_type) with
      | SpaceCollections collections, _ when List.mem All collections ->
          Some "any of your records"
      | SpaceCollections collections, _ ->
          Some
            ( "your "
            ^ String.concat ", " (List.map show_repo_collection collections)
            ^ " records" )
      | DeclaredCollections, SpaceType _ ->
          Some "the records this kind of space uses"
      | DeclaredCollections, AnySpaceType ->
          None
    in
    match (actions, what) with
    | [], _ | _, None ->
        []
    | _, Some what ->
        [Printf.sprintf "%s %s in %s" (show_actions actions) what where]
  in
  let manage =
    match perm.manage with
    | [] ->
        []
    | actions ->
        [Printf.sprintf "%s the spaces themselves" (show_actions actions)]
  in
  read @ write @ manage

let resolve_space_authority ~did perm =
  match perm.authority with
  | SelfAuthority ->
      {perm with authority= Authority did}
  | _ ->
      perm

let parse_include_scope positional params =
  match positional with
  | None ->
      None
  | Some nsid -> (
      if not (is_valid_nsid nsid) then None
      else
        let aud = get_single_param "aud" params in
        (* validate aud if present *)
        match aud with
        | Some a when not (is_valid_atproto_audience a) ->
            None
        | _ ->
            Some {nsid; aud} )

let parse_static_scope = function
  | "atproto" ->
      Some (Static Atproto)
  | "transition:email" ->
      Some (Static TransitionEmail)
  | "transition:generic" ->
      Some (Static TransitionGeneric)
  | "transition:chat.bsky" ->
      Some (Static TransitionChatBsky)
  | _ ->
      None

let parse_scope s =
  match parse_static_scope s with
  | Some scope ->
      Some scope
  | None -> (
      let prefix, positional, params = parse_scope_syntax s in
      match prefix with
      | "account" ->
          Option.map
            (fun p -> Account p)
            (parse_account_permission positional params)
      | "identity" ->
          Option.map
            (fun p -> Identity p)
            (parse_identity_permission positional params)
      | "repo" ->
          Option.map (fun p -> Repo p) (parse_repo_permission positional params)
      | "rpc" ->
          Option.map (fun p -> Rpc p) (parse_rpc_permission positional params)
      | "blob" ->
          Option.map (fun p -> Blob p) (parse_blob_permission positional params)
      | "space" ->
          Option.map
            (fun p -> Space p)
            (parse_space_permission positional params)
      | "include" ->
          Option.map
            (fun p -> Include p)
            (parse_include_scope positional params)
      | _ ->
          None )

let parse_scopes s =
  if s = "" then []
  else
    String.split_on_char ' ' s
    |> List.filter (fun s -> s <> "")
    |> List.filter_map parse_scope

type account_match = {attr: account_attr; action: account_action}

type identity_match = {attr: identity_attr}

type repo_match = {collection: string; action: repo_action}

type rpc_match = {lxm: string; aud: string}

type blob_match = {mime: string}

type space_operation =
  | ReadOwnRepo
  | ReadSpace
  | WriteRecord of repo_action * string  (** action, collection *)
  | ManageSpace of repo_action

type space_match =
  {space_type: string; authority: string; skey: string; op: space_operation}

let account_permission_matches (perm : account_permission) (opts : account_match)
    =
  perm.attr = opts.attr
  && (List.mem Manage perm.actions || List.mem opts.action perm.actions)

let identity_permission_matches (perm : identity_permission)
    (opts : identity_match) =
  perm.attr = Any || perm.attr = opts.attr

let repo_permission_matches (perm : repo_permission) (opts : repo_match) =
  List.mem opts.action perm.actions
  && ( List.mem All perm.collections
     || List.mem (Collection opts.collection) perm.collections )

let rpc_permission_matches (perm : rpc_permission) (opts : rpc_match) =
  (perm.aud = AnyAud || perm.aud = Aud opts.aud)
  && (List.mem AnyLxm perm.lxm || List.mem (Lxm opts.lxm) perm.lxm)

let accept_matches_mime pattern mime =
  match pattern with
  | AnyMime ->
      true
  | TypeWildcard t -> (
    match String.split_on_char '/' mime with
    | [type_; _subtype]
      when (not (String.contains type_ '*'))
           && not (String.contains _subtype '*') ->
        String.lowercase_ascii type_ = String.lowercase_ascii t
    | _ ->
        false )
  | ExactMime (t, s) -> (
    match String.split_on_char '/' mime with
    | [type_; subtype]
      when (not (String.contains type_ '*'))
           && not (String.contains subtype '*') ->
        String.lowercase_ascii type_ = String.lowercase_ascii t
        && String.lowercase_ascii subtype = String.lowercase_ascii s
    | _ ->
        false )

let blob_permission_matches perm (opts : blob_match) =
  List.exists (fun pat -> accept_matches_mime pat opts.mime) perm.accept

(* [declared] is the collections listed by the lexicon of the space's type *)
let space_permission_matches (perm : space_permission) ~declared
    (opts : space_match) =
  (perm.space_type = AnySpaceType || perm.space_type = SpaceType opts.space_type)
  && (perm.authority = AnyAuthority || perm.authority = Authority opts.authority)
  && (perm.skey = AnySpaceKey || perm.skey = SpaceKey opts.skey)
  &&
  match opts.op with
  | ReadOwnRepo ->
      List.mem SpaceRead perm.actions || List.mem SpaceReadSelf perm.actions
  | ReadSpace ->
      List.mem SpaceRead perm.actions
  | WriteRecord (action, collection) -> (
      List.mem (SpaceWrite action) perm.actions
      &&
      match (perm.collections, perm.space_type) with
      | SpaceCollections collections, _ ->
          List.mem All collections
          || List.mem (Collection collection) collections
      | DeclaredCollections, SpaceType _ ->
          List.mem collection declared
      | DeclaredCollections, AnySpaceType ->
          (* no single declaration to draw a default from *)
          false )
  | ManageSpace action ->
      List.mem action perm.manage

type t = scope list

let of_string s = parse_scopes s

let of_list strs = List.filter_map parse_scope strs

let allows_account scopes opts =
  List.exists
    (fun scope ->
      match scope with
      | Account perm ->
          account_permission_matches perm opts
      | _ ->
          false )
    scopes

let allows_identity scopes opts =
  List.exists
    (fun scope ->
      match scope with
      | Identity perm ->
          identity_permission_matches perm opts
      | _ ->
          false )
    scopes

let allows_repo scopes opts =
  List.exists
    (fun scope ->
      match scope with
      | Repo perm ->
          repo_permission_matches perm opts
      | _ ->
          false )
    scopes

let allows_rpc scopes opts =
  List.exists
    (fun scope ->
      match scope with
      | Rpc perm ->
          rpc_permission_matches perm opts
      | _ ->
          false )
    scopes

let allows_blob scopes opts =
  List.exists
    (fun scope ->
      match scope with
      | Blob perm ->
          blob_permission_matches perm opts
      | _ ->
          false )
    scopes

(* transition scopes never grant access to spaces *)
let allows_space scopes ~declared opts =
  List.exists
    (fun scope ->
      match scope with
      | Space perm ->
          space_permission_matches perm ~declared opts
      | _ ->
          false )
    scopes

let has_atproto scopes = List.mem (Static Atproto) scopes

let has_transition_email scopes = List.mem (Static TransitionEmail) scopes

let has_transition_generic scopes = List.mem (Static TransitionGeneric) scopes

let has_transition_chat_bsky scopes =
  List.mem (Static TransitionChatBsky) scopes

module Transition = struct
  let allows_account scopes (opts : account_match) =
    if opts.attr = Email && opts.action == Read && has_transition_email scopes
    then true
    else allows_account scopes opts

  let allows_blob scopes (opts : blob_match) =
    if has_transition_generic scopes then true else allows_blob scopes opts

  let allows_repo scopes (opts : repo_match) =
    if has_transition_generic scopes then true else allows_repo scopes opts

  let allows_rpc scopes (opts : rpc_match) =
    if opts.lxm = "*" && has_transition_generic scopes then true
    else if
      (not (String.starts_with opts.lxm ~prefix:"chat.bsky."))
      && has_transition_generic scopes
    then true
    else if
      String.starts_with opts.lxm ~prefix:"chat.bsky."
      && has_transition_chat_bsky scopes
    then true
    else allows_rpc scopes opts
end

(* convert a permission from permission set to scope string *)
let permission_to_scope ~include_aud (perm : Lexicon_resolver.permission) =
  match perm.resource with
  | "rpc" -> (
    match perm.lxm with
    | None | Some [] ->
        None
    | Some lxms -> (
        let aud =
          match perm.aud with
          | Some a ->
              Some a
          | None ->
              if Option.value perm.inherit_aud ~default:false then include_aud
              else None
        in
        match aud with
        | None ->
            None (* rpc requires aud *)
        | Some a ->
            Some
              (List.map
                 (fun lxm ->
                   Printf.sprintf "rpc:%s?aud=%s" lxm (Uri.pct_encode a) )
                 lxms ) ) )
  | "repo" -> (
    match perm.collection with
    | None | Some [] ->
        None
    | Some collections ->
        let actions =
          Option.value perm.action ~default:["create"; "update"; "delete"]
        in
        let action_str =
          let action_set = List.sort String.compare actions in
          let default_set = ["create"; "delete"; "update"] in
          if action_set = default_set then ""
          else "?action=" ^ String.concat "," actions
        in
        Some
          (List.map
             (fun coll -> Printf.sprintf "repo:%s%s" coll action_str)
             collections ) )
  | "blob" -> (
    match perm.accept with
    | None | Some [] ->
        None
    | Some accepts ->
        Some (List.map (fun accept -> Printf.sprintf "blob:%s" accept) accepts)
    )
  | "space" -> (
    match (perm.space_type, perm.collection, perm.action, perm.manage) with
    | None, _, _, _
    | Some "*", _, _, _
    | _, Some [], _, _
    | _, _, Some [], _
    | _, _, _, Some [] ->
        (* sets must name a space type, and empty lists aren't valid *)
        None
    | Some space_type, collection, action, manage ->
        let single key = Option.fold ~none:[] ~some:(fun v -> [(key, v)]) in
        let multi key =
          Option.fold ~none:[] ~some:(List.map (fun v -> (key, v)))
        in
        parse_space_permission (Some space_type)
          ( single "authority" perm.authority
          @ single "skey" perm.skey
          @ multi "collection" collection
          @ multi "action" action @ multi "manage" manage )
        |> Option.map (fun p -> [space_permission_to_string p]) )
  | "account" | "identity" ->
      (* account and identity permissions can't be granted via permission sets *)
      None
  | _ ->
      None

(* expand include scope to list of granular scopes,
   validating authority for each permission nsid & applying inheritAud *)
let expand_include_scope (inc : include_scope)
    (ps : Lexicon_resolver.permission_set) =
  let allowed_resources = ["rpc"; "repo"; "space"] in
  ps.permissions
  |> List.filter (fun (p : Lexicon_resolver.permission) ->
      List.mem p.resource allowed_resources )
  |> List.filter_map (fun (p : Lexicon_resolver.permission) ->
      let nsids_to_check =
        match p.resource with
        | "rpc" ->
            Option.value p.lxm ~default:[]
        | "repo" ->
            (* filter out wildcards from collection validation *)
            Option.value p.collection ~default:[]
            |> List.filter (fun c -> c <> "*" && is_valid_nsid c)
        | "space" ->
            (* collections may be under any authority *)
            Option.to_list p.space_type
        | _ ->
            []
      in
      let all_valid =
        List.for_all
          (fun nsid ->
            is_parent_authority_of ~include_nsid:inc.nsid ~permission_nsid:nsid )
          nsids_to_check
      in
      if all_valid then permission_to_scope ~include_aud:inc.aud p else None )
  |> List.flatten

(* expand all scopes, resolving includes, to expanded scope string.
   did is the granting user, whom an authority of "self" refers to *)
let expand_scopes ~did (scopes : scope list) : string list Lwt.t =
  let%lwt expanded =
    Lwt_list.map_p
      (fun scope ->
        match scope with
        | Include inc -> (
          match%lwt Lexicon_resolver.resolve inc.nsid with
          | Error e ->
              Logs.warn (fun l ->
                  l "failed to resolve permission set %s: %s" inc.nsid e ) ;
              Lwt.return []
          | Ok ps ->
              Lwt.return
                (List.map
                   (fun s ->
                     match parse_scope s with
                     | Some (Space perm) ->
                         space_permission_to_string
                           (resolve_space_authority ~did perm)
                     | _ ->
                         s )
                   (expand_include_scope inc ps) ) )
        | Static Atproto ->
            Lwt.return ["atproto"]
        | Static TransitionEmail ->
            Lwt.return ["transition:email"]
        | Static TransitionGeneric ->
            Lwt.return ["transition:generic"]
        | Static TransitionChatBsky ->
            Lwt.return ["transition:chat.bsky"]
        | Account perm ->
            let attr_str =
              match perm.attr with Email -> "email" | Repo -> "repo"
            in
            let actions_str =
              if List.mem Manage perm.actions then "?action=manage" else ""
            in
            Lwt.return [Printf.sprintf "account:%s%s" attr_str actions_str]
        | Identity perm ->
            let attr_str =
              match perm.attr with Handle -> "handle" | Any -> "*"
            in
            Lwt.return [Printf.sprintf "identity:%s" attr_str]
        | Repo perm ->
            let colls =
              List.map
                (function All -> "*" | Collection c -> c)
                perm.collections
            in
            let actions = List.map show_repo_action perm.actions in
            let action_str =
              if actions = ["create"; "update"; "delete"] then ""
              else "?action=" ^ String.concat "," actions
            in
            Lwt.return
              (List.map
                 (fun c -> Printf.sprintf "repo:%s%s" c action_str)
                 colls )
        | Rpc perm ->
            let lxms =
              List.map (function AnyLxm -> "*" | Lxm l -> l) perm.lxm
            in
            let aud_str = match perm.aud with AnyAud -> "*" | Aud a -> a in
            Lwt.return
              (List.map
                 (fun l ->
                   Printf.sprintf "rpc:%s?aud=%s" l (Uri.pct_encode aud_str) )
                 lxms )
        | Blob perm ->
            let accepts =
              List.map
                (function
                  | AnyMime ->
                      "*/*"
                  | TypeWildcard t ->
                      t ^ "/*"
                  | ExactMime (t, s) ->
                      t ^ "/" ^ s )
                perm.accept
            in
            Lwt.return (List.map (fun a -> Printf.sprintf "blob:%s" a) accepts)
        | Space perm ->
            Lwt.return
              [space_permission_to_string (resolve_space_authority ~did perm)] )
      scopes
  in
  Lwt.return (List.flatten expanded |> List.sort_uniq String.compare)

let scopes_to_string scopes = String.concat " " scopes
