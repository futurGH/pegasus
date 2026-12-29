type account_attr = Email | Repo | Status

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

let is_valid_did s =
  match String.split_on_char ':' s with
  | _ when String.length s > 2048 ->
      false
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

let ( let* ) = Option.bind

let get_all_params key params =
  List.filter_map (fun (k, v) -> if k = key then Some v else None) params

(* a scope with an unknown or invalid parameter is rejected as a whole. dropping
   only the bad part could leave a broader grant than was asked for, since
   omitted parameters have defaults *)
let only_params known params =
  if List.for_all (fun (k, _) -> List.mem k known) params then Some () else None

(* a parameter that can also be given before the question mark, but not both *)
let main_param key positional params =
  match (positional, get_all_params key params) with
  | Some value, [] ->
      Some [value]
  | None, (_ :: _ as values) ->
      Some values
  | _ ->
      None

let parse_all parse values =
  let parsed = List.filter_map parse values in
  if List.compare_lengths parsed values = 0 then
    Some (List.sort_uniq compare parsed)
  else None

let single_param key ~default parse params =
  match get_all_params key params with
  | [] ->
      default
  | [value] ->
      parse value
  | _ ->
      None

let multi_param key ~default parse params =
  match get_all_params key params with
  | [] ->
      Some default
  | values ->
      parse_all parse values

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
  | "status" ->
      Some Status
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
  let* () = only_params ["attr"; "action"] params in
  let* attrs = main_param "attr" positional params in
  let* attr =
    match attrs with [attr] -> parse_account_attr attr | _ -> None
  in
  let* actions =
    multi_param "action" ~default:[Read] parse_account_action params
  in
  (* manage includes read *)
  Some {attr; actions= (if List.mem Manage actions then [Manage] else actions)}

let parse_identity_attr = function
  | "handle" ->
      Some Handle
  | "*" ->
      Some Any
  | _ ->
      None

let parse_identity_permission positional params =
  let* () = only_params ["attr"] params in
  let* attrs = main_param "attr" positional params in
  match attrs with
  | [attr] ->
      Option.map (fun attr -> {attr}) (parse_identity_attr attr)
  | _ ->
      None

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
  else if Util.Syntax.is_nsid s then Some (Collection s)
  else None

let parse_repo_permission positional params =
  let* () = only_params ["collection"; "action"] params in
  (* sessions from before actions were written separately have them in a
     comma-separated list *)
  let params =
    List.concat_map
      (function
        | "action", actions ->
            String.split_on_char ',' actions
            |> List.map (fun action -> ("action", action))
        | param ->
            [param] )
      params
  in
  let* collections = main_param "collection" positional params in
  let* collections = parse_all parse_repo_collection collections in
  let* actions =
    multi_param "action" ~default:all_repo_actions parse_repo_action params
  in
  let collections = if List.mem All collections then [All] else collections in
  Some {collections; actions}

let parse_rpc_lxm s =
  if s = "*" then Some AnyLxm
  else if Util.Syntax.is_nsid s then Some (Lxm s)
  else None

let is_valid_atproto_audience s =
  match String.split_on_char '#' s with
  | [did] ->
      is_valid_did did
  | [did; service] ->
      is_valid_did did && service <> ""
      && String.for_all
           (function
             | 'a' .. 'z' | 'A' .. 'Z' | '0' .. '9' | '.' | '_' | '~' | '-' ->
                 true
             | _ ->
                 false )
           service
  | _ ->
      false

let parse_rpc_aud s =
  if s = "*" then Some AnyAud
  else if is_valid_atproto_audience s then Some (Aud s)
  else None

let parse_rpc_permission positional params =
  let* () = only_params ["lxm"; "aud"] params in
  let* lxm = main_param "lxm" positional params in
  let* lxm = parse_all parse_rpc_lxm lxm in
  let lxm = if List.mem AnyLxm lxm then [AnyLxm] else lxm in
  (* aud is required *)
  let* aud = single_param "aud" ~default:None parse_rpc_aud params in
  (* rpc:*?aud=* is forbidden *)
  if aud = AnyAud && lxm = [AnyLxm] then None else Some {lxm; aud}

let parse_accept_pattern s =
  let is_token s =
    s <> ""
    && String.length s <= 127
    && String.for_all
         (function
           | 'a' .. 'z'
           | '0' .. '9'
           | '!'
           | '#'
           | '$'
           | '&'
           | '^'
           | '_'
           | '.'
           | '+'
           | '-' ->
               true
           | _ ->
               false )
         s
  in
  match String.split_on_char '/' (String.lowercase_ascii s) with
  | ["*"; "*"] ->
      Some AnyMime
  | [type_; "*"] when is_token type_ ->
      Some (TypeWildcard type_)
  | [type_; subtype] when is_token type_ && is_token subtype ->
      Some (ExactMime (type_, subtype))
  | _ ->
      None

let parse_blob_permission positional params =
  let* () = only_params ["accept"] params in
  let* accept = main_param "accept" positional params in
  let* accept = parse_all parse_accept_pattern accept in
  Some {accept= (if List.mem AnyMime accept then [AnyMime] else accept)}

let default_space_actions =
  [SpaceRead; SpaceWrite Create; SpaceWrite Update; SpaceWrite Delete]

let parse_space_action = function
  | "read_self" ->
      Some SpaceReadSelf
  | "read" ->
      Some SpaceRead
  | s ->
      Option.map (fun a -> SpaceWrite a) (parse_repo_action s)

let parse_space_permission positional params =
  let* () =
    only_params
      ["spaceType"; "authority"; "skey"; "collection"; "action"; "manage"]
      params
  in
  let* space_types = main_param "spaceType" positional params in
  let* space_type =
    match space_types with
    | ["*"] ->
        Some AnySpaceType
    | [nsid] when Util.Syntax.is_nsid nsid ->
        Some (SpaceType nsid)
    | _ ->
        None
  in
  let* authority =
    single_param "authority" ~default:(Some SelfAuthority)
      (function
        | "self" ->
            Some SelfAuthority
        | "*" ->
            Some AnyAuthority
        | s when is_valid_did s ->
            Some (Authority s)
        | _ ->
            None )
      params
  in
  let* skey =
    single_param "skey" ~default:(Some AnySpaceKey)
      (function
        | "*" ->
            Some AnySpaceKey
        | s when is_valid_space_key s ->
            Some (SpaceKey s)
        | _ ->
            None )
      params
  in
  let* collections =
    multi_param "collection" ~default:[] parse_repo_collection params
  in
  let collections =
    if collections = [] then DeclaredCollections
    else if List.mem All collections then SpaceCollections [All]
    else SpaceCollections collections
  in
  let* actions =
    multi_param "action" ~default:default_space_actions parse_space_action
      params
  in
  let* manage = multi_param "manage" ~default:[] parse_repo_action params in
  Some {space_type; authority; skey; collections; actions; manage}

let parse_include_scope positional params =
  let* () = only_params ["nsid"; "aud"] params in
  let* nsids = main_param "nsid" positional params in
  match (nsids, get_all_params "aud" params) with
  | [nsid], [] when Util.Syntax.is_nsid nsid ->
      Some {nsid; aud= None}
  | [nsid], [aud] when Util.Syntax.is_nsid nsid && is_valid_atproto_audience aud
    ->
      Some {nsid; aud= Some aud}
  | _ ->
      None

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

let show_space_action = function
  | SpaceReadSelf ->
      "read_self"
  | SpaceRead ->
      "read"
  | SpaceWrite action ->
      show_repo_action action

let show_repo_collection = function All -> "*" | Collection c -> c

let show_accept_pattern = function
  | AnyMime ->
      "*/*"
  | TypeWildcard type_ ->
      type_ ^ "/*"
  | ExactMime (type_, subtype) ->
      type_ ^ "/" ^ subtype

(* encode everything but the characters the reference implementation leaves as
   they are *)
let encode_value s =
  let buffer = Buffer.create (String.length s) in
  String.iter
    (function
      | ( 'a' .. 'z'
        | 'A' .. 'Z'
        | '0' .. '9'
        | '-'
        | '_'
        | '.'
        | '~'
        | '*'
        | ':'
        | '/'
        | ','
        | '@'
        | '+' ) as c ->
          Buffer.add_char buffer c
      | c ->
          Buffer.add_string buffer (Printf.sprintf "%%%02X" (Char.code c)) )
    s ;
  Buffer.contents buffer

(* the shortest way to write a scope; parse_scope reads the same scope back *)
let scope_to_string scope =
  let write prefix (key, values) params =
    let positional, params =
      match values with
      | [value] ->
          (":" ^ encode_value value, params)
      | _ ->
          ("", List.map (fun value -> (key, value)) values @ params)
    in
    let query =
      String.concat "&"
        (List.map (fun (k, v) -> k ^ "=" ^ encode_value v) params)
    in
    prefix ^ positional ^ if query = "" then "" else "?" ^ query
  in
  let list key show values = List.map (fun v -> (key, show v)) values in
  match scope with
  | Static Atproto ->
      "atproto"
  | Static TransitionEmail ->
      "transition:email"
  | Static TransitionGeneric ->
      "transition:generic"
  | Static TransitionChatBsky ->
      "transition:chat.bsky"
  | Account {attr; actions} ->
      let attr =
        match attr with Email -> "email" | Repo -> "repo" | Status -> "status"
      in
      write "account" ("attr", [attr])
        (if actions = [Manage] then [("action", "manage")] else [])
  | Identity {attr} ->
      let attr = match attr with Handle -> "handle" | Any -> "*" in
      write "identity" ("attr", [attr]) []
  | Repo {collections; actions} ->
      write "repo"
        ("collection", List.map show_repo_collection collections)
        ( if actions = all_repo_actions then []
          else list "action" show_repo_action actions )
  | Rpc {lxm; aud} ->
      let lxm = List.map (function AnyLxm -> "*" | Lxm nsid -> nsid) lxm in
      let aud = match aud with AnyAud -> "*" | Aud aud -> aud in
      write "rpc" ("lxm", lxm) [("aud", aud)]
  | Blob {accept} ->
      write "blob" ("accept", List.map show_accept_pattern accept) []
  | Space {space_type; authority; skey; collections; actions; manage} ->
      let space_type =
        match space_type with AnySpaceType -> "*" | SpaceType nsid -> nsid
      in
      write "space"
        ("spaceType", [space_type])
        ( ( match authority with
            | SelfAuthority ->
                []
            | AnyAuthority ->
                [("authority", "*")]
            | Authority did ->
                [("authority", did)] )
        @ (match skey with AnySpaceKey -> [] | SpaceKey key -> [("skey", key)])
        @ ( match collections with
          | DeclaredCollections ->
              []
          | SpaceCollections collections ->
              list "collection" show_repo_collection collections )
        @ ( if actions = default_space_actions then []
            else list "action" show_space_action actions )
        @ list "manage" show_repo_action manage )
  | Include {nsid; aud} ->
      write "include" ("nsid", [nsid])
        (Option.fold ~none:[] ~some:(fun aud -> [("aud", aud)]) aud)

(* sorted, without duplicates. a scope that would be read back as anything else
   is left out *)
let scopes_to_string scopes =
  List.filter_map
    (fun scope ->
      let s = scope_to_string scope in
      if parse_scope s = Some scope then Some s else None )
    scopes
  |> List.sort_uniq String.compare
  |> String.concat " "

(* an authority of "self" is the user granting the scope *)
let resolve_self ~did scopes =
  List.map
    (function
      | Space ({authority= SelfAuthority; _} as perm) ->
          Space {perm with authority= Authority did}
      | scope ->
          scope )
    scopes

type account_match = {attr: account_attr; action: account_action}

type identity_match = {attr: identity_attr}

type repo_match = {collection: string; action: repo_action}

type rpc_match = {lxm: string; aud: string}

type blob_match = {mime: string}

type space_operation =
  | ReadOwnRepo
  | ReadSpace
  | WriteRecord of repo_action * string  (** action, collection *)
  | DeleteSomeRecords  (** from any collection *)
  | ManageSpace of repo_action

let show_space_operation = function
  | ReadOwnRepo ->
      "read_self"
  | ReadSpace ->
      "read"
  | WriteRecord (action, collection) ->
      show_repo_action action ^ " on " ^ collection
  | DeleteSomeRecords ->
      "delete"
  | ManageSpace action ->
      "manage=" ^ show_repo_action action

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

let space_authority_matches (perm : space_permission) authority =
  perm.authority = AnyAuthority || perm.authority = Authority authority

(* whether it's allowed in the spaces that the permission is for *)
let space_operation_matches (perm : space_permission) ~declared = function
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
  | DeleteSomeRecords ->
      List.mem (SpaceWrite Delete) perm.actions
  | ManageSpace action ->
      List.mem action perm.manage

(* [declared] is the collections listed by the lexicon of the space's type *)
let space_permission_matches (perm : space_permission) ~declared
    (opts : space_match) =
  (perm.space_type = AnySpaceType || perm.space_type = SpaceType opts.space_type)
  && space_authority_matches perm opts.authority
  && (perm.skey = AnySpaceKey || perm.skey = SpaceKey opts.skey)
  && space_operation_matches perm ~declared opts.op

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

(* whether there can be a space that it's allowed in, for when it isn't known yet which
   one it's about. [authority] is who it belongs to, if that's known *)
let allows_some_space ?authority scopes op =
  List.exists
    (function
      | Space perm ->
          Option.fold authority ~none:true ~some:(space_authority_matches perm)
          && space_operation_matches perm ~declared:[] op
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
    (* some servers ignore case in method names *)
    let is_chat =
      String.starts_with ~prefix:"chat.bsky." (String.lowercase_ascii opts.lxm)
    in
    if is_chat && has_transition_chat_bsky scopes then true
    else if (not is_chat) && has_transition_generic scopes then true
    else allows_rpc scopes opts
end

(* the values in a permission set's entry, in the form they'd have in a scope.
   none if one of them has the wrong type *)
let params_of_lexicon ~multi params =
  let rec convert = function
    | [] ->
        Some []
    | (key, `String value) :: rest when not (List.mem key multi) ->
        Option.map (List.cons (key, value)) (convert rest)
    | (key, `List (_ :: _ as values)) :: rest when List.mem key multi ->
        let strings =
          List.filter_map
            (function `String s -> Some (key, s) | _ -> None)
            values
        in
        if List.compare_lengths strings values = 0 then
          Option.map (List.append strings) (convert rest)
        else None
    | _ ->
        None
  in
  convert params

(* the scopes an app gets by including a permission set. entries that aren't
   valid, or are for something the set's author isn't in charge of, are left
   out *)
let expand_include_scope (inc : include_scope)
    (ps : Lexicon_resolver.permission_set) =
  let is_allowed nsid =
    is_parent_authority_of ~include_nsid:inc.nsid ~permission_nsid:nsid
  in
  List.filter_map
    (fun ({resource; params} : Lexicon_resolver.permission) ->
      match resource with
      | "repo" ->
          let* params =
            params_of_lexicon ~multi:["collection"; "action"] params
          in
          let* perm = parse_repo_permission None params in
          if
            List.for_all
              (function Collection nsid -> is_allowed nsid | All -> false)
              perm.collections
          then Some (Repo perm)
          else None
      | "rpc" ->
          (* a set can't choose the service itself, only leave it open or use
             the one the app named *)
          let* aud =
            match
              ( List.assoc_opt "aud" params
              , List.assoc_opt "inheritAud" params
              , inc.aud )
            with
            | Some (`String "*"), (None | Some (`Bool false)), _ ->
                Some "*"
            | None, Some (`Bool true), aud ->
                aud
            | _ ->
                None
          in
          let* params =
            List.filter (fun (k, _) -> k <> "aud" && k <> "inheritAud") params
            |> params_of_lexicon ~multi:["lxm"]
          in
          let* perm = parse_rpc_permission None (("aud", aud) :: params) in
          if
            List.for_all
              (function Lxm nsid -> is_allowed nsid | AnyLxm -> false)
              perm.lxm
          then Some (Rpc perm)
          else None
      | "space" -> (
          let* params =
            params_of_lexicon ~multi:["collection"; "action"; "manage"] params
          in
          let* perm = parse_space_permission None params in
          (* collections may be under any authority *)
          match perm.space_type with
          | SpaceType nsid when is_allowed nsid ->
              Some (Space perm)
          | _ ->
              None )
      | _ ->
          (* the other resources can't be granted by a permission set *)
          None )
    ps.permissions
