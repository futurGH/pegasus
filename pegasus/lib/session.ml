type data =
  { current_did: string option [@default None]
  ; logged_in_dids: string list [@default []]
  ; sessions_since: int list [@default []] [@key "created_at"]
        (** the account's [sessions_since] when it was signed in to, for each of
            [logged_in_dids] in the same order. it's another one by now if everyone was
            signed out, or if the account was deleted and came back with the same did.
            cookies from before this was added don't have it *)
  ; session_id: string option [@default None]
  ; admin_authenticated: bool [@default false] }
[@@deriving yojson {strict= false}]

type actor = Frontend.AccountSwitcher.actor =
  {did: string; handle: string; avatar_data_uri: string option}
[@@deriving yojson {strict= false}]

let default =
  { current_did= None
  ; logged_in_dids= []
  ; sessions_since= []
  ; session_id= None
  ; admin_authenticated= false }

type cache_entry = {timestamp: float; data: data}

let cache : (string, cache_entry) Hashtbl.t = Hashtbl.create 100

let cache_ttl = 300.0

module Raw = struct
  let set_session req data =
    let session_id =
      Option.value data.session_id ~default:(Util.random_token ())
    in
    let data_with_id = {data with session_id= Some session_id} in
    Hashtbl.replace cache session_id
      {timestamp= Unix.time (); data= data_with_id} ;
    Dream.set_session_field req "pegasus.session"
      (data_to_yojson data_with_id |> Yojson.Safe.to_string)

  let read_session req =
    match Dream.session_field req "pegasus.session" with
    | Some data_str -> (
      match
        data_of_yojson (try Yojson.Safe.from_string data_str with _ -> `Null)
      with
      | Ok data -> (
        match data.session_id with
        | Some session_id -> (
          match Hashtbl.find_opt cache session_id with
          | Some entry when Unix.time () -. entry.timestamp < cache_ttl ->
              Lwt.return_some entry.data
          | _ ->
              Hashtbl.replace cache session_id {timestamp= Unix.time (); data} ;
              Lwt.return_some data )
        | None ->
            let session_id = Util.random_token () in
            let data_with_id = {data with session_id= Some session_id} in
            Hashtbl.replace cache session_id
              {timestamp= Unix.time (); data= data_with_id} ;
            let%lwt () = set_session req data_with_id in
            Lwt.return_some data_with_id )
      | Error _ ->
          let%lwt () = set_session req default in
          Lwt.return_some default )
    | None ->
        Lwt.return_none

  let get_accounts session =
    List.combine session.logged_in_dids session.sessions_since

  let with_accounts session accounts =
    let logged_in_dids, sessions_since = List.split accounts in
    {session with logged_in_dids; sessions_since}

  (* only those that are still signed in *)
  let find_accounts {logged_in_dids; sessions_since; _} =
    let accounts =
      if List.compare_lengths logged_in_dids sessions_since = 0 then
        List.combine logged_in_dids (List.map Option.some sessions_since)
      else List.map (fun did -> (did, None)) logged_in_dids
    in
    let%lwt db = Data_store.connect () in
    let%lwt starts = Data_store.get_session_starts logged_in_dids db in
    List.filter_map
      (fun (did, expected) ->
        match (List.assoc_opt did starts, expected) with
        | Some (sessions_since, _), Some expected when sessions_since = expected
          ->
            Some (did, sessions_since)
        | Some (sessions_since, true), None ->
            Some (did, sessions_since)
        | _ ->
            None )
      accounts
    |> Lwt.return

  (* goes on with another account if the current one is gone *)
  let get_session req =
    match%lwt read_session req with
    | None ->
        Lwt.return_none
    | Some session ->
        let%lwt accounts = find_accounts session in
        let current_did =
          match session.current_did with
          | Some did when List.mem_assoc did accounts ->
              Some did
          | _ ->
              List.nth_opt accounts 0 |> Option.map fst
        in
        let updated = with_accounts {session with current_did} accounts in
        let%lwt () =
          if updated = session then Lwt.return_unit else set_session req updated
        in
        Lwt.return_some updated

  let clear_session req =
    let%lwt () =
      match%lwt read_session req with
      | Some {session_id= Some id; _} ->
          Hashtbl.remove cache id ; Lwt.return_unit
      | _ ->
          Lwt.return_unit
    in
    Dream.set_session_field req "pegasus.session" ""

  let set_current_did req did =
    match%lwt get_session req with
    | Some session ->
        set_session req {session with current_did= Some did}
    | None ->
        Lwt.return_unit

  let get_current_did req =
    match%lwt get_session req with
    | Some {current_did; _} ->
        Lwt.return current_did
    | None ->
        Lwt.return_none

  let get_logged_in_dids req =
    match%lwt get_session req with
    | Some {logged_in_dids; _} ->
        Lwt.return logged_in_dids
    | None ->
        Lwt.return []

  (* for when someone has signed in *)
  let renew_session req data =
    Option.iter (Hashtbl.remove cache) data.session_id ;
    set_session req {data with session_id= None}
end

open Raw

(* pages say which account they're for, because the browser can use another one by
   the time that someone submits them *)
let check_form ~did = function
  | `Ok fields when List.assoc_opt "did" fields = Some did ->
      `Ok fields
  | `Ok _ ->
      `Wrong_page
  | _ ->
      `Invalid

(* the first sentence of what's shown after something was sent from a page for another
   account. it's on the page for the account that the browser uses now, or on the page
   itself if that stays open *)
let wrong_page_error =
  "This page was signed in to a different account, so nothing was changed."

(* the account that a page was for *)
type other_account =
  | Listed of string  (** its handle. it's still signed in to this browser *)
  | Unlisted of string
      (** its handle. it's no longer signed in to this browser *)
  | Gone  (** it's no longer on this PDS *)

(* [current] is the handle of the account that the browser uses now. [action] is what
   someone tried to do, given the other account's name. [rest] goes after how to get
   back to it *)
let describe_wrong_page ?other
    ?(action = fun name -> "make this change for " ^ name) ?(rest = "") ?current
    () =
  let current =
    Option.fold current ~none:"" ~some:(fun handle ->
        " You're now signed in to @" ^ handle ^ "." )
  in
  match other with
  | Some Gone ->
      Printf.sprintf "%s%s The other account is no longer on this PDS."
        wrong_page_error current
  | Some (Listed _ | Unlisted _) | None ->
      let name, return =
        match other with
        | Some (Listed handle) ->
            ("@" ^ handle, "switch back to it")
        | Some (Unlisted handle) ->
            ("@" ^ handle, "sign in to it again")
        | Some Gone | None ->
            ("the other account", "switch back to it")
      in
      Printf.sprintf "%s%s To %s, %s%s." wrong_page_error current (action name)
        return rest

(* the account that a page was for, if it's still here: its handle, and whether it's
   still signed in to this browser *)
let find_other_account ~(logged_in : actor list) did db =
  match List.find_opt (fun (user : actor) -> user.did = did) logged_in with
  | Some user ->
      Lwt.return (Listed user.handle)
  | None -> (
    match%lwt Data_store.get_actor_by_identifier did db with
    | Some ({did= found; handle; _} : Data_store.Types.actor) when found = did
      ->
        Lwt.return (Unlisted handle)
    | _ ->
        Lwt.return Gone )

(* kept in place of the account that a page was for, when that's no longer here *)
let gone_did = "-"

(* the message, with the accounts in it. [describe_action] is the page's, for the
   action that its form sent. [page_did] is the account that the page was for *)
let find_wrong_page_error ?describe_action ?(action = "") ?page_did
    ~(current : actor) ~logged_in db =
  let%lwt other =
    match page_did with
    | Some did when did = gone_did ->
        Lwt.return_some Gone
    | Some did when did <> current.did ->
        find_other_account ~logged_in did db |> Lwt.map Option.some
    | _ ->
        Lwt.return_none
  in
  Lwt.return
    (describe_wrong_page ?other
       ?action:(Option.map (fun describe -> describe action) describe_action)
       ~current:current.handle () )

(* what a page's form sent, for that message *)
let find_in_form name = function
  | `Ok fields ->
      List.assoc_opt name fields
  | _ ->
      None

(* what someone tried to do on a page for another account, kept for the page that's
   loaded after it: the form's action, a space, and the account that the page was for *)
let wrong_page_key = "pegasus.wrong_page"

(* only an account that's here is kept, or [gone_did], and an action that's a name *)
let remember_wrong_page ?action ?did req db =
  let%lwt did =
    match did with
    | Some did -> (
      match%lwt Data_store.get_actor_by_identifier did db with
      | Some ({did= found; _} : Data_store.Types.actor) when found = did ->
          Lwt.return found
      | _ ->
          Lwt.return gone_did )
    | None ->
        Lwt.return ""
  in
  let action =
    match action with
    | Some action
      when String.length action <= 64
           && String.for_all
                (function 'a' .. 'z' | '_' -> true | _ -> false)
                action ->
        action
    | _ ->
        ""
  in
  Dream.set_session_field req wrong_page_key (action ^ " " ^ did)

(* and forgets it *)
let take_wrong_page req =
  match Dream.session_field req wrong_page_key with
  | None ->
      Lwt.return ("", None)
  | Some kept -> (
      let%lwt () = Dream.drop_session_field req wrong_page_key in
      match String.index_opt kept ' ' with
      | Some i ->
          let did = String.sub kept (i + 1) (String.length kept - i - 1) in
          Lwt.return (String.sub kept 0 i, if did = "" then None else Some did)
      | None ->
          Lwt.return ("", None) )

(* loads the page for the account that the browser uses now. the pages' scripts also
   do this *)
let redirect_from_wrong_page ?action ?did req db path =
  let%lwt () = remember_wrong_page ?action ?did req db in
  Dream.redirect req (path ^ "?wrong_page=1")

(* for that page *)
let get_page_error ?describe_action ~current ~logged_in req db =
  match Dream.query req "wrong_page" with
  | None ->
      Lwt.return_none
  | Some _ ->
      let%lwt action, page_did = take_wrong_page req in
      find_wrong_page_error ?describe_action ~action ?page_did ~current
        ~logged_in db
      |> Lwt.map Option.some

(* for the requests that a page's scripts send, with its account in the query *)
let get_current_did_exn req =
  match%lwt get_current_did req with
  | Some did when Dream.query req "did" = Some did ->
      Lwt.return did
  | current ->
      (* the script then loads the page for the account that the browser uses now,
         which says what happened *)
      let%lwt () =
        match (current, Dream.query req "did") with
        | Some _, Some page_did ->
            let%lwt db = Data_store.connect () in
            remember_wrong_page ~did:page_did req db
        | _ ->
            Lwt.return_unit
      in
      Errors.auth_required "not authorized"

(* [since] is the account's [sessions_since] from before it was clear that they may sign
   in. the password can have been changed after that *)
let log_in_did ?since req did =
  let%lwt db = Data_store.connect () in
  match%lwt Data_store.get_sessions_since ~did db with
  | None ->
      (* it was deleted in the meantime *)
      Lwt.return_unit
  | Some sessions_since when since <> None && since <> Some sessions_since ->
      Lwt.return_unit
  | Some sessions_since ->
      let%lwt session = get_session req |> Lwt.map (Option.value ~default) in
      renew_session req
        ( if List.mem did session.logged_in_dids then
            {session with current_did= Some did}
          else
            with_accounts
              {session with current_did= Some did}
              ((did, sessions_since) :: get_accounts session) )

(* the account that was moved here in this browser, which isn't always signed in after that.
   only for loading the last page of the move again *)
let moved_key = "pegasus.moved"

let remember_move req did =
  Dream.set_session_field req moved_key
    (Printf.sprintf "%d %s" (Util.Time.now_ms ()) did)

(* and when that was *)
let find_move req =
  Option.bind (Dream.session_field req moved_key) (fun move ->
      match String.split_on_char ' ' move with
      | [time; did] ->
          int_of_string_opt time |> Option.map (fun time -> (did, time))
      | _ ->
          None )

let forget_move req = Dream.drop_session_field req moved_key

let log_out_did req did =
  let%lwt () =
    match find_move req with
    | Some (moved, _) when moved = did ->
        forget_move req
    | _ ->
        Lwt.return_unit
  in
  match%lwt get_session req with
  | Some session ->
      let accounts = List.remove_assoc did (get_accounts session) in
      let current_did =
        if session.current_did = Some did then
          List.nth_opt accounts 0 |> Option.map fst
        else session.current_did
      in
      set_session req (with_accounts {session with current_did} accounts)
  | None ->
      Lwt.return_unit

let log_out_all_dids req =
  let%lwt () = forget_move req in
  match%lwt get_session req with
  | Some session ->
      set_session req (with_accounts {session with current_did= None} [])
  | None ->
      Lwt.return_unit

let is_logged_in req did =
  match%lwt get_session req with
  | Some {current_did; logged_in_dids; _} ->
      Lwt.return (current_did = Some did || List.mem did logged_in_dids)
  | None ->
      Lwt.return false

(* the limit in app.bsky.actor.profile *)
let max_avatar_size = 1_000_000

(* in bytes. a profile only has a few short texts *)
let max_profile_size = 64 * 1024

let find_avatar did =
  try%lwt
    let%lwt us = User_store.connect did in
    match%lwt
      User_store.get_small_record us "app.bsky.actor.profile/self"
        ~max_size:max_profile_size
    with
    | Some data -> (
      match Mist.Lex.(String_map.find_opt "avatar" (of_cbor data)) with
      | Some (`BlobRef {ref; _}) -> (
        match%lwt User_store.get_blob us ref ~max_size:max_avatar_size with
        | Some {data; mimetype; _}
          when String.starts_with ~prefix:"image/" mimetype ->
            Lwt.return_some (Util.Html.make_data_uri ~mimetype ~data)
        | _ ->
            Lwt.return_none )
      | _ ->
          Lwt.return_none )
    | None ->
        Lwt.return_none
  with exn ->
    (* like an account that was interrupted while it was being created. its owner
       needs the page to finish it *)
    Log.warn (fun log ->
        log "failed to find the avatar of %s: %s" did (Printexc.to_string exn) ) ;
    Lwt.return_none

let list_logged_in_actors req db =
  match%lwt get_logged_in_dids req with
  | [] ->
      Lwt.return (None, [])
  | dids ->
      let%lwt current_did = Raw.get_current_did req in
      let%lwt actors =
        Lwt_list.filter_map_s
          (fun did ->
            match%lwt Data_store.get_actor_by_identifier did db with
            | Some {handle; _} ->
                let%lwt avatar_data_uri = find_avatar did in
                Lwt.return_some {did; handle; avatar_data_uri}
            | _ ->
                Lwt.return_none )
          dids
      in
      let current_actor =
        List.find_opt (fun (a : actor) -> Some a.did = current_did) actors
      in
      Lwt.return (current_actor, actors)

let set_admin_authenticated req authenticated =
  let%lwt session = get_session req |> Lwt.map (Option.value ~default) in
  renew_session req {session with admin_authenticated= authenticated}

let is_admin_authenticated req =
  match%lwt get_session req with
  | Some {admin_authenticated; _} ->
      Lwt.return admin_authenticated
  | None ->
      Lwt.return false
