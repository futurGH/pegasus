(* the part of the migration page that copies spaces. the PDS that the account is moving
   from is a server on this machine, which can be wrong in many ways *)

open Alcotest
open Pegasus
open Lwt.Infix
open Space_requests
open Archives
module Json = Yojson.Safe
module Store = Space.Store
module Moving = Space.Moving
module Migrate = Api.Account_.Migrate
module State = Migrate.State
module Spaces = Migrate.Spaces
module Remote_spaces = Migrate.Remote_spaces
module Page = Frontend.MigratePage

(* the old PDS *)

type content =
  { policy: Json.t option  (** none in someone else's space *)
  ; members: (string * bool * bool) list
  ; writers: (string * string * string) list
  ; records: (string * bytes) list option  (** none without a repo *)
  ; rev: string
  ; space_rev: string }

let there : (string, content) Hashtbl.t = Hashtbl.create 10

(* the ones that were deleted there *)
let deleted : string list ref = ref []

(* what it answers instead, by the name of the method and the space *)
let instead :
    (string -> string -> (Dream.request -> Dream.response Lwt.t) option) ref =
  ref (fun _ _ -> None)

let page_size = ref 100

let xrpc_error ?(status = `Bad_Request) ?(message = "no") error =
  respond ~status
    (Json.to_string
       (`Assoc [("error", `String error); ("message", `String message)]) )

let query name req = Option.value (Dream.query req name) ~default:""

let view uri {policy; records; rev; space_rev; _} : Json.t =
  let data records =
    `Assoc
      [ ( "$bytes"
        , `String
            (Base64.encode_string ~pad:false (Bytes.to_string (digest records)))
        ) ]
  in
  `Assoc
    ( ("space", `String uri)
      :: Option.fold records ~none:[] ~some:(fun records ->
          [("repoRev", `String rev); ("data", data records)] )
    @ if policy = None then [] else [("spaceRev", `String space_rev)] )

let list_there req =
  let cursor = query "cursor" req in
  let left =
    Hashtbl.fold (fun uri content acc -> (uri, content) :: acc) there []
    |> List.sort compare
    |> List.filter (fun (uri, _) -> uri > cursor)
  in
  let page = List.take !page_size left in
  let next =
    if List.length left > !page_size then
      [("cursor", `String (fst (Option.get (Mist.Util.last page))))]
    else []
  in
  respond_json
    (`Assoc
       (("spaces", `List (List.map (fun (uri, c) -> view uri c) page)) :: next)
    )
    req

let archive_there name uri =
  match (name, Hashtbl.find_opt there uri) with
  | "getRepo", Some {records= Some records; rev; _} ->
      repo_archive ~space:uri ~rev records >|= Option.some
  | "exportSpaceMeta", Some {policy= Some policy; members; writers; _} ->
      meta_archive uri
        ( policy_pair policy
          :: List.map (fun member -> member_pair member) members
        @ List.map (fun writer -> writer_pair writer) writers )
      >|= Option.some
  | _ ->
      Lwt.return_none

let send_archive archive =
  respond ~content_type:Space.Archive.content_type archive

let answer_all () =
  let method_ name answer =
    Hashtbl.replace answers ("/xrpc/com.atproto.space." ^ name) (fun req ->
        match !instead name (query "space" req) with
        | Some answer ->
            answer req
        | None ->
            answer req )
  in
  let archive name =
    method_ name (fun req ->
        match%lwt archive_there name (query "space" req) with
        | Some archive ->
            send_archive archive req
        | None ->
            xrpc_error "SpaceNotFound" req )
  in
  method_ "listSpaces" list_there ;
  archive "getRepo" ;
  archive "exportSpaceMeta" ;
  method_ "authorizeSpaceSync" (fun req ->
      let%lwt body = Dream.body req in
      let space = text "space" (Json.from_string body) in
      xrpc_error
        (if List.mem space !deleted then "SpaceDeleted" else "SpaceNotFound")
        req )

(* what it was asked for since the last time, apart from the list *)
let asked () =
  let list =
    List.rev_map
      (fun req ->
        let name =
          List.hd (List.rev (String.split_on_char '.' (path_of req)))
        in
        (name, query "space" req) )
      !requests
    |> List.filter (fun (name, _) ->
        List.mem name ["getRepo"; "exportSpaceMeta"] )
    |> List.sort compare
  in
  requests := [] ;
  list

let check_asked what expected =
  check (list (pair string string)) what (List.sort compare expected) (asked ())

(* revs from before now, in order *)
let start = (Util.Time.now_ms () - Util.Time.hour) * 1000

let rev n = Mist.Tid.of_timestamp_us ~clockid:3 (Int64.of_int (start + n))

let post n = (Printf.sprintf "com.example.post/%04d" n, note (string_of_int n))

let posts count = List.init count post

let own = uri "own"

let diary = uri "diary"

let lounge = uri ~authority:other_did "lounge"

let content ?policy ?(members = []) ?(writers = []) ?records ?(at = 1) () =
  {policy; members; writers; records; rev= rev at; space_rev= rev at}

let mine ?(policy = list_policy) ?members ?writers ?(records = posts 3) ?at () =
  content ~policy ?members ?writers ~records ?at ()

let theirs ?(records = posts 3) ?at () = content ~records ?at ()

let put_there uri content = Hashtbl.replace there uri content

(* this server *)

let new_state db : State.t Lwt.t =
  let%lwt actor = Data_store.get_actor_by_identifier did db >|= Option.get in
  Lwt.return
    { State.did
    ; handle= actor.handle
    ; old_pds= "https://old.invalid"
    ; session= `Null
    ; email= actor.email
    ; blobs_imported= 0
    ; blobs_failed= 0
    ; blobs_cursor= ""
    ; blobs_wait_until= 0
    ; blob_problem= None
    ; blobs_stalled= 0
    ; blobs_refused= false
    ; blobs_tried= false
    ; blobs_untried= 0
    ; blobs_too_large= 0
    ; plc_requested= false
    ; blob_failures_blocked= false
    ; deactivated_at= actor.deactivated_at
    ; old_signing_key= None
    ; local_repo= Undecided
    ; imported_rev= None
    ; head= None
    ; missing_accepted= false
    ; preferences_copied= false
    ; new_password_hash= None
    ; spaces= State.no_spaces }

let with_move f =
  with_db (fun db ->
      Hashtbl.reset there ;
      deleted := [] ;
      (instead := fun _ _ -> None) ;
      page_size := 100 ;
      let%lwt () = Data_store.deactivate_actor did db in
      let%lwt origin = serve () in
      answer_all () ;
      requests := [] ;
      let%lwt state = new_state db in
      f db state (Hermes.make_client ~service:origin ()) )

let show_outcome : Spaces.outcome -> string = function
  | All_copied ->
      "all copied"
  | Unfinished ->
      "unfinished"
  | Some_failed ->
      "some failed"
  | Not_listed ->
      "not listed"

(* copies for one request, and returns what the state is after it *)
let copy ?(why = "copy") ?(is_last = false) ?has_changed db (state : State.t)
    client expected =
  let%lwt (result : Spaces.result) =
    Spaces.copy ~address:"" ~is_last state client db
  in
  let%lwt problems =
    read_store (fun conn -> Moving.list conn ~move:(Spaces.current_move state))
    >|= List.filter_map (fun ({listed; problem; _} : Moving.t) ->
        Option.map (fun problem -> listed.uri ^ ": " ^ problem) problem )
  in
  let outcome = show_outcome result.outcome in
  if outcome <> expected then List.iter prerr_endline problems ;
  check string why expected outcome ;
  Option.iter
    (fun expected -> check bool (why ^ ": is new") expected result.has_changed)
    has_changed ;
  Lwt.return {state with spaces= result.spaces}

(* the person tries again *)
let retry (state : State.t) =
  {state with spaces= {state.spaces with step= To_list}}

let list_known (state : State.t) =
  read_store (fun conn -> Moving.list conn ~move:(Spaces.current_move state))

let find_known state uri =
  list_known state
  >|= List.find_opt (fun ({listed; _} : Moving.t) -> listed.uri = uri)

let problem_of state uri =
  find_known state uri
  >|= fun known -> Option.bind known (fun ({problem; _} : Moving.t) -> problem)

let check_problem ?(why = "") state uri expected =
  let%lwt problem = problem_of state uri in
  check (option string) (why ^ " problem of " ^ uri) expected problem ;
  Lwt.return_unit

let check_records ?(why = "") space expected =
  let%lwt stored =
    read_store (fun conn ->
        Store.list_records conn (parsed space) ~limit:100_000 )
  in
  let show =
    List.map (fun (path, data) -> path ^ " " ^ Digest.(bytes data |> to_hex))
  in
  check (list string)
    (why ^ " records in " ^ space)
    (show expected)
    (show
       (List.map
          (fun ({path; data; _} : Store.record) -> (path, Option.get data))
          stored ) ) ;
  let%lwt state = get_state space in
  if expected <> [] then
    check (option string)
      (why ^ " hash of " ^ space)
      (Some Digest.(bytes (digest expected) |> to_hex))
      (Option.map
         (fun ({hash; _} : Store.repo) ->
           Digest.(bytes (Lthash.digest hash) |> to_hex) )
         state ) ;
  Lwt.return_unit

let has_space space =
  read_store (fun conn -> Store.get_space conn (parsed space))
  >|= function Some (Active _) -> true | _ -> false

let check_space ?(why = "") space expected =
  let%lwt found = has_space space in
  check bool (why ^ " has " ^ space) expected found ;
  Lwt.return_unit

let count_members space =
  read_store (fun conn -> Store.count_members conn (parsed space))

let execute sql =
  let%lwt store = User_store.connect did in
  Util.Sqlite.use_pool store.db (fun conn -> Migrations.execute_raw conn sql)

let get_rev space =
  get_state space >|= fun state -> Option.get (rev_of_state state)

let some_members = [(other_did, true, true); ("did:web:a.invalid", true, false)]

(* another tool, or an earlier stay *)
let import_here db ?(records = posts 10) ?members ?policy space =
  let%lwt () =
    match policy with
    | None ->
        Lwt.return_unit
    | Some policy ->
        let%lwt archive =
          meta_archive space
            ( policy_pair policy
            :: List.map
                 (fun member -> member_pair member)
                 (Option.value members ~default:[]) )
        in
        let%lwt status, body =
          let%lwt response =
            request ~auth:me ~content_type:Space.Archive.content_type
              ~body:archive db "importSpaceMeta"
          in
          let%lwt body = Dream.body response in
          Lwt.return (Dream.status_to_int (Dream.status response), body)
        in
        check (pair int string) "import" (200, "") (status, body) ;
        Lwt.return_unit
  in
  let%lwt archive = repo_archive ~space ~rev:(rev 0) records in
  let%lwt response =
    request ~auth:me ~content_type:Space.Archive.content_type ~body:archive db
      "importRepo"
  in
  check int "import" 200 (Dream.status_to_int (Dream.status response)) ;
  Lwt.return_unit

(* the usual *)

let test_copy db state client =
  put_there own
    (mine ~members:some_members ~writers:[(other_did, rev 0, rev 1)] ()) ;
  put_there diary (mine ~policy:personal ~records:[] ()) ;
  put_there (uri "empty") (content ~policy:public_policy ()) ;
  put_there lobby (theirs ~records:(posts 2) ()) ;
  put_there lounge (theirs ~records:(posts 250) ()) ;
  page_size := 2 ;
  let%lwt state = copy db state client "all copied" ~has_changed:true in
  check (pair int int) "progress" (5, 5)
    (state.spaces.copied, state.spaces.total) ;
  check bool "step" true (state.spaces.step = Copied) ;
  check_asked "each once"
    [ ("exportSpaceMeta", own)
    ; ("exportSpaceMeta", diary)
    ; ("exportSpaceMeta", uri "empty")
    ; ("getRepo", own)
    ; ("getRepo", diary)
    ; ("getRepo", uri "empty")
    ; ("getRepo", lobby)
    ; ("getRepo", lounge) ] ;
  let%lwt () = check_records own (posts 3) in
  let%lwt () = check_records diary [] in
  let%lwt () = check_records lobby (posts 2) in
  let%lwt () = check_records lounge (posts 250) in
  let%lwt () = check_space (uri "empty") true in
  let%lwt members = count_members own in
  check int "members" 2 members ;
  let%lwt writers =
    read_store (fun conn -> Store.list_writers conn (parsed own) ~limit:10)
  in
  check bool "the other writer" true
    (List.exists (fun ({did; _} : Store.writer) -> did = other_did) writers) ;
  (* nothing is downloaded twice *)
  let%lwt state =
    copy db state client "all copied" ~is_last:true ~has_changed:false
  in
  (* the list doesn't say when only the members or rules of a space have changed *)
  let own_ones =
    [ ("exportSpaceMeta", own)
    ; ("exportSpaceMeta", diary)
    ; ("exportSpaceMeta", uri "empty") ]
  in
  check_asked "nothing else" own_ones ;
  (* what changed in the meantime *)
  put_there own
    (mine ~members:(List.tl some_members) ~records:(posts 4) ~at:5 ()) ;
  put_there lounge (theirs ~records:(posts 251) ~at:5 ()) ;
  Hashtbl.remove there diary ;
  Hashtbl.remove there lobby ;
  put_there (uri "new") (mine ()) ;
  let%lwt _ =
    copy db state client "all copied" ~is_last:true ~has_changed:true
  in
  check_asked "only those"
    ( [ ("getRepo", own)
      ; ("getRepo", lounge)
      ; ("exportSpaceMeta", uri "new")
      ; ("getRepo", uri "new")
      ; ("getRepo", lobby) ]
    @ own_ones ) ;
  let%lwt () = check_records own (posts 4) in
  let%lwt members = count_members own in
  check int "members" 1 members ;
  let%lwt () = check_records lounge (posts 251) in
  let%lwt () = check_space diary false in
  let%lwt repo = get_state lobby in
  check bool "left the lobby" true (repo = None) ;
  check_records (uri "new") (posts 3)

(* apps ask for what's newer than the revs that they know *)
let test_revs db state client =
  put_there own (mine ()) ;
  put_there lobby (theirs ()) ;
  let%lwt state = copy db state client "all copied" in
  let check_newer =
    Lwt_list.iter_s (fun space ->
        let%lwt here = get_rev space in
        let {rev; _} = Hashtbl.find there space in
        check bool "goes on from the one there" true (here >= rev) ;
        Lwt.return_unit )
  in
  let%lwt () = check_newer [own; lobby] in
  put_there own (mine ~records:(posts 1) ~at:9 ()) ;
  put_there lobby (theirs ~records:(posts 1) ~at:9 ()) ;
  let%lwt state = copy db state client "all copied" ~is_last:true in
  let%lwt () = check_newer [own; lobby] in
  (* apps would have to start over if it changed each time that it's looked at *)
  let%lwt before = get_rev lobby in
  (instead :=
     fun name _ ->
       if name = "listSpaces" then
         Some
           (respond_json
              (`Assoc
                 [ ( "spaces"
                   , `List
                       (List.map
                          (fun uri -> `Assoc [("space", `String uri)])
                          [own; lobby] ) ) ] ) )
       else None ) ;
  let%lwt _ = copy db state client "all copied" ~has_changed:false in
  let%lwt after = get_rev lobby in
  check string "stays the same" before after ;
  Lwt.return_unit

(* what the old PDS can answer *)

let truncate archive = String.sub archive 0 (String.length archive * 2 / 3)

let flip archive =
  let bytes = Bytes.of_string archive in
  let i = Bytes.length bytes - 3 in
  Bytes.set_uint8 bytes i (Bytes.get_uint8 bytes i lxor 1) ;
  Bytes.to_string bytes

let incomplete =
  "Your current PDS sent an incomplete copy, or one that this PDS doesn't \
   understand."

(* returns what's wrong with each of these answers, and whether it's worth it to ask for
   the same again right away *)
let bad_repos () =
  let archive ?repo ?space ?at records =
    repo_archive ?repo ?space ?rev:(Option.map rev at) records >|= send_archive
  in
  let%lwt other_account = archive ~repo:other_did ~at:1 (posts 3) in
  let%lwt other_space = archive ~space:lounge ~at:1 (posts 3) in
  let%lwt older = archive ~at:0 (posts 3) in
  let%lwt whole = repo_archive ~rev:(rev 1) (posts 3) in
  Lwt.return
    [ ( "an error"
      , xrpc_error ~status:`Internal_Server_Error "InternalServerError"
      , 3
      , "Your current PDS answered with an error (500)." )
    ; ( "a message"
      , xrpc_error ~message:"ask  the \u{202e}admin\n" "InvalidRequest"
      , 1
      , "Your current PDS says: \"ask the admin\"" )
    ; ( "a page"
      , respond ~status:`Bad_Request ~content_type:"text/html" "<h1>no</h1>"
      , 1
      , "Your current PDS answered with an error (400)." )
    ; ( "a page that looks fine"
      , respond ~content_type:"text/html" "<h1>hello</h1>"
      , 3
      , incomplete )
    ; ("nothing", send_archive "", 3, incomplete)
    ; ("a part", send_archive (truncate whole), 3, incomplete)
    ; ("a changed record", send_archive (flip whole), 3, incomplete)
    ; ("more than all", send_archive (whole ^ whole), 3, incomplete)
    ; ( "another account's"
      , other_account
      , 1
      , "Your current PDS sent a different repository." )
    ; ( "from another space"
      , other_space
      , 1
      , "Your current PDS sent a different repository." )
    ; ( "from before"
      , older
      , 1
      , "Your current PDS sent an older copy than expected." )
    ; ( "a redirect"
      , redirect_to "http://127.0.0.1:1/"
      , 1
      , "Your current PDS answered with an error (302)." )
    ; ( "it's not there"
      , xrpc_error "RepoNotFound"
      , 2
      , "Your current PDS lists the space, but then says that it isn't there."
      )
    ; ( "signed out"
      , xrpc_error ~status:`Unauthorized "AuthMissing"
      , 1
      , Remote_spaces.signed_out ) ]

let test_bad_repos db state client =
  put_there lobby (theirs ()) ;
  let%lwt bad = bad_repos () in
  let%lwt state =
    Lwt_list.fold_left_s
      (fun state (why, answer, attempts, reason) ->
        (instead := fun name _ -> if name = "getRepo" then Some answer else None) ;
        requests := [] ;
        let%lwt state = copy ~why db (retry state) client "some failed" in
        check (pair int int) why (0, 1)
          (state.State.spaces.copied, state.spaces.total) ;
        check bool why true (state.spaces.step = Blocked) ;
        check int (why ^ ": attempts") attempts (List.length (asked ())) ;
        let%lwt () = check_problem ~why state lobby (Some reason) in
        let%lwt repo = get_state lobby in
        check bool (why ^ ": nothing is saved") true (repo = None) ;
        Lwt.return state )
      state bad
  in
  (instead := fun _ _ -> None) ;
  let%lwt state = copy db (retry state) client "all copied" in
  let%lwt () = check_problem state lobby None in
  check_records lobby (posts 3)

let test_bad_meta db state client =
  put_there own (mine ()) ;
  let%lwt other = meta_archive diary [policy_pair list_policy] in
  let%lwt strange =
    meta_archive own [policy_pair (policy "newspace" [("a", `Int 1)])]
  in
  let%lwt whole =
    meta_archive own
      (policy_pair list_policy :: List.map (fun m -> member_pair m) some_members)
  in
  let%lwt state =
    Lwt_list.fold_left_s
      (fun state (why, archive, reason) ->
        (instead :=
           fun name _ ->
             if name = "exportSpaceMeta" then Some (send_archive archive)
             else None ) ;
        let%lwt state = copy ~why db (retry state) client "some failed" in
        let%lwt () = check_problem ~why state own (Some reason) in
        let%lwt () = check_space ~why own false in
        Lwt.return state )
      state
      [ ("another space", other, "Your current PDS sent a different space.")
      ; ( "new rules"
        , strange
        , "This PDS doesn't support the space's settings for who can use it." )
      ; ("a part", truncate whole, incomplete) ]
  in
  (instead := fun _ _ -> None) ;
  let%lwt _ = copy db (retry state) client "all copied" in
  check_space own true

(* one that's too large doesn't keep the others from being copied *)
let test_too_large db state client =
  put_there own (mine ()) ;
  put_there lobby (theirs ~records:(posts 400) ()) ;
  put_there lounge (theirs ~records:(posts 400) ()) ;
  (* it doesn't always say how large it is *)
  (instead :=
     fun name uri ->
       if name = "getRepo" && uri = lounge then
         Some
           (fun _ ->
             let%lwt archive = archive_there name uri >|= Option.get in
             Dream.stream
               ~headers:[("Content-Type", Space.Archive.content_type)]
               (fun stream ->
                 let half = String.length archive / 2 in
                 let%lwt () = Dream.write stream (String.sub archive 0 half) in
                 let%lwt () = Dream.flush stream in
                 Dream.write stream
                   (String.sub archive half (String.length archive - half)) ) )
       else None ) ;
  let limit = Api.Space_.Common.max_archive_size in
  let before = !limit in
  limit := 10_000 ;
  let%lwt state =
    Lwt.finalize
      (fun () -> copy db state client "some failed")
      (fun () ->
        limit := before ;
        Lwt.return_unit )
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun space ->
        check_problem state space
          (Some
             "The space's data is larger than this PDS allows. The \
              administrator of this PDS can raise the limit." ) )
      [lobby; lounge]
  in
  let%lwt () = check_records own (posts 3) in
  let%lwt _ = copy db (retry state) client "all copied" in
  check_records lounge (posts 400)

(* something here goes wrong while a space is saved *)
let test_not_saved db state client =
  put_there own (mine ()) ;
  let fail_on table =
    execute
      (Printf.sprintf
         "CREATE TRIGGER full_disk BEFORE UPDATE OF %s BEGIN SELECT \
          RAISE(ABORT, 'disk full'); END"
         table )
  in
  let%lwt () = fail_on "copied_repo ON moving_space" in
  let%lwt state = copy db state client "some failed" in
  let%lwt () =
    check_problem state own
      (Some "Something went wrong on this PDS while saving the space.")
  in
  (* what's written down about it is always the same as what's there *)
  let%lwt () = check_records own [] in
  let%lwt () = execute "DROP TRIGGER full_disk" in
  requests := [] ;
  let%lwt _ = copy db (retry state) client "all copied" in
  check_asked "it isn't needed twice"
    [("exportSpaceMeta", own); ("getRepo", own)] ;
  check_records own (posts 3)

(* the list *)

let show_listing = function
  | Ok Remote_spaces.No_spaces ->
      "no spaces"
  | Ok (Spaces spaces) ->
      List.map
        (fun ({uri; repo; space_rev} : Moving.listed) ->
          Printf.sprintf "%s %s %s" uri
            ( match repo with
            | No_repo ->
                "-"
            | Repo {rev; data} ->
                rev ^ "+" ^ Option.value data ~default:"" )
            (Option.value space_rev ~default:"-") )
        spaces
      |> List.sort compare |> String.concat ", "
  | Error (Remote_spaces.Failed {reason; _}) ->
      reason
  | Error Gone ->
      "gone"
  | Error (Wait_until _) ->
      "wait"

let list_there_as why answer client expected =
  (instead := fun name _ -> if name = "listSpaces" then Some answer else None) ;
  let%lwt listing =
    Remote_spaces.list_spaces ~is_late:(fun () -> true) client
  in
  check string why expected (show_listing listing) ;
  Lwt.return_unit

let not_understood = "Your current PDS sent something that we don't understand."

let test_list _db _state client =
  let page ?cursor spaces =
    `Assoc
      ( ("spaces", `List spaces)
      :: Option.fold cursor ~none:[] ~some:(fun c -> [("cursor", `String c)]) )
  in
  let space ?(fields = []) uri = `Assoc (("space", `String uri) :: fields) in
  let check why answer expected = list_there_as why answer client expected in
  let%lwt () =
    Lwt_list.iter_s
      (fun (status, error) ->
        check
          (Printf.sprintf "no spaces: %s" error)
          (xrpc_error ~status error) "no spaces" )
      [ (`Not_Found, "XRPCNotSupported")
      ; (`Not_Implemented, "MethodNotImplemented")
      ; (`Bad_Request, "InvalidRequest")
      ; (`Bad_Request, "MethodNotImplemented") ]
  in
  let%lwt () =
    check "not found at all" (fun _ -> Dream.empty `Not_Found) "no spaces"
  in
  let%lwt () = check "none" (respond_json (page [])) "" in
  let%lwt () = check "an empty cursor" (respond_json (page ~cursor:"" [])) "" in
  let%lwt () =
    check "it's down"
      (fun _ -> Dream.empty `Service_Unavailable)
      "Your current PDS answered with an error (503)."
  in
  let%lwt () =
    check "signed out"
      (xrpc_error ~status:`Unauthorized "AuthMissing")
      Remote_spaces.signed_out
  in
  let%lwt () =
    check "too many requests"
      (xrpc_error ~status:`Too_Many_Requests "RateLimitExceeded")
      "wait"
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun body -> check body (respond body) not_understood)
      [ "{}"
      ; "[]"
      ; "nothing"
      ; {|{"spaces":[1]}|}
      ; {|{"spaces":[{"space":1}]}|}
      ; {|{"spaces":[],"cursor":1}|} ]
  in
  (* the same page again and again, or always a new one with nothing in it *)
  let count = ref 0 in
  let endless f _ =
    incr count ;
    respond_json (f !count) ()
  in
  let%lwt () =
    check "the same cursor"
      (endless (fun _ -> page ~cursor:"a" [space lobby]))
      not_understood
  in
  let%lwt () =
    check "always another cursor"
      (endless (fun n -> page ~cursor:(string_of_int n) [space lobby]))
      not_understood
  in
  Alcotest.check bool "gives up soon" true (!count < 20) ;
  (* one page can fail *)
  let%lwt () =
    check "not the first page"
      (fun req ->
        if query "cursor" req = "" then
          respond_json (page ~cursor:"a" [space lobby]) req
        else xrpc_error "InvalidRequest" req )
      "Your current PDS says: \"no\""
  in
  let before = !Remote_spaces.max_spaces in
  Remote_spaces.max_spaces := 5 ;
  let%lwt () =
    Lwt.finalize
      (fun () ->
        check "too many"
          (endless (fun n ->
               page ~cursor:(string_of_int n) [space (uri (string_of_int n))] )
          )
          "Your current PDS lists more than 5 spaces for your account, and \
           this PDS can't copy that many." )
      (fun () ->
        Remote_spaces.max_spaces := before ;
        Lwt.return_unit )
  in
  let%lwt () =
    check "one that's changing"
      (fun req ->
        if query "cursor" req = "" then
          respond_json
            (page ~cursor:"a"
               [space lobby ~fields:[("repoRev", `String (rev 1))]] )
            req
        else
          respond_json
            (page [space lobby ~fields:[("repoRev", `String (rev 2))]])
            req )
      (lobby ^ " " ^ rev 2 ^ "+ -")
  in
  check "strange ones"
    (respond_json
       (page
          [ space "x"
          ; space "b" ~fields:[("repoRev", `String "? - 1")]
          ; space "a b"
          ; space "" ] ) )
    (String.concat ", "
       [ " - -"
       ; "?" ^ Digestif.SHA256.(digest_string "a b" |> to_hex) ^ " - -"
       ; "b ?+ -"
       ; "x - -" ] )

(* accounts on other servers that aren't there *)
let describe_owner = Printf.sprintf "an account we couldn't verify (%s)"

(* like the last step does it *)
let sum_up state client db =
  let%lwt () = Spaces.expect_end state in
  Spaces.summarize state client db

(* what the person is told when they come back to the page after the move *)
let check_left ?(is_complete = false) db why expected =
  let%lwt (left : Spaces.left) = Spaces.describe_left ~did db in
  check
    (pair bool (list string))
    (why ^ ": for whoever comes back")
    (is_complete, expected)
    (left.is_complete, left.notices) ;
  Lwt.return_unit

let refuse_list ?status error name _ =
  if name = "listSpaces" then Some (xrpc_error ?status error) else None

(* it isn't known what there is, so it's the person who has to say how to go on *)
let test_unlisted db state client =
  put_there own (mine ()) ;
  (instead :=
     fun name _ ->
       if name = "listSpaces" then Some (xrpc_error ~message:"full" "Oops")
       else None ) ;
  let%lwt state = copy db state client "not listed" in
  check (option string) "reason" (Some "Your current PDS says: \"full\"")
    state.spaces.unlisted ;
  let%lwt problems = Spaces.describe_problems state db in
  check (option string) "on the page" state.spaces.unlisted problems.unlisted ;
  let%lwt accepted = Spaces.accept_problems state db >|= Result.get_ok in
  check bool "is written down" true accepted.unlisted_accepted ;
  let%lwt after =
    copy db {state with spaces= accepted} client "all copied" ~is_last:true
  in
  let%lwt {is_complete; notices; _} = sum_up after client db in
  check bool "something can be missing" false is_complete ;
  check (list string) "notices"
    [ "We couldn't find out if your account has spaces on your old PDS. Spaces \
       are where some apps keep what you post for certain people instead of \
       everyone. If you've never used an app that uses spaces, nothing of \
       yours is in one. If your account has spaces, they aren't here." ]
    notices ;
  (* it works later *)
  (instead := fun _ _ -> None ) ;
  let%lwt state = copy db after client "all copied" ~is_last:true in
  check bool "known now" false state.spaces.unlisted_accepted ;
  check_records own (posts 3)

(* the ones that failed before the move was started again aren't here, even if nothing says
   that they've failed *)
let test_unlisted_again db state client =
  let half = uri "half" in
  put_there own (mine ()) ;
  put_there half (mine ()) ;
  put_there diary (mine ()) ;
  put_there lobby (theirs ()) ;
  let refuse name space =
    if space = diary || space = lobby || (space = half && name = "getRepo") then
      Some (xrpc_error ~status:`Bad_Gateway "Oops")
    else None
  in
  let lounges =
    ["com.example.forum/diary"; "com.example.forum/half"]
    @ ["com.example.forum/lobby, owned by " ^ describe_owner forum]
  in
  let start_over ~retries (state : State.t) =
    instead := refuse ;
    let%lwt state =
      copy db {state with spaces= State.no_spaces} client "some failed"
    in
    check (pair int int) "before" (1, 4)
      (state.spaces.copied, state.spaces.total) ;
    (* that isn't the reason for what's known already *)
    instead := refuse_list "Oops" ;
    let%lwt state = copy db (retry state) client "not listed" in
    let%lwt () =
      check_problem state lobby
        (Some "Your current PDS answered with an error (502).")
    in
    let%lwt () = Spaces.start_over ~did ~old_pds:state.old_pds db in
    instead := refuse_list "Oops" ;
    let%lwt state =
      copy db {state with spaces= State.no_spaces} client "not listed"
    in
    check (pair int int) "after" (1, 4) (state.spaces.copied, state.spaces.total) ;
    let%lwt problems = Spaces.describe_problems state db in
    check (pair int int) "on the page" (3, 4) (problems.failed, problems.total) ;
    check
      (list (pair string (list string)))
      "which ones"
      [("Not copied yet.", lounges)]
      (List.map
         (fun ({reason; names; _} : Page.space_group) -> (reason, names))
         problems.groups ) ;
    if retries then copy db (retry state) client "not listed"
    else Lwt.return state
  in
  let%lwt state = start_over state ~retries:false in
  let%lwt state = start_over state ~retries:true in
  let%lwt spaces = Spaces.accept_problems state db >|= Result.get_ok in
  let%lwt state =
    copy db {state with spaces} client "all copied" ~is_last:true
  in
  let%lwt {is_complete; notices; last_changes; _} = sum_up state client db in
  check bool "isn't complete" false is_complete ;
  check bool "is known already" true (last_changes = Up_to_date) ;
  let left =
    "3 spaces couldn't be copied completely from your old PDS: "
    ^ String.concat "; " lounges ^ "."
  in
  let unlisted =
    "We couldn't find out if your old PDS has something new in your spaces \
     that isn't here."
  in
  check (list string) "notices"
    ["1 of your 3 spaces has been copied here too."; left; unlisted]
    notices ;
  let%lwt () = Spaces.forget_finished ~did in
  let%lwt () = check_left db "which ones" [left] in
  let%lwt known = list_known state in
  check int "only those" 3 (List.length known) ;
  (* they're only taken for copied once they are *)
  let%lwt () = Spaces.start_over ~did ~old_pds:state.old_pds db in
  (instead := fun _ _ -> None) ;
  let%lwt state =
    copy db {state with spaces= State.no_spaces} client "all copied"
  in
  let start_unlisted (state : State.t) why expected =
    let%lwt () = Spaces.start_over ~did ~old_pds:state.old_pds db in
    instead := refuse_list "Oops" ;
    let%lwt state =
      copy db {state with spaces= State.no_spaces} client "not listed"
    in
    let%lwt problems = Spaces.describe_problems state db in
    check (pair int int) why (expected, 4) (problems.failed, problems.total) ;
    Lwt.return state
  in
  let%lwt state = start_unlisted state "all are here" 0 in
  (* they're listed again, but there wasn't time to look at them *)
  let%lwt () = Lwt_unix.sleep 0.002 in
  (instead :=
     fun name _ ->
       if name = "listSpaces" then None
       else Some (fun _ -> Dream.empty `Too_Many_Requests) ) ;
  let%lwt state = copy db (retry state) client "unfinished" in
  let%lwt state = start_unlisted state "nothing has changed" 0 in
  (* something new arrives while they're copied *)
  (instead :=
     fun name space ->
       if name = "getRepo" && space = lobby then
         put_there lobby (theirs ~records:(posts 5) ~at:5 ()) ;
       None ) ;
  put_there lobby (theirs ~records:(posts 4) ~at:4 ()) ;
  let%lwt state = copy db (retry state) client "all copied" in
  let%lwt () = check_records lobby (posts 5) in
  let%lwt state = start_unlisted state "more than was listed" 0 in
  (* it can have other members by now *)
  (instead :=
     fun name space ->
       if name = "exportSpaceMeta" && space = own then
         Some (xrpc_error "InvalidRequest")
       else None ) ;
  let%lwt state = copy db (retry state) client "some failed" in
  let%lwt state = start_unlisted state "one that can't be compared" 1 in
  (instead := fun _ _ -> None) ;
  let%lwt state = copy db (retry state) client "all copied" in
  let%lwt state = start_unlisted state "all are here again" 0 in
  (* until another tool brings something else here *)
  let%lwt () = import_here db lobby ~records:(posts 1) in
  let%lwt state = copy db (retry state) client "not listed" in
  let%lwt problems = Spaces.describe_problems state db in
  check int "not that one" 1 problems.failed ;
  Lwt.return_unit

(* a server that says it doesn't have spaces, after it had some *)
let test_not_there_anymore db state client =
  put_there own (mine ()) ;
  let%lwt state = copy db state client "all copied" in
  (instead := fun _ _ -> Some (fun _ -> Dream.empty `Not_Found)) ;
  let%lwt state = copy db state client "not listed" ~is_last:true in
  check (option string) "reason"
    (Some "Your current PDS now says that it doesn't have spaces.")
    state.spaces.unlisted ;
  check_records own (posts 3)

(* going on without some *)

let test_accept db state client =
  let bad = ref [lobby] in
  put_there own (mine ()) ;
  put_there lobby (theirs ()) ;
  put_there lounge (theirs ()) ;
  (instead :=
     fun name space ->
       if name = "getRepo" && List.mem space !bad then
         Some (xrpc_error "InvalidRequest")
       else None ) ;
  let%lwt state = copy db state client "some failed" in
  check (pair int int) "progress" (2, 3)
    (state.spaces.copied, state.spaces.total) ;
  let reason = "Your current PDS says: \"no\"" in
  let%lwt problems = Spaces.describe_problems state db in
  check (pair int int) "on the page" (1, 3) (problems.failed, problems.total) ;
  check
    (list (pair string (list string)))
    "groups"
    [(reason, ["com.example.forum/lobby, owned by " ^ describe_owner forum])]
    (List.map
       (fun ({reason; names; _} : Page.space_group) -> (reason, names))
       problems.groups ) ;
  (* another browser has found out that there's one more, which this person wasn't told *)
  bad := [lobby; lounge] ;
  put_there lounge (theirs ~at:3 ()) ;
  let%lwt other = copy db (retry state) client "some failed" in
  let%lwt accepted = Spaces.accept_problems state db in
  let again = Result.get_error accepted in
  check (pair int int) "has to look again" (1, 3) (again.copied, again.total) ;
  check bool "stops there" true (again.step = Blocked) ;
  let%lwt accepted =
    Spaces.accept_problems
      {state with spaces= {state.spaces with step= Copying {since= 0}}}
      db
  in
  check bool "also if it was still copying" true
    ((Result.get_error accepted).step = Blocked) ;
  check bool "the same as there" true (again.copied = other.spaces.copied) ;
  let%lwt accepted =
    Spaces.accept_problems {state with spaces= again} db >|= Result.get_ok
  in
  let state = {state with spaces= accepted} in
  check bool "goes on" true (accepted.step = Copied) ;
  (* it's still tried once more in the end *)
  bad := [lobby] ;
  requests := [] ;
  let%lwt state = copy db state client "all copied" ~is_last:true in
  check_asked "both"
    [("exportSpaceMeta", own); ("getRepo", lobby); ("getRepo", lounge)] ;
  let%lwt () = check_problem state lobby (Some reason) in
  let%lwt () = check_problem state lounge None in
  let%lwt {is_complete; notices; _} = sum_up state client db in
  check bool "isn't complete" false is_complete ;
  let left =
    "1 space couldn't be copied completely from your old PDS: \
     com.example.forum/lobby, owned by " ^ describe_owner forum ^ "."
  in
  check (list string) "notices"
    [ "Your space has been copied here too, and so has what you posted in 1 of \
       2 spaces owned by others."
    ; left ]
    notices ;
  (* for whoever comes back to the page later *)
  let%lwt () = Spaces.forget_finished ~did in
  let%lwt () = check_left db "still known" [left] in
  let%lwt known = list_known state in
  check int "only that one" 1 (List.length known) ;
  (* another move starts from the beginning *)
  let%lwt () = Spaces.start_over ~did ~old_pds:state.old_pds db in
  let%lwt () = check_left db "forgotten" [] ~is_complete:true in
  let%lwt _ =
    copy db {state with spaces= State.no_spaces} client "some failed"
  in
  Lwt.return_unit

(* the old PDS stops sending *)
let test_too_many_requests db state client =
  put_there own (mine ()) ;
  put_there lobby (theirs ()) ;
  (instead :=
     fun name space ->
       if name = "getRepo" && space = lobby then
         Some
           (fun _ ->
             Dream.respond ~status:`Too_Many_Requests
               ~headers:[("Retry-After", "100")]
               "" )
       else None ) ;
  let now = Util.Time.now_s () in
  let%lwt state = copy db state client "unfinished" in
  check bool "waits" true
    (state.spaces.wait_until >= now + 99 && state.spaces.wait_until < now + 110) ;
  let%lwt () = check_problem state lobby None in
  (* some of it can still have got somewhere, but not after that *)
  let%lwt state = copy db state client "unfinished" in
  let%lwt state =
    if state.spaces.stalled = 2 then Lwt.return state
    else copy db state client "unfinished"
  in
  check int "stalled" 2 state.spaces.stalled ;
  let%lwt state = copy db state client "some failed" in
  let%lwt () = check_problem state lobby (Some Spaces.too_many_requests) in
  check int "doesn't wait anymore" 0 state.spaces.wait_until ;
  (* once the person has gone on without it, nobody waits for it *)
  let%lwt spaces = Spaces.accept_problems state db >|= Result.get_ok in
  let%lwt _ = copy db {state with spaces} client "all copied" ~is_last:true in
  Lwt.return_unit

(* the list can be what doesn't arrive, also after everything was copied *)
let test_too_many_lists db state client =
  put_there own (mine ()) ;
  let%lwt state = copy db state client "all copied" in
  (instead :=
     fun name _ ->
       if name = "listSpaces" then Some (fun _ -> Dream.empty `Too_Many_Requests)
       else None ) ;
  let%lwt state = copy db state client "unfinished" ~is_last:true in
  check bool "starts with the list" true (state.spaces.step = To_list) ;
  check bool "waits" true (state.spaces.wait_until > Util.Time.now_s ()) ;
  let%lwt state = copy db state client "unfinished" in
  let%lwt state = copy db state client "not listed" in
  check bool "stops" true
    ( state.spaces.step = Blocked
    && state.spaces.wait_until = 0
    && state.spaces.unlisted = Some Spaces.too_many_requests ) ;
  Lwt.return_unit

(* going on without waiting *)
let test_no_patience db state client =
  put_there own (mine ()) ;
  put_there lobby (theirs ()) ;
  let refuse_all _ = Dream.empty `Too_Many_Requests in
  (instead := fun name _ -> if name = "getRepo" then Some refuse_all else None) ;
  let%lwt state = copy db state client "unfinished" in
  let%lwt spaces = Spaces.accept_problems state db >|= Result.get_ok in
  let state = {state with spaces} in
  let%lwt () = check_problem state lobby (Some Spaces.too_many_requests) in
  let%lwt () = check_problem state own (Some Spaces.too_many_requests) in
  let%lwt state = copy db state client "all copied" ~is_last:true in
  (* and from the start, when this browser hasn't heard of any yet *)
  let%lwt () = Spaces.start_over ~did ~old_pds:state.old_pds db in
  (instead :=
     fun name _ -> if name = "listSpaces" then Some refuse_all else None ) ;
  let%lwt state =
    copy db {state with spaces= State.no_spaces} client "unfinished"
  in
  let%lwt spaces = Spaces.accept_problems state db >|= Result.get_ok in
  check bool "goes on" true (spaces.step = Copied && spaces.unlisted_accepted) ;
  let%lwt () = check_problem state lobby (Some "Not copied yet.") in
  check_problem state own (Some "Not copied yet.")

(* this server's clock is set back in the middle of a move *)
let test_clock db state client =
  put_there own (mine ()) ;
  put_there lobby (theirs ()) ;
  let%lwt state = copy db state client "all copied" in
  let%lwt () =
    execute "UPDATE moving_space SET checked_at = checked_at + 3600000"
  in
  put_there lobby (theirs ~records:(posts 4) ~at:3 ()) ;
  let%lwt _ = copy db state client "all copied" ~is_last:true in
  check_records lobby (posts 4)

let test_no_time db state client =
  List.iter
    (fun n -> put_there (uri (string_of_int n)) (mine ()))
    (List.init 10 Fun.id) ;
  let limits = [Spaces.max_duration; Spaces.max_last_duration] in
  let before = List.map ( ! ) limits in
  let set values = List.iter2 ( := ) limits values in
  Lwt.finalize
    (fun () ->
      set [0.; 0.] ;
      let%lwt state = copy db state client "unfinished" ~has_changed:false in
      check (pair int int) "progress" (0, 10)
        (state.spaces.copied, state.spaces.total) ;
      let%lwt state = copy db state client "unfinished" in
      let%lwt state = copy db state client "some failed" in
      let%lwt problem = problem_of state (uri "7") in
      check (option string) "reason"
        (Some "Your current PDS took too long to answer.") problem ;
      set before ;
      let%lwt state = copy db (retry state) client "all copied" in
      (* those that are the same as shortly before can be left out if there's no time *)
      set [0.; 0.] ;
      let%lwt state =
        copy db state client "all copied" ~is_last:true ~has_changed:false
      in
      let check_needed (n, content) =
        let before = Hashtbl.find there (uri n) in
        put_there (uri n) content ;
        let%lwt _ = copy db state client "unfinished" ~is_last:true in
        put_there (uri n) before ;
        Lwt.return_unit
      in
      let later = {(mine ()) with space_rev= rev 7} in
      let%lwt () =
        Lwt_list.iter_s check_needed
          [("3", mine ~records:(posts 5) ~at:7 ()); ("5", later)]
      in
      (* unless that was here already, because it's from after the list *)
      put_there (uri "5") later ;
      set before ;
      let%lwt state = copy db state client "all copied" ~has_changed:false in
      set [0.; 0.] ;
      let%lwt _ = copy db state client "all copied" ~is_last:true in
      Lwt.return_unit )
    (fun () -> set before ; Lwt.return_unit)

(* the account can be used here in the meantime, or its move finished from another browser *)

let activate db =
  Api.Server.ActivateAccount.activate_if ~is_confirmed:true ~did db
    ~prepare:Lwt.return_ok
  >|= Result.get_ok

let expect_not_unfinished f =
  match%lwt f () with
  | _ ->
      fail "went on"
  | exception Remote_spaces.Not_unfinished ->
      Lwt.return_unit

let test_finished_meanwhile db state client =
  put_there lobby (theirs ()) ;
  let during f =
    instead :=
      fun name uri ->
        if name = "getRepo" then
          Some
            (fun req ->
              let%lwt () = f () in
              let%lwt archive = archive_there name uri in
              send_archive (Option.get archive) req )
        else None
  in
  during (fun () -> activate db) ;
  let run ?(is_last = false) state () =
    Spaces.copy ~address:"" ~is_last state client db
  in
  let%lwt () = expect_not_unfinished (run state) in
  let%lwt repo = get_state lobby in
  check bool "nothing is saved" true (repo = None) ;
  (instead := fun _ _ -> None) ;
  requests := [] ;
  let%lwt () = expect_not_unfinished (run state ~is_last:true) in
  check int "nothing is asked" 0 (List.length !requests) ;
  let%lwt () =
    expect_not_unfinished (fun () ->
        Spaces.choose_copies state client db [(lobby, `Here)] )
  in
  (* it was used here, and then deactivated again *)
  let%lwt () = Lwt_unix.sleep 0.002 in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = expect_not_unfinished (run state) in
  let%lwt state = new_state db in
  let%lwt state = copy db state client "all copied" in
  let%lwt () = check_records lobby (posts 3) in
  (* it's finished while this waits until it can save something *)
  put_there lobby (theirs ~records:(posts 4) ~at:4 ()) ;
  let%lwt store = User_store.connect did in
  during (fun () ->
      let is_held, hold = Lwt.wait () in
      Lwt.async (fun () ->
          Store.transact store (fun _ ->
              Lwt.wakeup_later hold () ;
              let%lwt () = Lwt_unix.sleep 0.5 in
              Data_store.activate_actor did db ) ) ;
      is_held ) ;
  let%lwt () = expect_not_unfinished (run state ~is_last:true) in
  let%lwt () = check_records lobby (posts 3) in
  (* the person isn't told anything by this one after that *)
  (instead := fun _ _ -> None) ;
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt state = new_state db in
  let%lwt state = copy db state client "all copied" in
  put_there own (mine ()) ;
  put_there lobby (theirs ~records:(posts 5) ~at:5 ()) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun answer ->
        (instead :=
           fun name _ ->
             if name = "listSpaces" then None
             else
               Some
                 (fun req ->
                   let%lwt () = Data_store.activate_actor did db in
                   answer req ) ) ;
        let%lwt () = expect_not_unfinished (run state ~is_last:true) in
        let%lwt left = Spaces.describe_left ~did db in
        check (list string) "no problems" [] left.notices ;
        Data_store.Queries.deactivate_actor ~did
          ~deactivated_at:(Option.get state.deactivated_at)
        |> Util.Sqlite.use_pool db )
      [xrpc_error "InvalidRequest"; xrpc_error ~status:`Bad_Gateway "Oops"]
  in
  let%lwt () = Data_store.activate_actor did db in
  let state =
    {state with spaces= {state.spaces with step= Copying {since= max_int}}}
  in
  let%lwt () =
    expect_not_unfinished (fun () -> Spaces.accept_problems state db)
  in
  (* that isn't taken for something that's wrong with an archive *)
  (instead := fun _ _ -> None) ;
  let%lwt () =
    expect_not_unfinished (fun () ->
        Remote_spaces.fetch_archive client ~nsid:"com.atproto.space.getRepo"
          ~params:[("space", lobby); ("repo", did)]
          (fun _ -> Lwt.fail Remote_spaces.Not_unfinished) )
  in
  (* a move that's over isn't started over, or the person isn't told what's missing *)
  let%lwt () = execute "UPDATE moving_space SET problem = 'x'" in
  let%lwt () = Spaces.start_over ~did ~old_pds:state.old_pds db in
  let%lwt left = Spaces.describe_left ~did db in
  check int "is still told" 1 (List.length left.notices) ;
  Lwt.return_unit

(* the account is only known to be deactivated since another time when somebody else than
   its owner could have been signed in here *)
let test_renewed db state client =
  put_there own (mine ()) ;
  put_there lobby (theirs ()) ;
  let%lwt state = copy db state client "all copied" in
  requests := [] ;
  let start_over ?renewed (state : State.t) =
    let%lwt () = Spaces.start_over ?renewed ~did ~old_pds:state.old_pds db in
    copy db {state with spaces= State.no_spaces} client "all copied"
  in
  let%lwt () = Lwt_unix.sleep 0.002 in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt renewed = new_state db in
  let before = Option.get state.deactivated_at
  and now = Option.get renewed.deactivated_at in
  let%lwt state = start_over renewed ~renewed:{before; now} in
  check_asked "only what doesn't show in the list" [("exportSpaceMeta", own)] ;
  (* it can have been used in between *)
  let%lwt () = Lwt_unix.sleep 0.002 in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt used = new_state db in
  let%lwt _ =
    start_over used
      ~renewed:{before= now + 1; now= Option.get used.deactivated_at}
  in
  check_asked "everything"
    [("exportSpaceMeta", own); ("getRepo", own); ("getRepo", lobby)] ;
  ignore state ;
  Lwt.return_unit

(* a browser that was stopped at something can go on once another one has solved it *)
let test_solved_elsewhere db state client =
  put_there own (mine ()) ;
  put_there lobby (theirs ()) ;
  let refuse name space =
    if name = "getRepo" && space = lobby then Some (xrpc_error "InvalidRequest")
    else None
  in
  instead := refuse ;
  let%lwt state = copy db state client "some failed" in
  let check_blocked why expected (state : State.t) =
    let%lwt found = Spaces.is_blocked state in
    check bool why expected found ;
    Lwt.return_unit
  in
  let%lwt () = check_blocked "stopped" true state in
  (instead := fun _ _ -> None) ;
  let%lwt _ = copy db (retry state) client "all copied" in
  let%lwt () = check_blocked "solved" false state in
  let%lwt () =
    check_blocked "doesn't know the list" true
      {state with spaces= {state.spaces with unlisted= Some "x"}}
  in
  let%lwt () = import_here db lounge in
  put_there lounge (theirs ~records:(posts 1) ()) ;
  let%lwt _ = copy db (retry state) client "some failed" in
  check_blocked "has to choose" true state

(* two browsers that continue the same move *)
let test_at_once db state client =
  put_there own (mine ()) ;
  put_there lobby (theirs ()) ;
  let run () = copy db state client "all copied" in
  let%lwt _ = Lwt.both (run ()) (run ()) in
  check_asked "each repo once"
    [ ("exportSpaceMeta", own)
    ; ("exportSpaceMeta", own)
    ; ("getRepo", own)
    ; ("getRepo", lobby) ] ;
  (* signing in here again changes the account, but not the move *)
  let%lwt () = Data_store.end_sessions ~did db in
  put_there own (mine ~records:(posts 4) ~at:4 ()) ;
  let%lwt _ = copy db state client "all copied" in
  check_records own (posts 4)

(* somebody else can write to a space whose owner is moving. the old PDS doesn't have to
   hear of that if the identity points here already *)
let test_new_writer db state client =
  put_there own (mine ~policy:public_policy ()) ;
  let%lwt state = copy db state client "all copied" in
  let%lwt () = Lwt_unix.sleep 0.002 in
  let receive repo =
    let%lwt store = User_store.connect did in
    Store.transact store (fun tx ->
        Store.put_writer tx (parsed own) ~did:repo ~rev:(rev 9) ~data:some_data )
  in
  let%lwt _ = receive "did:web:new.invalid" in
  let%lwt state = copy db state client "all copied" ~has_changed:false in
  put_there own
    (mine ~policy:public_policy
       ~writers:[(other_did, rev 8, rev 8)]
       ~records:(posts 4) ~at:10 () ) ;
  let%lwt _ = copy db state client "all copied" ~is_last:true in
  let%lwt writers =
    read_store (fun conn -> Store.list_writers conn (parsed own) ~limit:10)
    >|= List.filter_map (fun ({did= writer; state; _} : Store.writer) ->
        if writer = did || state = Removed then None else Some writer )
  in
  check (list string) "both are known"
    (List.sort compare ["did:web:new.invalid"; other_did])
    (List.sort compare writers) ;
  Lwt.return_unit

(* copies from an earlier stay *)

let undecided state =
  list_known state
  >|= List.filter_map (fun ({listed; older_copy; _} : Moving.t) ->
      match older_copy with
      | Some {here; there; choice= None} ->
          Some
            ( listed.uri
            , Printf.sprintf "%d+%d/%d+%d" here.records here.members
                there.records there.members )
      | _ ->
          None )

let check_undecided why state expected =
  let%lwt found = undecided state in
  check
    (list (pair string string))
    why
    (List.sort compare expected)
    (List.sort compare found) ;
  Lwt.return_unit

let people n =
  List.init n (fun i -> (Printf.sprintf "did:web:%04d.invalid" i, true, false))

(* when the person is asked *)
let test_when_to_ask db state client =
  let name n = uri (string_of_int n) in
  let foreign n = uri ~authority:other_did (string_of_int n) in
  let writer = Printf.sprintf "did:web:writer%d.invalid" in
  let cases =
    [ (* records and members here, the same there, and whether to ask *)
      (0, (10, 0), (5, 0), false)
    ; (1, (10, 0), (4, 0), true)
    ; (2, (1, 0), (0, 0), true)
    ; (3, (0, 0), (0, 0), false)
    ; (4, (0, 0), (9, 9), false)
    ; (5, (3, 9), (3, 4), true)
    ; (6, (3, 8), (3, 4), false)
    ; (7, (9, 0), (3, 90), true)
    ; (8, (0, 3), (90, 1), true) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (n, (records, members), (records_there, members_there), _) ->
        put_there (name n)
          (mine ~members:(people members_there)
             ~writers:(List.init 9 (fun i -> (writer i, rev 0, rev i)))
             ~records:(posts records_there) () ) ;
        put_there (foreign n) (theirs ~records:(posts records_there) ()) ;
        let%lwt () =
          import_here db (name n) ~policy:list_policy ~members:(people members)
            ~records:(posts records)
        in
        import_here db (foreign n) ~records:(posts records) )
      cases
  in
  (* the same records as here, but it doesn't say so *)
  let hidden = uri "hidden" in
  let%lwt () = import_here db hidden ~policy:list_policy in
  put_there hidden (mine ~records:(posts 10) ()) ;
  (* what a server puts there itself doesn't count *)
  let public = uri "public" in
  let%lwt () = import_here db public ~policy:public_policy in
  put_there public
    (mine ~policy:public_policy
       ~records:
         ( List.init 9 (fun i ->
               ( Printf.sprintf "%s/%d" Space.Policy.member_collection i
               , note (string_of_int i) ) )
         @ posts 4 )
       () ) ;
  (* a space that the account has nothing in anymore *)
  let%lwt () = import_here db lobby in
  put_there lobby (content ()) ;
  let%lwt () = import_here db diary ~policy:personal in
  put_there diary (content ~policy:personal ()) ;
  let before = !instead in
  let%lwt state = copy db state client "some failed" in
  instead := before ;
  let expected =
    List.concat_map
      (fun (n, (r, m), (r', m'), asks) ->
        (if asks then [(name n, Printf.sprintf "%d+%d/%d+%d" r m r' m')] else [])
        @
        if r' * 2 < r then [(foreign n, Printf.sprintf "%d+0/%d+0" r r')]
        else [] )
      cases
    @ [(diary, "10+0/0+0"); (public, "10+0/4+0")]
  in
  let%lwt () = check_undecided "these" state expected in
  check int "progress"
    ((List.length cases * 2) + 4 - List.length expected)
    state.spaces.copied ;
  (* nothing of those has changed *)
  let%lwt () = check_records (name 1) (posts 10) in
  let%lwt members = count_members (name 5) in
  check int "members" 9 members ;
  let%lwt () = check_records lobby (posts 10) in
  (* and those can't be left out *)
  let%lwt accepted = Spaces.accept_problems state db in
  check bool "has to choose" true (Result.is_error accepted) ;
  let%lwt described = Spaces.describe_older_copies state db >|= Option.get in
  check (pair int int) "on the page"
    (min 10 (List.length expected), max 0 (List.length expected - 10))
    (List.length described.copies, described.more) ;
  Lwt.return_unit

(* a rev that's newer than any from here. clocks can differ a little *)
let soon = (Util.Time.hour + Util.Time.minute) * 1000

let test_choose db state client =
  let%lwt () = import_here db own ~policy:public_policy ~members:(people 5) in
  let%lwt () = import_here db diary ~policy:personal in
  let%lwt () = import_here db lobby in
  let%lwt () = import_here db lounge in
  let without_repo = uri "empty" in
  let%lwt () = import_here db without_repo ~policy:list_policy in
  (* something was written here since *)
  let list_ops space =
    read_store (fun conn -> Store.list_ops conn (parsed space) ~limit:10)
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun space ->
        let write change =
          let%lwt store = User_store.connect did in
          Store.transact store (fun tx ->
              Store.apply_writes tx (parsed space) [change] )
        in
        let collection = "com.example.post" and rkey = "new" in
        let value = String_map.of_list [("$type", `String collection)] in
        let%lwt _ = write (Create {collection; rkey; value}) in
        let%lwt _ = write (Delete {collection; rkey}) in
        let%lwt ops = list_ops space in
        check bool "there are changes" true (ops <> []) ;
        Lwt.return_unit )
      [own; lobby]
  in
  let writers = List.map (fun (did, _, _) -> did) (people 600) in
  let%lwt () =
    let%lwt store = User_store.connect did in
    Store.transact store (fun tx ->
        let%lwt () =
          Lwt_list.iter_s
            (fun did ->
              Store.put_writer tx (parsed own) ~did ~rev:(rev 1) ~data:some_data )
            writers
        in
        Store.remove_writers tx (parsed own) [List.hd writers] )
  in
  put_there own (mine ~records:(posts 1) ~at:soon ()) ;
  put_there diary (mine ~policy:personal ~records:(posts 1) ()) ;
  put_there lobby (theirs ~records:(posts 1) ~at:soon ()) ;
  put_there lounge (theirs ~records:(posts 1) ()) ;
  put_there without_repo (content ~policy:list_policy ()) ;
  let%lwt state = copy db state client "some failed" in
  check bool "blocked" true (state.spaces.step = Blocked) ;
  let%lwt found = undecided state in
  check int "all of them" 5 (List.length found) ;
  let choose choices = Spaces.choose_copies state client db choices in
  let%lwt () = Lwt_unix.sleep 0.002 in
  let%lwt is_done = choose [(own, `Here); (lobby, `Here); ("x", `Here)] in
  check bool "some are left" false is_done ;
  let%lwt () =
    check_undecided "these" state
      [(diary, "10+0/1+0"); (lounge, "10+0/1+0"); (without_repo, "10+0/0+0")]
  in
  (* what was chosen can't be changed by an old form *)
  let%lwt is_done =
    choose
      (List.map
         (fun uri -> (uri, `There))
         [own; lobby; diary; lounge; without_repo] )
  in
  check bool "none is left" true is_done ;
  let%lwt is_done = choose [] in
  check bool "still none" true is_done ;
  (* as long as they aren't here, that's a problem, whatever happens now *)
  let%lwt () = check_problem state diary (Some "Not copied yet.") in
  let%lwt () = check_problem state own None in
  let%lwt () = check_records diary (posts 10) in
  requests := [] ;
  let%lwt state = copy db (retry state) client "all copied" in
  check_asked "only the others"
    [ ("exportSpaceMeta", diary)
    ; ("getRepo", diary)
    ; ("getRepo", lounge)
    ; ("exportSpaceMeta", without_repo)
    ; ("getRepo", without_repo) ] ;
  let check_all why =
    let%lwt () = check_records ~why own (posts 10) in
    let%lwt members = count_members own in
    check int (why ^ " members") 5 members ;
    let%lwt () = check_records ~why lobby (posts 10) in
    let%lwt () = check_records ~why diary (posts 1) in
    let%lwt () = check_records ~why without_repo [] in
    check_records ~why lounge (posts 1)
  in
  let%lwt () = check_all "after choosing" in
  (* someone who knows the copies on the old PDS has to notice *)
  let check_newer space =
    let%lwt here = get_rev space in
    check bool "newer than there" true (here > (Hashtbl.find there space).rev) ;
    let%lwt ops = list_ops space in
    check int "they can't go on from what they know" 0 (List.length ops) ;
    Lwt.return_unit
  in
  let%lwt () = check_newer own in
  let%lwt () = check_newer lobby in
  let check_writers () =
    let%lwt newer =
      read_store (fun conn ->
          Store.list_writers conn (parsed own) ~limit:1000
            ~cursor:(Hashtbl.find there own).space_rev )
    in
    check (list string) "apps ask for all of the writers again"
      (List.sort compare (did :: writers))
      (List.sort compare
         (List.map (fun ({did; _} : Store.writer) -> did) newer) ) ;
    check int "one of them was removed" 1
      (List.length
         (List.filter
            (fun ({state; _} : Store.writer) -> state = Removed)
            newer ) ) ;
    Lwt.return_unit
  in
  let%lwt () = check_writers () in
  (* it's still like that when something changes there *)
  let%lwt () = Lwt_unix.sleep 0.002 in
  put_there own (mine ~records:(posts 2) ~at:(soon + 20) ()) ;
  put_there lobby (theirs ~records:[] ~at:(soon + 20) ()) ;
  let%lwt state = copy db state client "all copied" ~is_last:true in
  let%lwt () = check_all "in the end" in
  let%lwt () = check_writers () in
  (* also if only something else than the repo has changed *)
  put_there own {(Hashtbl.find there own) with space_rev= rev (soon + 1_000_000)} ;
  let%lwt state = copy db state client "all copied" ~is_last:true in
  let%lwt () = check_writers () in
  let%lwt before = get_rev own in
  let%lwt state = copy db state client "all copied" ~is_last:true in
  let%lwt after = get_rev own in
  check string "only once" before after ;
  let%lwt () = check_newer own in
  let%lwt () = check_newer lobby in
  (* or when it's deleted there *)
  Hashtbl.remove there own ;
  Hashtbl.remove there lobby ;
  deleted := [own] ;
  let%lwt state = copy db state client "all copied" ~is_last:true in
  let%lwt () = check_all "deleted there" in
  let%lwt {notices; _} = sum_up state client db in
  check (list string) "notices"
    [ "2 of your 3 spaces have been copied here too, and so has what you \
       posted in 1 of 2 spaces owned by others. You chose the older copy on \
       this PDS for 2 spaces." ]
    notices ;
  (* another move asks again *)
  put_there own (mine ~records:(posts 1) ~at:21 ()) ;
  let%lwt () = Spaces.start_over ~did ~old_pds:state.old_pds db in
  let%lwt state =
    copy db {state with spaces= State.no_spaces} client "some failed"
  in
  check_undecided "that one" state [(own, "10+5/1+0")]

(* the old PDS has changed before the person has answered *)
let test_question_gone db state client =
  let%lwt () = import_here db lobby in
  let%lwt () = import_here db lounge in
  put_there lobby (theirs ~records:(posts 1) ()) ;
  put_there lounge (theirs ~records:(posts 1) ()) ;
  let%lwt state = copy db state client "some failed" in
  let%lwt () =
    check_undecided "both" state [(lobby, "10+0/1+0"); (lounge, "10+0/1+0")]
  in
  (* only the person knows if that's enough *)
  put_there lobby (theirs ~records:(posts 9) ~at:4 ()) ;
  let refuse_lounge name space =
    if name = "getRepo" && space = lounge then
      Some (xrpc_error "InvalidRequest")
    else None
  in
  instead := refuse_lounge ;
  let%lwt state = copy db (retry state) client "some failed" in
  let%lwt () = check_undecided "one" state [(lobby, "10+0/9+0")] in
  let%lwt () = check_records lobby (posts 10) in
  let%lwt () =
    check_problem state lounge (Some "Your current PDS says: \"no\"")
  in
  (* there's nothing to choose anymore once they're the same *)
  put_there lobby (theirs ~records:(posts 10) ~at:5 ()) ;
  let%lwt state = copy db (retry state) client "some failed" in
  let%lwt () = check_undecided "none" state [] in
  let%lwt spaces = Spaces.accept_problems state db >|= Result.get_ok in
  let%lwt state =
    copy db {state with spaces} client "all copied" ~is_last:true
  in
  let%lwt () = check_records lounge (posts 10) in
  (* the other question has never been answered *)
  (instead := fun _ _ -> None) ;
  put_there lounge (theirs ~records:(posts 8) ~at:6 ()) ;
  let%lwt state = copy db (retry state) client "some failed" in
  let%lwt () = check_undecided "that one" state [(lounge, "10+0/8+0")] in
  let%lwt () = check_records lounge (posts 10) in
  (* it isn't taken for a copy either if the move is started again *)
  let start_unlisted why =
    let%lwt () = Spaces.start_over ~did ~old_pds:state.old_pds db in
    instead := refuse_list "Oops" ;
    let%lwt state =
      copy db {state with spaces= State.no_spaces} client "not listed"
    in
    let%lwt problems = Spaces.describe_problems state db in
    check (list string) why
      ["com.example.forum/lounge"]
      (List.concat_map
         (fun ({names; _} : Page.space_group) ->
           List.map (fun name -> List.hd (String.split_on_char ',' name)) names )
         problems.groups ) ;
    (instead := fun _ _ -> None) ;
    copy db (retry state) client "some failed"
  in
  let%lwt state = start_unlisted "undecided" in
  let%lwt () = check_undecided "still" state [(lounge, "10+0/8+0")] in
  let%lwt _ = Spaces.choose_copies state client db [(lounge, `Here)] in
  let%lwt state = start_unlisted "kept" in
  check_undecided "again" state [(lounge, "10+0/8+0")]

(* a move that's started again asks everything again that was about something which is still
   here, whatever apps have done on the old PDS since *)
let test_asked_again db state client =
  let import space = import_here db space in
  let%lwt () =
    Lwt_list.iter_s import [lobby; lounge; uri ~authority:other_did "a"]
  in
  let%lwt () = import_here db own ~policy:list_policy ~members:(people 9) in
  let%lwt () = import_here db diary ~policy:personal in
  let third = uri ~authority:other_did "a" in
  let foreign = [lobby; lounge; third] in
  let put_all ~at ?(members = 3) count =
    List.iter
      (fun uri -> put_there uri (theirs ~records:(posts count) ~at ()))
      foreign ;
    put_there own (mine ~members:(people members) ~records:(posts 10) ~at ()) ;
    put_there diary (mine ~policy:personal ~records:(posts count) ~at ())
  in
  put_all ~at:2 1 ;
  let%lwt state = copy db state client "some failed" in
  let%lwt () =
    check_undecided "all of them" state
      [ (lobby, "10+0/1+0")
      ; (lounge, "10+0/1+0")
      ; (third, "10+0/1+0")
      ; (own, "10+9/10+3")
      ; (diary, "10+0/1+0") ]
  in
  let%lwt _ =
    Spaces.choose_copies state client db
      [(lobby, `Here); (lounge, `There); (own, `Here); (diary, `There)]
  in
  let start_over () = Spaces.start_over ~did ~old_pds:state.old_pds db in
  let from_the_start (state : State.t) = {state with spaces= State.no_spaces} in
  (* [lounge] is copied before that, and [diary] isn't *)
  (instead :=
     fun _ space -> if space = diary then Some (xrpc_error "Oops") else None ) ;
  let%lwt state = copy db (retry state) client "some failed" in
  let%lwt () = check_records lounge (posts 1) in
  (instead := fun _ _ -> None) ;
  put_all ~at:3 8 ~members:8 ;
  let%lwt () = start_over () in
  let%lwt state = copy db (from_the_start state) client "some failed" in
  let expected =
    [ (lobby, "10+0/8+0")
    ; (third, "10+0/8+0")
    ; (own, "10+9/10+8")
    ; (diary, "10+0/8+0") ]
  in
  let%lwt () = check_undecided "what's still here" state expected in
  let%lwt () = check_records lounge (posts 8) in
  (* also if nobody has looked at them in between *)
  let%lwt () = start_over () in
  let%lwt () = start_over () in
  let%lwt state = copy db (from_the_start state) client "some failed" in
  let%lwt () = check_undecided "still the same" state expected in
  (* once they're replaced, there's nothing to ask *)
  let%lwt is_done =
    Spaces.choose_copies state client db
      (List.map (fun (uri, _) -> (uri, `There)) expected)
  in
  check bool "none is left" true is_done ;
  let%lwt state = copy db (retry state) client "all copied" in
  let%lwt () = start_over () in
  put_all ~at:4 1 ;
  let%lwt _ = copy db (from_the_start state) client "all copied" in
  let%lwt () =
    Lwt_list.iter_s
      (fun space -> check_records space (posts 1))
      (diary :: foreign)
  in
  (* what another tool brings here since then isn't what they were asked about *)
  let%lwt () = import_here db lobby ~records:(posts 3) in
  put_all ~at:5 2 ;
  let%lwt () = start_over () in
  let%lwt _ = copy db (from_the_start state) client "all copied" in
  check_records lobby (posts 2)

(* another tool imports something else in the middle of the move *)
let test_imported_meanwhile db state client =
  put_there own (mine ~members:(people 5) ()) ;
  put_there lobby (theirs ()) ;
  let%lwt state = copy db state client "all copied" in
  let%lwt () =
    import_here db own ~policy:list_policy ~members:(people 6)
      ~records:(posts 4)
  in
  let%lwt () = import_here db lobby ~records:(posts 5) in
  let%lwt _ = copy db state client "all copied" ~is_last:true in
  let%lwt members = count_members own in
  check int "members" 5 members ;
  let%lwt () = check_records own (posts 3) in
  check_records lobby (posts 3)

(* the copy that the person wants doesn't arrive. nobody may think that it did *)
let test_chosen_but_missing db state client =
  let%lwt () = import_here db lobby in
  let%lwt () = import_here db lounge in
  let%lwt () = import_here db own ~policy:public_policy in
  let old_writer = "did:web:old.invalid" in
  let%lwt () =
    let%lwt store = User_store.connect did in
    Store.transact store (fun tx ->
        Store.put_writer tx (parsed own) ~did:old_writer ~rev:(rev 1)
          ~data:some_data )
  in
  let list_writers ?cursor () =
    read_store (fun conn ->
        Store.list_writers ?cursor conn (parsed own) ~limit:10 )
    >|= List.filter_map (fun ({did; state; _} : Store.writer) ->
        if state = Removed then None else Some did )
    >|= List.sort compare
  in
  put_there lobby (theirs ~records:(posts 1) ~at:soon ()) ;
  put_there lounge (theirs ~records:(posts 1) ~at:soon ()) ;
  put_there own
    { (mine ~policy:public_policy ~records:(posts 1)
         ~writers:[(other_did, rev 1, rev soon)]
         () )
      with
      space_rev= rev soon } ;
  let%lwt state = copy db state client "some failed" in
  let%lwt _ =
    Spaces.choose_copies state client db
      [(lobby, `There); (lounge, `There); (own, `There)]
  in
  (instead :=
     fun name space ->
       if name = "listSpaces" then Some (fun _ -> Dream.empty `Too_Many_Requests)
       else if space <> lobby then Some (xrpc_error "InvalidRequest")
       else None ) ;
  let%lwt state = copy db (retry state) client "unfinished" in
  let%lwt spaces = Spaces.accept_problems state db >|= Result.get_ok in
  let%lwt state =
    copy db {state with spaces} client "all copied" ~is_last:true
  in
  let%lwt {is_complete; notices; _} = sum_up state client db in
  check bool "isn't complete" false is_complete ;
  check bool "says so" true
    (List.exists (String.starts_with ~prefix:"3 spaces couldn't") notices) ;
  (* what's here is newer for everyone than what they know from there *)
  let%lwt () =
    Lwt_list.iter_s
      (fun space ->
        let%lwt here = get_rev space in
        check bool "newer" true (here > (Hashtbl.find there space).rev) ;
        check_records space (posts 10) )
      [lobby; lounge; own]
  in
  let%lwt writers = list_writers ~cursor:(rev soon) () in
  check (list string) "the writers too"
    (List.sort compare [did; old_writer])
    writers ;
  let get_revs () = Lwt_list.map_s get_rev [lobby; own] in
  let%lwt before = get_revs () in
  let%lwt _ = copy db state client "all copied" ~is_last:true in
  let%lwt after = get_revs () in
  check (list string) "only once" before after ;
  (* the other one can be copied now *)
  (instead :=
     fun name space ->
       if name <> "listSpaces" && space = lounge then
         Some (xrpc_error "InvalidRequest")
       else None ) ;
  let%lwt state = copy db (retry state) client "all copied" in
  let%lwt () = check_problem state lobby None in
  let%lwt () = check_records lobby (posts 1) in
  let%lwt () = check_records own (posts 1) in
  let%lwt writers = list_writers () in
  check (list string) "the writers from there"
    (List.sort compare [did; other_did])
    writers ;
  check_records lounge (posts 10)

(* spaces that are only here *)
let test_kept db state client =
  let%lwt () = import_here db own ~policy:list_policy in
  let%lwt () = import_here db diary ~policy:personal in
  let%lwt () = import_here db lobby in
  (* that can have been long ago, or another one with the same name *)
  deleted := [diary] ;
  let%lwt state = copy db state client "all copied" in
  let%lwt state = copy db state client "all copied" ~is_last:true in
  check (list string) "the old PDS isn't told about them" ["listSpaces"]
    (List.sort_uniq compare
       (List.map
          (fun req ->
            List.hd (List.rev (String.split_on_char '.' (path_of req))) )
          !requests ) ) ;
  let%lwt () = check_space ~why:"deleted there" diary true in
  let%lwt () = check_records ~why:"deleted there" diary (posts 10) in
  let%lwt () = check_space ~why:"never was there" own true in
  let%lwt () = check_records lobby (posts 10) in
  let%lwt {is_complete; notices; _} = sum_up state client db in
  check bool "complete" true is_complete ;
  let start =
    "2 spaces from when your account was here before weren't on your old PDS, \
     and are still here: "
  and rest =
    ". If you deleted any of them there, please delete the same ones here too, \
     in the apps you use them with."
  in
  let diary = "com.example.forum/diary" and own = "com.example.forum/own" in
  check bool "own ones" true
    (List.mem (List.hd notices)
       [start ^ diary ^ "; " ^ own ^ rest; start ^ own ^ "; " ^ diary ^ rest] ) ;
  (* only its owner can delete that one *)
  check (list string) "someone else's"
    [ "What you posted in 1 space owned by someone else when your account was \
       here before wasn't on your old PDS, and is still here: \
       com.example.forum/lobby, owned by " ^ describe_owner forum
      ^ ". If you deleted it there, please delete it here too, in the app you \
         posted it with." ]
    (List.tl notices) ;
  (* that doesn't matter anymore once it's gone *)
  let%lwt () = Spaces.forget_finished ~did in
  check_left db "nothing" [] ~is_complete:true

(* the end *)

let show_changes : Spaces.last_changes -> string = function
  | Up_to_date ->
      "up to date"
  | Behind ->
      "behind"
  | Unknown {has_spaces} ->
      if has_spaces then "unknown" else "unknown, and there are none"

let test_changed_too_late db state client =
  let check_end why state (is_complete, expected_notices, changes) =
    let%lwt (found : Spaces.summary) = sum_up state client db in
    check
      (triple bool (list string) string)
      why
      (is_complete, expected_notices, changes)
      (found.is_complete, found.notices, show_changes found.last_changes) ;
    Lwt.return_unit
  in
  (* the first one can also be from the last moments *)
  let%lwt none = copy db state client "all copied" in
  let%lwt () = check_end "none" none (true, [], "up to date") in
  instead := refuse_list "Oops" ;
  let%lwt () =
    check_end "none before" none (false, [], "unknown, and there are none")
  in
  (instead := fun _ _ -> Some (fun _ -> Dream.empty `Not_Found)) ;
  let%lwt () = check_end "not even spaces" none (true, [], "up to date") in
  (* a server that said so before isn't asked again *)
  let%lwt without = copy db (retry none) client "all copied" in
  instead := refuse_list "Oops" ;
  let%lwt () = check_end "never had any" without (true, [], "up to date") in
  (instead := fun _ _ -> None) ;
  put_there own (mine ()) ;
  let%lwt () = check_end "a new one" none (false, [], "behind") in
  put_there lobby (theirs ()) ;
  let%lwt state = copy db state client "all copied" in
  let moved =
    "Your space has been copied here too, and so has what you posted in 1 \
     space owned by someone else."
  in
  let%lwt () = check_end "complete" state (true, [moved], "up to date") in
  put_there own (mine ~at:8 ()) ;
  let%lwt () = check_end "not anymore" state (false, [moved], "behind") in
  put_there own (mine ()) ;
  put_there lobby (theirs ~at:8 ()) ;
  let%lwt () = check_end "in someone else's" state (false, [moved], "behind") in
  (* without the list, nobody knows *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (why, answer) ->
        (instead :=
           fun name _ -> if name = "listSpaces" then Some answer else None ) ;
        check_end why state (false, [moved], "unknown") )
      [ ("an error", xrpc_error "Oops")
      ; ("busy", xrpc_error ~status:`Bad_Gateway "Oops")
      ; ("too many requests", fun _ -> Dream.empty `Too_Many_Requests)
      ; ("not signed in", xrpc_error ~status:`Unauthorized "AuthMissing")
      ; ("no spaces anymore", fun _ -> Dream.empty `Not_Found)
      ; ("nonsense", respond_json (`Assoc [("spaces", `String "x")])) ]
  in
  (* it's asked again if that can help *)
  let is_first = ref true in
  (instead :=
     fun name _ ->
       if name = "listSpaces" && !is_first then (
         is_first := false ;
         Some (xrpc_error ~status:`Bad_Gateway "Oops") )
       else None ) ;
  let%lwt () = check_end "once" state (false, [moved], "behind") in
  (* the person has gone on without knowing it before *)
  instead := refuse_list "Oops" ;
  let%lwt unlisted = copy db (retry state) client "not listed" in
  let%lwt spaces = Spaces.accept_problems unlisted db >|= Result.get_ok in
  let%lwt () =
    check_end "known already" {unlisted with spaces}
      ( false
      , [ moved
        ; "We couldn't find out if your old PDS has something new in your \
           spaces that isn't here." ]
      , "up to date" )
  in
  (* the old account stays active if this server can't tell *)
  let%lwt () = execute "DROP TABLE moving_space" in
  let%lwt {is_complete; notices; copied; _} =
    Spaces.summarize state client db
  in
  check bool "can't tell" false is_complete ;
  let unknown =
    ["We couldn't find out if everything in your spaces is here."]
  in
  check (list string) "says so" unknown notices ;
  check int "none" 0 (List.length copied) ;
  check_left db "can't tell" unknown

(* what the page says about that, together with the public repo *)
let test_last_changes () =
  let check why repo spaces expected =
    check (list string) why expected (Migrate.describe_last_changes repo spaces)
  in
  let known = Spaces.Unknown {has_spaces= true}
  and none = Spaces.Unknown {has_spaces= false} in
  let posted =
    "Something changed on your old PDS while the migration was finishing, for \
     example because you posted, and that change isn't here."
  and repo_unknown =
    "We couldn't check whether anything changed on your old PDS while the \
     migration was finishing, for example because you posted."
  and both_unknown =
    "We couldn't check whether anything changed on your old PDS or in your \
     spaces there while the migration was finishing, for example because you \
     posted."
  and written =
    "Something changed in your spaces on your old PDS while the migration was \
     finishing, and that change isn't here."
  and spaces_unknown =
    "We couldn't check whether anything changed in your spaces on your old PDS \
     while the migration was finishing."
  and none_known =
    "Spaces are where some apps keep what you post for certain people instead \
     of everyone. We couldn't check whether an app created one for you on your \
     old PDS while the migration was finishing. If you've never used an app \
     that uses spaces, none was created."
  in
  check "nothing" `Up_to_date Up_to_date [] ;
  check "posted" `Behind Up_to_date [posted] ;
  check "written" `Up_to_date Behind [written] ;
  check "both" `Behind Behind [posted; written] ;
  check "repo" `Unknown Up_to_date [repo_unknown] ;
  check "repo, and written" `Unknown Behind [repo_unknown; written] ;
  check "spaces" `Up_to_date known [spaces_unknown] ;
  check "spaces, and posted" `Behind known [posted; spaces_unknown] ;
  check "none" `Up_to_date none [none_known] ;
  check "none, and posted" `Behind none [posted; none_known] ;
  (* the server just doesn't answer *)
  check "neither" `Unknown known [both_unknown] ;
  check "neither, and none" `Unknown none [repo_unknown]

(* something can have been posted in the last moments too *)
let test_repo_changed _ _ client =
  let asked = ref 0 in
  let look ?max_duration ?(head = Some "a") answer =
    asked := 0 ;
    Hashtbl.replace answers "/xrpc/com.atproto.sync.getLatestCommit" (fun req ->
        incr asked ; answer req ) ;
    Migrate.Remote.look_for_changes ?max_duration ~did ~head client
    >|= function
    | `Up_to_date ->
        ("up to date", !asked)
    | `Behind ->
        ("behind", !asked)
    | `Unknown ->
        ("unknown", !asked)
  in
  let answer =
    respond_json (`Assoc [("cid", `String "a"); ("rev", `String (rev 1))])
  in
  let check why expected found =
    let%lwt found = found in
    check (pair string int) why expected found ;
    Lwt.return_unit
  in
  let%lwt () = check "the same" ("up to date", 1) (look answer) in
  let%lwt () =
    check "another one" ("behind", 1) (look answer ~head:(Some "b"))
  in
  let%lwt () = check "none here" ("behind", 1) (look answer ~head:None) in
  let%lwt () =
    Lwt_list.iter_s
      (fun (why, answer) -> check why ("unknown", 3) (look answer))
      [ ("an error", xrpc_error ~status:`Internal_Server_Error "Oops")
      ; ("refused", xrpc_error "InvalidRequest")
      ; ("nonsense", respond "x") ]
  in
  let%lwt () =
    check "only once" ("up to date", 2)
      (look (fun req ->
           if !asked = 1 then xrpc_error ~status:`Bad_Gateway "Oops" req
           else answer req ) )
  in
  (* someone who deactivated their account before the move can't have posted since *)
  let%lwt () =
    check "not active" ("up to date", 1) (look (xrpc_error "RepoDeactivated"))
  in
  let started = Unix.gettimeofday () in
  let%lwt found, asked =
    look ~max_duration:0.3 (fun req ->
        let%lwt () = Lwt_unix.sleep 20. in
        answer req )
  in
  Alcotest.check string "no answer" "unknown" found ;
  (* it can take longer than that to arrive *)
  Alcotest.check bool "doesn't ask again" true (asked <= 1) ;
  Alcotest.check bool "doesn't wait for it" true
    (Unix.gettimeofday () -. started < 10.) ;
  Lwt.return_unit

(* whoever has just moved is waiting for this too *)
let test_deactivate _ _ client =
  let asked = ref 0 in
  let deactivate ?max_duration answer =
    asked := 0 ;
    Hashtbl.replace answers "/xrpc/com.atproto.server.deactivateAccount"
      (fun req -> incr asked ; answer req ) ;
    Migrate.Remote.deactivate_account ?max_duration client
  in
  let check_result = check (result unit string) in
  let%lwt found = deactivate (respond "") in
  check_result "deactivated" (Ok ()) found ;
  let%lwt found = deactivate (xrpc_error ~message:"Not now" "InvalidRequest") in
  check_result "refused"
    (Error "Failed to deactivate account. Your old PDS says: \"Not now\".")
    found ;
  check int "only once" 1 !asked ;
  let started = Unix.gettimeofday () in
  let%lwt found =
    deactivate ~max_duration:0.3 (fun req ->
        let%lwt () = Lwt_unix.sleep 20. in
        respond "" req )
  in
  check_result "no answer"
    (Error
       "Your old PDS didn't answer in time, so we don't know if your account \
        is deactivated there." )
    found ;
  check bool "doesn't wait for it" true (Unix.gettimeofday () -. started < 10.) ;
  Lwt.return_unit

(* somebody who was removed in the last moments could still get in here *)
let test_rules_changed db state client =
  let other = uri "other" and kept = uri "kept" in
  let%lwt () = import_here db kept ~policy:list_policy ~members:(people 9) in
  put_there kept (mine ~members:(people 1) ()) ;
  put_there lobby (theirs ()) ;
  let before = mine ~members:some_members () in
  let reset () =
    put_there own before ;
    put_there other before ;
    instead := fun _ _ -> None
  in
  reset () ;
  let%lwt state = copy db state client "some failed" in
  let%lwt _ = Spaces.choose_copies state client db [(kept, `Here)] in
  let%lwt state = copy db (retry state) client "all copied" in
  let moved =
    "2 of your 3 spaces have been copied here too, and so has what you posted \
     in 1 space owned by someone else. You chose the older copy on this PDS \
     for 1 space."
  in
  let changed =
    "The members or settings of one of your spaces were changed on your old \
     PDS after it was copied, and that change isn't here: \
     com.example.forum/own. Please check its members and settings in the app \
     you use it with. Until you've corrected them, anyone you removed there \
     can still use it, and anyone you added there may not be able to."
  and unknown =
    "We couldn't check whether the members and settings of 2 of your spaces \
     are the same here as on your old PDS: com.example.forum/other; \
     com.example.forum/own. If you removed anyone there, please check that \
     they're removed here too, in the apps you use those spaces with. \
     Otherwise they can still use those spaces."
  and gone =
    "One of your spaces was deleted on your old PDS after it was copied, but \
     it's still here and can still be used: com.example.forum/own. If you \
     deleted it yourself, please delete it here too, in the app you use it \
     with."
  in
  (* until it's clear, also for whoever comes back because this server was stopped
     meanwhile, or because they've loaded the page again *)
  let%lwt () = check_left db "before the end" [] ~is_complete:true in
  let%lwt () = Spaces.expect_end state in
  let%lwt () = check_left db "at the end" [unknown] in
  (* that wasn't the end if the identity couldn't be updated then *)
  let%lwt () = execute "UPDATE moving_space SET access = 'changed'" in
  let%lwt () = Spaces.expect_end state in
  let%lwt () = check_left db "at the end again" [unknown] in
  let%lwt () = Spaces.forget_finished ~did in
  let%lwt () = check_left db "nothing forgets it" [unknown] in
  let%lwt () = Spaces.start_over ~did ~old_pds:state.old_pds db in
  let%lwt () = check_left db "but another move does" [] ~is_complete:true in
  let%lwt state =
    copy db {state with spaces= State.no_spaces} client "some failed"
  in
  (* nobody can be asked about that one at the end *)
  let%lwt () = Spaces.expect_end state in
  let left =
    "1 space couldn't be copied completely from your old PDS: \
     com.example.forum/kept."
  in
  let%lwt () =
    check_left db "undecided"
      [ left
      ; "We couldn't check whether the members and settings of 3 of your \
         spaces are the same here as on your old PDS: com.example.forum/kept; \
         com.example.forum/other; com.example.forum/own. If you removed anyone \
         there, please check that they're removed here too, in the apps you \
         use those spaces with. Otherwise they can still use those spaces." ]
  in
  let%lwt state = copy db (retry state) client "some failed" in
  let%lwt _ = Spaces.choose_copies state client db [(kept, `Here)] in
  let%lwt state = copy db (retry state) client "all copied" in
  let reset_all () =
    let%lwt () = execute "UPDATE moving_space SET access = NULL" in
    reset () ; Lwt.return_unit
  in
  let check_summary ?(is_complete = false) why expected =
    let%lwt (found : Spaces.summary) = sum_up state client db in
    check
      (pair bool (list string))
      why
      (is_complete, moved :: expected)
      (found.is_complete, found.notices) ;
    check int (why ^ ": copied") 2 (List.length found.copied) ;
    let%lwt () = check_left db why expected ~is_complete in
    reset_all ()
  in
  requests := [] ;
  let%lwt () = check_summary "the same" [] ~is_complete:true in
  check_asked "only what was copied from there"
    [("exportSpaceMeta", other); ("exportSpaceMeta", own)] ;
  (* others can write whenever they want *)
  put_there own {before with writers= [(other_did, rev 6, rev 7)]} ;
  let%lwt () = check_summary "a writer" [] ~is_complete:true in
  let%lwt () =
    Lwt_list.iter_s
      (fun (why, content) ->
        put_there own content ;
        check_summary why [changed] )
      [ ("removed", {before with members= List.tl some_members})
      ; ( "added"
        , { before with
            members= some_members @ [("did:web:z.invalid", true, true)] } )
      ; ( "another one instead"
        , { before with
            members= [List.hd some_members; ("did:web:b.invalid", true, false)]
          } )
      ; ( "can't write anymore"
        , { before with
            members=
              List.map (fun (did, read, _) -> (did, read, false)) some_members
          } )
      ; ("another policy", {before with policy= Some public_policy; members= []})
      ]
  in
  (* the person can have done that on purpose, and nothing is lost *)
  Hashtbl.remove there own ;
  let%lwt () = check_summary "deleted" [gone] ~is_complete:true in
  let not_found name space =
    if name = "exportSpaceMeta" && space = own then
      Some (xrpc_error "SpaceNotFound")
    else None
  in
  instead := not_found ;
  let%lwt () =
    check_summary "only says that it's gone"
      [ "We couldn't check whether the members and settings of one of your \
         spaces are the same here as on your old PDS: com.example.forum/own. \
         If you removed anyone there, please check that they're removed here \
         too, in the app you use it with. Otherwise they can still use it." ]
  in
  (* it doesn't say, or not in time *)
  let refuse answer name _ =
    if name = "exportSpaceMeta" then Some answer else None
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (why, answer) ->
        instead := refuse answer ;
        check_summary why [unknown] )
      [ ("no answer", xrpc_error ~status:`Bad_Gateway "Oops")
      ; ("too many requests", fun _ -> Dream.empty `Too_Many_Requests)
      ; ("not signed in", xrpc_error ~status:`Unauthorized "AuthMissing")
      ; ("nonsense", respond ~content_type:Space.Archive.content_type "x")
      ; ( "cut off"
        , fun req ->
            let%lwt archive = archive_there "exportSpaceMeta" own in
            send_archive (truncate (Option.get archive)) req )
      ; ( "another space"
        , fun req ->
            let%lwt archive = archive_there "exportSpaceMeta" kept in
            send_archive (Option.get archive) req ) ]
  in
  let before = !Spaces.max_last_look in
  let started = Unix.gettimeofday () in
  Spaces.max_last_look := 0.3 ;
  instead :=
    refuse (fun _ ->
        let%lwt () = Lwt_unix.sleep 20. in
        Dream.empty `OK ) ;
  let%lwt () =
    Lwt.finalize
      (fun () -> check_summary "too slow" [unknown])
      (fun () ->
        Spaces.max_last_look := before ;
        Lwt.return_unit )
  in
  check bool "doesn't wait for it" true (Unix.gettimeofday () -. started < 10.) ;
  (* it isn't bothered once it has had enough *)
  let%lwt known = find_known state own >|= Option.get in
  instead := refuse (fun _ -> Dream.empty `Too_Many_Requests) ;
  requests := [] ;
  let%lwt found =
    Spaces.compare_rules client (List.init 50 (Fun.const known))
  in
  check int "knows nothing" 50
    (List.length
       (List.filter (fun (_, access) -> access = Some Moving.Unchecked) found) ) ;
  check bool "stops" true (List.length !requests <= 8) ;
  (* one that was deleted here isn't of interest *)
  let%lwt () =
    let%lwt store = User_store.connect did in
    Store.transact store (fun tx -> Store.delete_space tx (parsed own))
    |> Lwt.map ignore
  in
  let%lwt () = Spaces.expect_end state in
  check_left db "deleted here"
    [ "We couldn't check whether the members and settings of one of your \
       spaces are the same here as on your old PDS: com.example.forum/other. \
       If you removed anyone there, please check that they're removed here \
       too, in the app you use it with. Otherwise they can still use it." ]

(* a space that couldn't be copied completely can still be used here *)
let test_some_moved db state client =
  let other = uri "other" in
  let%lwt () = import_here db own ~policy:public_policy in
  put_there own (mine ~records:(posts 1) ()) ;
  List.iter (fun uri -> put_there uri (mine ())) [diary; other] ;
  (* it's only a member of this one *)
  put_there lobby {(theirs ()) with records= None} ;
  (instead :=
     fun _ space ->
       if space = diary then Some (xrpc_error "InvalidRequest") else None ) ;
  let%lwt state = copy db state client "some failed" in
  let%lwt _ = Spaces.choose_copies state client db [(own, `Here)] in
  let check_moved state expected =
    let%lwt {notices; _} = sum_up state client db in
    check string expected expected (List.hd notices) ;
    Lwt.return_unit
  in
  let%lwt () =
    check_moved state
      "1 of your 3 spaces has been copied here too. You chose the older copy \
       on this PDS for 1 space."
  in
  (instead := fun _ _ -> None) ;
  let%lwt state = copy db (retry state) client "all copied" in
  (* the person has kept the other one *)
  check_moved state
    "2 of your 3 spaces have been copied here too. You chose the older copy on \
     this PDS for 1 space."

let test_rules_of_failed db state client =
  let reused = uri "reused" and missing = uri "missing" in
  let before = mine ~members:some_members () in
  let%lwt () =
    import_here db reused ~policy:list_policy ~members:some_members
      ~records:(posts 3)
  in
  List.iter (fun uri -> put_there uri before) [own; diary; reused; missing] ;
  let refuse name space =
    if (space = own && name = "getRepo") || space = reused || space = missing
    then Some (xrpc_error "InvalidRequest")
    else None
  in
  instead := refuse ;
  let%lwt state = copy db state client "some failed" in
  (* its rules were copied, but can't be compared anymore *)
  put_there diary (mine ~members:some_members ~at:5 ()) ;
  let refuse name space =
    if space = diary then Some (xrpc_error "InvalidRequest")
    else refuse name space
  in
  instead := refuse ;
  let%lwt state = copy db (retry state) client "some failed" in
  let%lwt spaces = Spaces.accept_problems state db >|= Result.get_ok in
  let%lwt state =
    copy db {state with spaces} client "all copied" ~is_last:true
  in
  put_there own {before with members= List.tl some_members} ;
  (* what's here now was never compared with what this one says *)
  (instead :=
     fun name space -> if space = reused then None else refuse name space ) ;
  let left =
    "4 spaces couldn't be copied completely from your old PDS: \
     com.example.forum/diary; com.example.forum/missing; \
     com.example.forum/own; com.example.forum/reused."
  in
  let unknown count names =
    Printf.sprintf
      "We couldn't check whether the members and settings of %d of your spaces \
       are the same here as on your old PDS: %s. If you removed anyone there, \
       please check that they're removed here too, in the apps you use those \
       spaces with. Otherwise they can still use those spaces."
      count names
  in
  (* nobody can use the one that isn't here at all *)
  let%lwt () = Spaces.expect_end state in
  let%lwt () =
    check_left db "at the end"
      [ left
      ; unknown 3
          "com.example.forum/diary; com.example.forum/own; \
           com.example.forum/reused" ]
  in
  let%lwt {is_complete; notices; copied; _} =
    Spaces.summarize state client db
  in
  check bool "isn't complete" false is_complete ;
  let expected =
    [ left
    ; "The members or settings of one of your spaces were changed on your old \
       PDS after it was copied, and that change isn't here: \
       com.example.forum/own. Please check its members and settings in the app \
       you use it with. Until you've corrected them, anyone you removed there \
       can still use it, and anyone you added there may not be able to."
    ; unknown 2 "com.example.forum/diary; com.example.forum/reused" ]
  in
  check (list string) "notices" expected notices ;
  check int "none is complete" 0 (List.length copied) ;
  let%lwt () = Spaces.forget_finished ~did in
  check_left db "the same" expected

(* the answer to the last request doesn't always arrive. whoever comes back meanwhile, or
   after this server was stopped, still hears about everything *)
let ending : Moved_accounts.ending =
  { blobs_failed= 0
  ; old_account_deactivated= true
  ; old_account_deactivation_error= None
  ; old_account_kept= false
  ; notices= ["Your space has been copied here too."] }

(* which of these a page says *)
let said_in page =
  List.filter
    (fun text -> Util.str_contains ~affix:text page)
    [ "Migration complete!"
    ; "has been copied here too"
    ; "has been deactivated automatically"
    ; "was left active, because"
    ; "are the same here as on your old PDS" ]

let is_moved = "Migration complete!"

let all_said =
  [is_moved; "has been copied here too"; "has been deactivated automatically"]

(* one that keeps its cookie *)
let new_browser db =
  let cookie = ref [] in
  fun answer ->
    let%lwt response =
      Dream.request ~headers:!cookie ""
      |> Dream.set_secret "test-only"
         @@ Dream.cookie_sessions
         @@ fun req -> answer {Xrpc.req; db; auth= Auth.Unauthenticated}
    in
    List.iter
      (fun set -> cookie := [("Cookie", List.hd (String.split_on_char ';' set))])
      (Dream.headers response "Set-Cookie") ;
    Dream.body response

let test_last_page db state client =
  put_there own (mine ~members:some_members ()) ;
  let%lwt state = copy db state client "all copied" in
  let load answer = new_browser db answer in
  let go_on () =
    load (fun ctx ->
        Migrate.unless_finished ctx state (fun _ -> Dream.html "unfinished") )
  in
  let%lwt page = go_on () in
  check string "not yet" "unfinished" page ;
  let while_waiting why page =
    let%lwt () = Lwt_unix.sleep 0.1 in
    check bool why true (Lwt.state page = Lwt.Sleep) ;
    Lwt.return_unit
  in
  let%lwt pages =
    Migrate.while_finishing did
    @@ fun is_published ->
    let%lwt () = Spaces.expect_end state in
    (* that can take the directory a while, and nothing has happened yet *)
    let%lwt page = go_on () in
    check string "doesn't wait for the directory" "unfinished" page ;
    is_published () ;
    let before = go_on () in
    let%lwt () = while_waiting "waits until it's active" before in
    (* like what happens at the end, but without a lookup of the identity *)
    let%lwt () = Data_store.deactivate_actor did db in
    let after = go_on () in
    let%lwt () = while_waiting "waits for what there is to say" after in
    let limit = !Migrate.max_finishing_wait in
    Migrate.max_finishing_wait := 0.1 ;
    let%lwt page = go_on () in
    Migrate.max_finishing_wait := limit ;
    check bool "but not forever" false (page = "unfinished") ;
    Lwt.return [before; after]
  in
  let started = Unix.gettimeofday () in
  let%lwt pages = Lwt.all pages in
  check bool "not longer than that" true
    (Unix.gettimeofday () -. started < !Migrate.max_finishing_wait /. 2.) ;
  check (list bool) "only looks after that" [false; false]
    (List.map (( = ) "unfinished") pages) ;
  check int "none is left" 0 (Hashtbl.length Migrate.finishing) ;
  let%lwt result =
    Lwt_result.catch (fun () ->
        Migrate.while_finishing did (fun is_published ->
            is_published () ; failwith "stopped" ) )
  in
  check bool "failed" true (Result.is_error result) ;
  check int "nobody waits after that" 0 (Hashtbl.length Migrate.finishing) ;
  (* one that's over doesn't end what another one has begun since *)
  let ended, wake = Lwt.wait () in
  let%lwt () =
    Migrate.while_finishing did (fun is_published ->
        is_published () ;
        Hashtbl.replace Migrate.finishing did ended ;
        Lwt.return_unit )
  in
  check int "another one goes on" 1 (Hashtbl.length Migrate.finishing) ;
  Hashtbl.remove Migrate.finishing did ;
  Lwt.wakeup_later wake () ;
  let%lwt actor = Data_store.get_actor_by_identifier did db >|= Option.get in
  let check_page why ~is_theirs expected =
    let%lwt page =
      load (fun ctx -> Migrate.show_finished ctx ~is_theirs actor)
    in
    check (list string) why expected (said_in page) ;
    Lwt.return_unit
  in
  Moved_accounts.remember did ending ;
  let%lwt () = check_page "the same as before" ~is_theirs:true all_said in
  let%lwt () = check_page "someone else" ~is_theirs:false [is_moved] in
  (* the server was stopped before it could find that out *)
  Moved_accounts.forget did ;
  let%lwt () =
    check_page "stopped" ~is_theirs:true
      [ is_moved
      ; "was left active, because"
      ; "are the same here as on your old PDS" ]
  in
  check_page "stopped, someone else" ~is_theirs:false [is_moved]

(* browsers send the form that starts a move again if the page is loaded again at the end *)
let test_form_sent_again db (state : State.t) _ =
  let nobody = "did:example:somebody-else" in
  let identity_is_here = ref false in
  let send ?(did = did) browser =
    let find_moved found db =
      let%lwt actor = Data_store.get_actor_by_identifier found db in
      Lwt.return
        ( match actor with
        | Some {deactivated_at= None; _} when !identity_is_here ->
            actor
        | _ ->
            None )
    in
    browser (fun ctx ->
        Migrate.unless_moved ~find_moved ctx ~is_it:(Migrate.is_did did)
          (fun () -> Dream.html "an error" ) )
    >|= fun page -> if page = "an error" then [page] else said_in page
  in
  let is = check (list string) in
  let browser = new_browser db and copied = new_browser db in
  let stranger = new_browser db in
  let start (ctx : Xrpc.context) =
    let%lwt () = State.set ctx.req state in
    Dream.empty `OK
  in
  let%lwt _ = browser start in
  let%lwt _ = copied start in
  let%lwt page = send browser in
  is "isn't finished" ["an error"] page ;
  let%lwt () = Data_store.activate_actor did db in
  Moved_accounts.remember did ending ;
  let%lwt page = send browser in
  is "its identity is somewhere else" ["an error"] page ;
  identity_is_here := true ;
  let%lwt page = send browser ~did:nobody in
  is "for another account" ["an error"] page ;
  let%lwt page = send stranger in
  is "from someone else" ["an error"] page ;
  let%lwt page = send browser in
  is "what the last page said" all_said page ;
  let%lwt page = send browser in
  is "once more" all_said page ;
  let%lwt page = send browser ~did:nobody in
  is "for another account after that" ["an error"] page ;
  let is_theirs ?sessions_since why browser expected =
    let%lwt page =
      browser (fun ctx ->
          let%lwt actor =
            Data_store.get_actor_by_identifier did db >|= Option.get
          in
          let sessions_since =
            Option.value sessions_since ~default:actor.sessions_since
          in
          Dream.html
            (string_of_bool
               (Migrate.has_just_moved ctx {actor with sessions_since}) ) )
    in
    check string why (string_of_bool expected) page ;
    Lwt.return_unit
  in
  let%lwt () = is_theirs "other forms too" browser true in
  let%lwt () = is_theirs "not for strangers" stranger false in
  (* here *)
  let sign_out (ctx : Xrpc.context) =
    let%lwt () = Session.log_out_did ctx.req did in
    Dream.empty `OK
  in
  let%lwt _ =
    browser (fun ctx ->
        let%lwt () = Session.log_out_did ctx.req nobody in
        Dream.empty `OK )
  in
  let%lwt () = is_theirs "someone else signed out" browser true in
  let%lwt _ = browser sign_out in
  let%lwt () = is_theirs "signed out" browser false in
  let%lwt page = send browser in
  is "after signing out" ["an error"] page ;
  (* everywhere, for example with a new password *)
  let%lwt page = send copied in
  is "another tab" all_said page ;
  let%lwt () = Data_store.end_sessions ~did db in
  let%lwt () = is_theirs "signed out everywhere" copied false in
  let%lwt page = send copied in
  is "after that" ["an error"] page ;
  (* with everyone who's signed in *)
  let%lwt _ = copied start in
  let%lwt _ = send copied in
  let%lwt () = is_theirs "moved" copied true in
  let%lwt _ =
    copied (fun ctx ->
        let%lwt () = Session.log_out_all_dids ctx.req in
        Dream.empty `OK )
  in
  let%lwt () = is_theirs "all signed out" copied false in
  let moved_at time (ctx : Xrpc.context) =
    let%lwt () =
      Dream.set_session_field ctx.req Session.moved_key
        (Printf.sprintf "%d %s" time did)
    in
    Dream.empty `OK
  in
  let now = Util.Time.now_ms () in
  let%lwt _ = copied (moved_at now) in
  let%lwt () = is_theirs "a moment ago" copied true in
  let max_age = Moved_accounts.max_age in
  let%lwt () =
    Lwt_list.iter_s
      (fun (why, age, expected) ->
        let%lwt _ = copied (moved_at (now - age)) in
        let%lwt () = is_theirs why copied ~sessions_since:0 expected in
        (* that was before everyone was signed out *)
        is_theirs why copied false )
      [ ("not so long ago", max_age - 60_000, true)
      ; ("too long ago", max_age, false) ]
  in
  (* if it moves here again, that's another move *)
  let remembers () = Moved_accounts.find did <> None in
  check bool "still knows" true (remembers ()) ;
  let%lwt () =
    Api.Server.DeactivateAccount.deactivate_account ~did db >|= ignore
  in
  check bool "forgets it" false (remembers ()) ;
  Moved_accounts.remember did ending ;
  let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
  check bool "forgets it when it's deleted" false (remembers ()) ;
  Lwt.return_unit

let test_names () =
  let handle = "Alice.example.invalid" in
  List.iter
    (fun (typed, expected) ->
      check bool typed expected (Migrate.is_named typed ~did ~handle) )
    [ (did, true)
    ; ("alice.EXAMPLE.invalid", true)
    ; (handle, true)
    ; (String.uppercase_ascii did, false)
    ; ("", false)
    ; ("bob.example.invalid", false) ]

(* what the old PDS was told about writers in the last moments *)
let test_catch_up db state client =
  put_there own (mine ~policy:public_policy ()) ;
  let%lwt state = copy db state client "all copied" in
  let%lwt () = activate db in
  put_there own
    (mine ~policy:public_policy ~writers:[(other_did, rev 6, rev 7)] ~at:7 ()) ;
  let%lwt {copied; _} = sum_up state client db in
  let%lwt () = Spaces.catch_up state client db ~own:copied in
  let%lwt writers =
    read_store (fun conn -> Store.list_writers conn (parsed own) ~limit:10)
  in
  check bool "is known" true
    (List.exists
       (fun ({did; state; _} : Store.writer) ->
         did = other_did
         && match state with Written w -> w.rev = rev 6 | Removed -> false )
       writers ) ;
  Lwt.return_unit

let describe = Spaces.describe_moved

let test_wording () =
  let check_some own others expected =
    check (option string)
      (Printf.sprintf "%d of %d and %d of %d" (fst own) (snd own) (fst others)
         (snd others) )
      expected (describe ~own ~others)
  in
  let check own others = check_some (own, own) (others, others) in
  check 0 0 None ;
  check 1 0 (Some "Your space has been copied here too.") ;
  check 2 0 (Some "Your 2 spaces have been copied here too.") ;
  check 0 1
    (Some
       "What you posted in 1 space owned by someone else has been copied here \
        too." ) ;
  check 0 3
    (Some
       "What you posted in 3 spaces owned by others has been copied here too."
    ) ;
  check 1 2
    (Some
       "Your space has been copied here too, and so has what you posted in 2 \
        spaces owned by others." ) ;
  check_some (0, 3) (0, 1) None ;
  check_some (1, 4) (0, 1) (Some "1 of your 4 spaces has been copied here too.") ;
  check_some (2, 3) (0, 0) (Some "2 of your 3 spaces have been copied here too.") ;
  check_some (0, 1) (1, 2)
    (Some
       "What you posted in 1 of 2 spaces owned by others has been copied here \
        too." ) ;
  check_some (3, 4) (1, 1)
    (Some
       "3 of your 4 spaces have been copied here too, and so has what you \
        posted in 1 space owned by someone else." )

(* cookies from before this was there *)
let test_old_cookie db state _client =
  let without_spaces =
    match State.to_yojson state with
    | `Assoc fields ->
        `Assoc (List.remove_assoc "spaces" fields)
    | _ ->
        fail "not an object"
  in
  ignore db ;
  check bool "starts with the list" true
    (State.of_yojson without_spaces = Ok {state with spaces= State.no_spaces}) ;
  Lwt.return_unit

(* files *)

let test_blobs db state client =
  let file text = Bytes.of_string text in
  let link data =
    `Map
      (String_map.of_list
         [ ("$type", `String "blob")
         ; ("ref", `Link (Cid.create Raw data))
         ; ("mimeType", `String "text/plain")
         ; ("size", `Integer (Int64.of_int (Bytes.length data))) ] )
  in
  let one = file "one" and two = file "two" in
  let cid data = Cid.to_string (Cid.create Raw data) in
  put_there own
    (mine
       ~records:
         [ ("com.example.post/a", encode [("file", link one)])
         ; ("com.example.post/b", encode [("file", link two)]) ]
       () ) ;
  put_there lobby
    (theirs ~records:[("com.example.post/a", encode [("file", link one)])] ()) ;
  let%lwt state = copy db state client "all copied" in
  let%lwt repo = Repository.load ~create:true did in
  let%lwt _ = Repository.put_initial_commit repo in
  let module Ops = Migrate.Ops in
  let%lwt missing =
    Ops.list_all_missing_blobs ~did:state.did >|= Result.get_ok
  in
  check (list string) "missing"
    (List.sort compare [cid one; cid two])
    (List.sort compare missing) ;
  let asked = ref [] in
  Hashtbl.replace answers "/xrpc/com.atproto.space.getBlob" (fun req ->
      let space = query "space" req in
      asked := (space, query "repo" req) :: !asked ;
      (* one place doesn't have it *)
      if space = own && query "cid" req = cid one then
        xrpc_error "BlobNotFound" req
      else
        respond ~content_type:"text/plain"
          (if query "cid" req = cid one then "one" else "two")
          req ) ;
  let%lwt batch =
    Ops.import_blobs_batch ~address:"" ~did ~cids:missing client
  in
  check int "imported" 2 batch.imported ;
  check bool "asks for the account's own" true
    (List.for_all (fun (_, repo) -> repo = did) !asked) ;
  check bool "asks the other space" true
    (List.exists (fun (space, _) -> space = lobby) !asked) ;
  let%lwt left = Ops.count_missing_blobs ~did () in
  check bool "none is missing" true (left = Ok 0) ;
  Lwt.return_unit

let () =
  let test name f = test_case name `Quick (with_move f) in
  run "moving spaces"
    [ ( "copying"
      , [ test "everything, and then what changed" test_copy
        ; test "revs" test_revs
        ; test "writers" test_new_writer
        ; test "files" test_blobs
        ; test "cookies from before" test_old_cookie ] )
    ; ( "problems"
      , [ test "repos" test_bad_repos
        ; test "other archives" test_bad_meta
        ; test "too large" test_too_large
        ; test "not saved" test_not_saved
        ; test "too many requests" test_too_many_requests
        ; test "too many requests for the list" test_too_many_lists
        ; test "going on without waiting" test_no_patience
        ; test "no time" test_no_time
        ; test "the clock is set back" test_clock
        ; test "going on without some" test_accept ] )
    ; ( "the list"
      , [ test "answers" test_list
        ; test "going on without it" test_unlisted
        ; test "not all were copied before" test_unlisted_again
        ; test "no spaces anymore" test_not_there_anymore ] )
    ; ( "other browsers"
      , [ test "at once" test_at_once
        ; test "finished meanwhile" test_finished_meanwhile
        ; test "another start" test_renewed
        ; test "solved elsewhere" test_solved_elsewhere ] )
    ; ( "older copies"
      , [ test "when to ask" test_when_to_ask
        ; test "choosing" test_choose
        ; test "the question goes away" test_question_gone
        ; test "asked again" test_asked_again
        ; test "imported meanwhile" test_imported_meanwhile
        ; test "chosen, but missing" test_chosen_but_missing
        ; test "only here" test_kept ] )
    ; ( "the end"
      , [ test "changed too late" test_changed_too_late
        ; test "posted too late" test_repo_changed
        ; test_case "what's said about that" `Quick test_last_changes
        ; test "who can use them" test_rules_changed
        ; test "who can use the ones that failed" test_rules_of_failed
        ; test "how many have moved" test_some_moved
        ; test "the last page" test_last_page
        ; test "the first form again" test_form_sent_again
        ; test_case "who that's for" `Quick test_names
        ; test "deactivating the old account" test_deactivate
        ; test "writers in the last moments" test_catch_up
        ; test_case "wording" `Quick test_wording ] ) ]
