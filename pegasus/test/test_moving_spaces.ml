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

(* what the old PDS can answer *)

let truncate archive = String.sub archive 0 (String.length archive * 2 / 3)

(* accounts on other servers that aren't there *)
let describe_owner =
  Printf.sprintf "an account whose handle couldn't be verified (%s)"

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
  let reason = "Your current PDS returned: \"no\"." in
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
    "1 space wasn't fully copied from your old PDS: com.example.forum/lobby, \
     owned by " ^ describe_owner forum ^ "."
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
        ; "Failed to check your spaces on your old PDS for changes that aren't \
           here." ]
      , "up to date" )
  in
  (* the old account stays active if this server can't tell *)
  let%lwt () = execute "DROP TABLE moving_space" in
  let%lwt {is_complete; notices; copied; _} =
    Spaces.summarize state client db
  in
  check bool "can't tell" false is_complete ;
  let unknown =
    ["Failed to check whether everything in your spaces is here."]
  in
  check (list string) "says so" unknown notices ;
  check int "none" 0 (List.length copied) ;
  check_left db "can't tell" unknown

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
    "The members or settings of one of your spaces changed on your old PDS \
     after it was copied, and that change isn't here: com.example.forum/own. \
     Check its members and settings in the app you use it with. Until you fix \
     them, anyone you removed there can still use it, and anyone you added \
     there may not be able to."
  and unknown =
    "Failed to check whether the members and settings of 2 of your spaces \
     match those on your old PDS: com.example.forum/other; \
     com.example.forum/own. If you removed anyone there, check that they're \
     removed here too, in the apps you use those spaces with; otherwise they \
     can still use those spaces."
  and gone =
    "One of your spaces was deleted on your old PDS after it was copied, but \
     it's still here and can still be used: com.example.forum/own. If you \
     deleted it there, delete it here too, in the app you use it with."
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
    "1 space wasn't fully copied from your old PDS: com.example.forum/kept."
  in
  let%lwt () =
    check_left db "undecided"
      [ left
      ; "Failed to check whether the members and settings of 3 of your spaces \
         match those on your old PDS: com.example.forum/kept; \
         com.example.forum/other; com.example.forum/own. If you removed anyone \
         there, check that they're removed here too, in the apps you use those \
         spaces with; otherwise they can still use those spaces." ]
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
      [ "Failed to check whether the members and settings of one of your \
         spaces match those on your old PDS: com.example.forum/own. If you \
         removed anyone there, check that they're removed here too, in the app \
         you use it with; otherwise they can still use it." ]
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
    [ "Failed to check whether the members and settings of one of your spaces \
       match those on your old PDS: com.example.forum/other. If you removed \
       anyone there, check that they're removed here too, in the app you use \
       it with; otherwise they can still use it." ]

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
        ; test "files" test_blobs
        ] )
    ; ( "problems"
      , [ test "going on without some" test_accept ] )
    ; ( "older copies"
      , [ test "choosing" test_choose
        ] )
    ; ( "the end"
      , [ test "changed too late" test_changed_too_late
        ; test "who can use them" test_rules_changed
        ] ) ]
