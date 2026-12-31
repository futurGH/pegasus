open Alcotest
open Pegasus
open Kem_backfill.Types

let () = Mirage_crypto_rng_unix.use_default ()

(* so that announcing an identity doesn't make a request to a relay *)
let () = Sequencer.Bus.last_notified := Util.Time.now_ms ()

let db_path = Filename.temp_file "pegasus-kem-backfill-test" ".db"

let db =
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ db_path))
     in
     let%lwt () = Migrations.run_migrations Data_store db in
     Lwt.return db )

(* db_close can crash if the garbage collector gets to it as well *)
let close database =
  ignore (Sqlite3.db_close database) ;
  ignore (Sys.opaque_identity database)

(* like another process that uses the same database *)
let sql ?(path = db_path) query =
  let database = Sqlite3.db_open path in
  Sqlite3.busy_timeout database 5000 ;
  ignore (Sqlite3.exec database "PRAGMA foreign_keys=ON") ;
  let rows = ref [] in
  let result =
    Sqlite3.exec_no_headers database query ~cb:(fun row ->
        rows :=
          List.map (Option.value ~default:"null") (Array.to_list row) :: !rows )
  in
  if result <> OK then failf "%s: %s" query (Sqlite3.errmsg database) ;
  close database ;
  List.rev !rows

let run_sql ?path query = ignore (sql ?path query)

(* stands in for the plc directory, with the rules that matter here *)
module Directory = struct
  type entry = {cid: string; operation: Yojson.Safe.t; nullified: bool}

  type request = Read | Read_last | Submit

  (* [answer] handles the request like the directory would *)
  type interceptor = request -> answer:(unit -> int * string) -> int * string

  type t =
    { logs: (string, entry list) Hashtbl.t  (** the latest operation is first *)
    ; mutable requests: (request * string) list
    ; mutable etag: string -> string option  (** from the latest cid *)
    ; mutable intercept: interceptor }

  let cid_of operation =
    Cid.(create Dcbor (Dag_cbor.encode_yojson operation) |> to_string)

  let log t did = Option.value (Hashtbl.find_opt t.logs did) ~default:[]

  let latest t did = List.find (fun entry -> not entry.nullified) (log t did)

  let append ?(nullified = false) t did operation =
    Hashtbl.replace t.logs did
      ({cid= cid_of operation; operation; nullified} :: log t did)

  let count t request =
    List.length (List.filter (fun (r, _) -> r = request) t.requests)

  let error status message =
    (status, Yojson.Safe.to_string (`Assoc [("message", `String message)]))

  let is_signed ~rotation_keys operation =
    let open Yojson.Safe.Util in
    let signature =
      operation |> member "sig" |> to_string
      |> Base64.decode_exn ~pad:false ~alphabet:Base64.uri_safe_alphabet
      |> Bytes.of_string
    in
    let msg =
      `Assoc (List.remove_assoc "sig" (to_assoc operation))
      |> Dag_cbor.encode_yojson
    in
    Util.sig_matches_some_did_key ~did_keys:rotation_keys ~signature ~msg

  (* every key counts as one with a high priority: without if-match, an operation
     undoes the ones after the one it follows *)
  let submit t did ~if_match operation =
    let open Yojson.Safe.Util in
    let prev = member "prev" operation in
    let current = List.filter (fun entry -> not entry.nullified) (log t did) in
    match
      (current, List.find_opt (fun {cid; _} -> prev = `String cid) current)
    with
    | [], _ ->
        error 404 "DID not registered"
    | {cid; _} :: _, _
      when if_match <> None && if_match <> Some (Printf.sprintf "%S" cid) ->
        error 412 "Not the latest operation"
    | _, None ->
        error 409 "Conflict"
    | _, Some previous ->
        let rotation_keys =
          Plc.normalize_legacy_operation previous.operation
          |> member "rotationKeys" |> convert_each to_string
        in
        if is_signed ~rotation_keys operation then (
          let rec undo = function
            | entry :: rest when entry.cid <> previous.cid ->
                {entry with nullified= true} :: undo rest
            | rest ->
                rest
          in
          Hashtbl.replace t.logs did (undo (log t did)) ;
          append t did operation ;
          (200, "") )
        else error 400 "Invalid signature"

  let read t did =
    match log t did with
    | [] ->
        error 404 "DID not registered"
    | log ->
        ( 200
        , `List
            (List.rev_map
               (fun {cid; operation; nullified} ->
                 `Assoc
                   [ ("did", `String did)
                   ; ("operation", operation)
                   ; ("cid", `String cid)
                   ; ("nullified", `Bool nullified)
                   ; ("createdAt", `String "2023-01-01T00:00:00.000Z") ] )
               log )
          |> Yojson.Safe.to_string )

  let callback t _conn req body =
    let%lwt body = Cohttp_lwt.Body.to_string body in
    let kind, did, answer =
      match
        ( Cohttp.Request.meth req
        , String.split_on_char '/' (Uri.path (Cohttp.Request.uri req)) )
      with
      | `GET, [""; did; "log"; "audit"] ->
          (Read, did, fun () -> read t did)
      | `GET, [""; did; "log"; "last"] ->
          ( Read_last
          , did
          , fun () -> (200, Yojson.Safe.to_string (latest t did).operation) )
      | `GET, [""; did; "data"] ->
          ( Read_last
          , did
          , fun () -> (200, Yojson.Safe.to_string (latest t did).operation) )
      | `POST, [""; did] ->
          let if_match =
            Cohttp.Header.get (Cohttp.Request.headers req) "if-match"
          in
          ( Submit
          , did
          , fun () -> submit t did ~if_match (Yojson.Safe.from_string body) )
      | _ ->
          fail "unexpected request"
    in
    t.requests <- (kind, did) :: t.requests ;
    let status, body = t.intercept kind ~answer in
    let headers =
      match (kind, log t did) with
      | Read_last, _ :: _ ->
          t.etag (latest t did).cid
          |> Option.map (Cohttp.Header.init_with "etag")
      | _ ->
          None
    in
    Cohttp_lwt_unix.Server.respond_string ?headers
      ~status:(Cohttp.Code.status_of_code status)
      ~body ()

  let as_usual _ ~answer = answer ()

  (* changes the answer to the next request of this kind *)
  let on t kind f =
    t.intercept <-
      (fun k ~answer ->
        if k = kind then (
          t.intercept <- as_usual ;
          f answer )
        else answer () )

  let always t kind f =
    t.intercept <- (fun k ~answer -> if k = kind then f answer else answer ())

  let start () =
    let t =
      { logs= Hashtbl.create 16
      ; requests= []
      ; etag= (fun cid -> Some (Printf.sprintf "%S" cid))
      ; intercept= as_usual }
    in
    let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
    let%lwt () =
      Lwt_unix.bind socket (ADDR_INET (Unix.inet_addr_loopback, 0))
    in
    Lwt_unix.listen socket 5 ;
    let port =
      match Lwt_unix.getsockname socket with
      | ADDR_INET (_, port) ->
          port
      | ADDR_UNIX _ ->
          fail "expected an inet socket"
    in
    let stop, stopper = Lwt.wait () in
    let server =
      Cohttp_lwt_unix.Server.create ~stop
        ~mode:(`TCP (`Socket socket))
        (Cohttp_lwt_unix.Server.make ~callback:(callback t) ())
    in
    let stop () = Lwt.wakeup stopper () ; server in
    Lwt.return (t, Printf.sprintf "http://127.0.0.1:%d" port, stop)
end

let with_directory f () =
  run_sql "DELETE FROM actors; DELETE FROM firehose; DELETE FROM email_codes" ;
  Lwt_main.run
    (let%lwt directory, endpoint, stop = Directory.start () in
     Lwt.finalize (fun () -> f ~endpoint directory) stop )

let pds_key =
  Env.rotation_key |> Kleidos.derive_pubkey |> Kleidos.pubkey_to_did_key

let new_did_key () =
  Kleidos.P256.(generate_keypair () |> snd |> pubkey_to_did_key)

(* the directory's operations aren't always ours to sign *)
let sign (op : Plc.unsigned_operation_op) : Plc.signed_operation =
  if List.mem pds_key op.rotation_keys then
    Plc.sign_operation Env.rotation_key (Operation op)
  else
    Operation
      { type'= op.type'
      ; rotation_keys= op.rotation_keys
      ; verification_methods= op.verification_methods
      ; also_known_as= op.also_known_as
      ; services= op.services
      ; prev= op.prev
      ; signature= "AAAA" }

let insert_actor ?signing_key ?kem_key ~did name =
  let quote = function Some s -> "'" ^ s ^ "'" | None -> "NULL" in
  run_sql
    (Printf.sprintf
       {|INSERT INTO actors
           (did, handle, email, password_hash, signing_key, kem_key, preferences, created_at)
         VALUES
           ('%s', '%s.invalid', '%s@example.invalid', '', '%s', %s, '[]', 0)|}
       did name name
       (Option.value signing_key ~default:"")
       (quote kem_key) )

(* registers an account from before KEM keys, and returns its did. [change] makes
   its operation something other than what this server would have made it *)
let new_account ?(change = Fun.id) directory name =
  let signing_key, signing_pubkey = Kleidos.K256.generate_keypair () in
  let operation : Plc.unsigned_operation_op =
    change
      { Plc.type'= "plc_operation"
      ; rotation_keys= [pds_key]
      ; verification_methods=
          [("atproto", Kleidos.K256.pubkey_to_did_key signing_pubkey)]
      ; also_known_as= ["at://" ^ name ^ ".invalid"]
      ; services=
          [ ( "atproto_pds"
            , {type'= "AtprotoPersonalDataServer"; endpoint= Env.host_endpoint}
            ) ]
      ; prev= None }
  in
  let signed = sign operation in
  let did = Plc.did_of_operation signed in
  Directory.append directory did (Plc.signed_operation_to_yojson signed) ;
  insert_actor ~did name
    ~signing_key:(Kleidos.K256.privkey_to_multikey signing_key) ;
  did

let undone directory did =
  Directory.log directory did
  |> List.filter (fun ({nullified; _} : Directory.entry) -> nullified)
  |> List.length

let latest directory did : Plc.signed_operation_op =
  match
    (Directory.latest directory did).operation |> Plc.signed_operation_of_yojson
  with
  | Ok (Operation op) ->
      op
  | _ ->
      fail "expected a regular operation"

(* what someone other than the backfill does in the meantime *)
let change directory did f =
  let {cid; _} : Directory.entry = Directory.latest directory did in
  let op = latest directory did in
  let next : Plc.unsigned_operation_op =
    f
      { Plc.type'= op.type'
      ; rotation_keys= op.rotation_keys
      ; verification_methods= op.verification_methods
      ; also_known_as= op.also_known_as
      ; services= op.services
      ; prev= Some cid }
  in
  sign next |> Plc.signed_operation_to_yojson |> Directory.append directory did

let rename directory did handle =
  change directory did (fun op -> {op with also_known_as= ["at://" ^ handle]})

let get_actor did =
  match%lwt Data_store.get_actor_by_identifier did db with
  | Some actor ->
      Lwt.return actor
  | None ->
      fail "actor not found"

let held_key did =
  let%lwt actor = get_actor did in
  Lwt.return (Option.map Plc.did_key_of_multikey actor.kem_key)

let published_key directory did =
  List.assoc_opt "atproto_kem" (latest directory did).verification_methods

let events did =
  sql "SELECT data FROM firehose WHERE t = '#identity'"
  |> List.filter (fun row ->
      let data = List.hd row in
      match Str.search_forward (Str.regexp_string did) data 0 with
      | _ ->
          true
      | exception Not_found ->
          false )
  |> List.length

let row did =
  match
    sql
      (Printf.sprintf
         "SELECT state, coalesce(detail, ''), next_attempt_at IS NULL FROM \
          kem_publication WHERE did = '%s'"
         did )
  with
  | [[state; detail; is_finished]] ->
      (state, detail, is_finished = "1")
  | [] ->
      ("none", "", true)
  | _ ->
      fail "expected one row"

let row_testable = triple string string bool

let show_outcome : Kem_backfill.outcome -> string = function
  | Done ->
      "done"
  | Obstructed obstacle ->
      "obstructed: " ^ Kem_backfill.obstacle_to_string obstacle
  | Rejected reason ->
      "rejected: " ^ reason
  | Postponed {reason; directory} ->
      Printf.sprintf "postponed%s: %s"
        (if directory then " for everyone" else "")
        reason
  | Withdrawn ->
      "withdrawn"

let show_finding : (Kem_backfill.finding, Plc.directory_error) result -> string
    = function
  | Ok Listed ->
      "listed"
  | Ok (Addable {operation= None; _}) ->
      "needs a key"
  | Ok (Addable {operation= Some _; _}) ->
      "addable"
  | Ok (Blocked obstacle) ->
      "blocked: " ^ Kem_backfill.obstacle_to_string obstacle
  | Error (Unavailable e) ->
      "unavailable: " ^ e
  | Error (Outdated e) ->
      "outdated: " ^ e
  | Error (Refused e) ->
      "refused: " ^ e

let inspect ~endpoint did =
  let%lwt actor = get_actor did in
  Kem_backfill.inspect ~endpoint actor db |> Lwt.map show_finding

(* asks for a key like an admin does, and has the server handle that *)
let publish ?permission ~endpoint did =
  let%lwt () = Kem_backfill.request_now ?permission ~did db in
  Kem_backfill.process ~endpoint ~did db |> Lwt.map show_outcome

let process ~endpoint did =
  Kem_backfill.process ~endpoint ~did db |> Lwt.map show_outcome

(* the account ended up with one key, added once, and everyone was told once *)
let check_published ?(operations = 2) ?(already_undone = 0) directory did =
  let%lwt held = held_key did in
  check bool "has a key" true (held <> None) ;
  check (option string) "lists the key that's held" held
    (published_key directory did) ;
  check int "operations" operations (List.length (Directory.log directory did)) ;
  check int "nothing else undone" already_undone (undone directory did) ;
  check int "identity events" 1 (events did) ;
  check row_testable "recorded" ("published", "", true) (row did) ;
  Lwt.return_unit

let test_publish ~endpoint directory =
  let did =
    new_account directory "alice" ~change:(fun op ->
        { op with
          rotation_keys= [new_did_key (); pds_key; new_did_key ()]
        ; verification_methods=
            (("zz", new_did_key ()) :: op.verification_methods)
            @ [("a", new_did_key ())]
        ; also_known_as= "https://alice.example/\xc3\xa9" :: op.also_known_as
        ; services=
            ("other", {Plc.type'= "Other"; endpoint= "https://x.invalid/?a=b&c"})
            :: op.services
            @ [("empty", {Plc.type'= ""; endpoint= ""})] } )
  in
  let before = latest directory did in
  let%lwt found = inspect ~endpoint did in
  check string "found without a key" "needs a key" found ;
  let%lwt outcome = publish ~endpoint did in
  check string "outcome" "done" outcome ;
  let%lwt () = check_published directory did in
  let%lwt held = held_key did in
  let after = latest directory did in
  let methods = list (pair string string) in
  check (list string) "rotation keys" before.rotation_keys after.rotation_keys ;
  check (list string) "aliases" before.also_known_as after.also_known_as ;
  check methods "verification methods"
    (before.verification_methods @ [("atproto_kem", Option.get held)])
    after.verification_methods ;
  check bool "services" true (before.services = after.services) ;
  (* asking again changes nothing *)
  let%lwt outcome = publish ~endpoint did in
  check string "again" "done" outcome ;
  check int "submitted" 1 (Directory.count directory Submit) ;
  let%lwt found = inspect ~endpoint did in
  check string "found afterwards" "listed" found ;
  check_published directory did

(* a directory that ignores if-match would let us undo someone's change *)
let test_unsafe_directory ~endpoint directory =
  let did = new_account directory "alice" in
  let unsafe =
    "postponed for everyone: the PLC directory can't be used safely: "
    ^ Kem_backfill.no_if_match
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, etag) ->
        directory.etag <- (fun _ -> etag) ;
        let%lwt outcome = publish ~endpoint did in
        check string name unsafe outcome ;
        let state, _, is_finished = row did in
        check (pair string bool) (name ^ " recorded") ("queued", false)
          (state, is_finished) ;
        Lwt.return_unit )
      [ ("no etag", None)
      ; ("empty", Some "")
      ; ("only weak", Some "W/")
      ; ("of the response", Some {|W/"1c8-Fz0J1kR5mDm2kGQ0x0f0Qm8d3nY"|})
      ; ("another cid", Some (Printf.sprintf "%S" (Directory.cid_of `Null))) ]
  in
  check int "nothing submitted" 0 (Directory.count directory Submit) ;
  let actor () = get_actor did in
  let%lwt found = actor () in
  let%lwt () =
    match%lwt Kem_backfill.inspect ~endpoint found db with
    | Ok (Addable {latest; _}) ->
        let%lwt safe = Plc.honours_if_match ~endpoint ~latest did in
        check bool "can be found out" true (safe = Ok false) ;
        rename directory did "renamed.invalid" ;
        let%lwt safe = Plc.honours_if_match ~endpoint ~latest did in
        check bool "unless there's another operation" true
          (match safe with Error (Outdated _) -> true | _ -> false) ;
        Lwt.return_unit
    | _ ->
        fail "expected an addable key"
  in
  (* it's marked as weak if something on the way compresses the response *)
  directory.etag <- (fun cid -> Some (Printf.sprintf "W/%S" cid)) ;
  let%lwt outcome = publish ~endpoint did in
  check string "weak" "done" outcome ;
  check_published ~operations:3 directory did

(* a key that someone took out of the document doesn't come back by itself *)
let test_removed ~endpoint directory =
  let remove did =
    change directory did (fun op ->
        { op with
          verification_methods=
            List.remove_assoc "atproto_kem" op.verification_methods } )
  in
  let removed = Kem_backfill.obstacle_to_string Removed in
  let check_left_alone name did =
    let operations = List.length (Directory.log directory did) in
    let%lwt found = inspect ~endpoint did in
    check string (name ^ " found") ("blocked: " ^ removed) found ;
    let%lwt outcome = publish ~endpoint did in
    check string (name ^ " outcome") ("obstructed: " ^ removed) outcome ;
    check int (name ^ " untouched") operations
      (List.length (Directory.log directory did)) ;
    Lwt.return_unit
  in
  let check_left_alone_when_new did =
    let%lwt outcome = publish ~endpoint did in
    check string "made on the spot" ("obstructed: " ^ removed) outcome ;
    let%lwt held = held_key did in
    check bool "has a key" true (held <> None) ;
    Lwt.return_unit
  in
  (* published by us *)
  let did = new_account directory "alice" in
  let%lwt _ = publish ~endpoint did in
  remove did ;
  let%lwt () = check_left_alone "removed" did in
  rename directory did "renamed.invalid" ;
  let%lwt () = check_left_alone "and changed since" did in
  (* undone within the recovery window *)
  let undone = new_account directory "bob" in
  let first = Directory.latest directory undone in
  let%lwt _ = publish ~endpoint undone in
  let published = Directory.latest directory undone in
  Hashtbl.replace directory.logs undone [{published with nullified= true}; first] ;
  Plc.sign_operation Env.rotation_key
    (Tombstone {type'= "plc_tombstone"; prev= first.cid})
  |> Plc.signed_operation_to_yojson
  |> Directory.append ~nullified:true directory undone ;
  let%lwt () = check_left_alone "undone" undone in
  (* there from the start, so we never published it *)
  let _ = new_account directory "carol" in
  let%lwt _ = Kem_backfill.generate_keys db in
  let%lwt carol =
    match%lwt Data_store.get_actor_by_identifier "carol.invalid" db with
    | Some {did; _} ->
        Lwt.return did
    | None ->
        fail "actor not found"
  in
  let%lwt held = held_key carol in
  change directory carol (fun op ->
      { op with
        verification_methods=
          op.verification_methods @ [("atproto_kem", Option.get held)] } ) ;
  remove carol ;
  let%lwt () = check_left_alone "never ours to publish" carol in
  (* a backup from before the key was made was restored, so ours is another one *)
  let lost = new_account directory "dora" in
  let%lwt _ = publish ~endpoint lost in
  remove lost ;
  let lose_key () =
    run_sql
      (Printf.sprintf
         "UPDATE actors SET kem_key = NULL WHERE did = '%s'; DELETE FROM \
          kem_publication WHERE did = '%s'"
         lost lost )
  in
  lose_key () ;
  let%lwt found = inspect ~endpoint lost in
  check string "lost key" ("blocked: " ^ removed) found ;
  let%lwt _ = Kem_backfill.generate_keys db in
  let%lwt () = check_left_alone "a new key" lost in
  lose_key () ;
  (* also if it's made on the spot, for the first use of a space *)
  let%lwt () = check_left_alone_when_new lost in
  (* another host's key says nothing about ours, and neither does one from before
     the account moved there and back *)
  let with_key (op : Plc.unsigned_operation_op) =
    { op with
      verification_methods=
        op.verification_methods @ [("atproto_kem", new_did_key ())] }
  in
  let on endpoint (op : Plc.unsigned_operation_op) =
    { op with
      services= [("atproto_pds", {type'= "AtprotoPersonalDataServer"; endpoint})]
    }
  in
  let moved = new_account directory "dan" in
  change directory moved with_key ;
  remove moved ;
  change directory moved (on "https://elsewhere.invalid") ;
  change directory moved with_key ;
  remove moved ;
  change directory moved (on Env.host_endpoint) ;
  let%lwt outcome = publish ~endpoint moved in
  check string "moved back" "done" outcome ;
  (* unless that was undone *)
  let stolen = new_account directory "dave" in
  change directory stolen with_key ;
  let before = Directory.log directory stolen in
  change directory stolen (on "https://elsewhere.invalid") ;
  let undone = {(Directory.latest directory stolen) with nullified= true} in
  Hashtbl.replace directory.logs stolen before ;
  remove stolen ;
  Hashtbl.replace directory.logs stolen
    (Directory.latest directory stolen :: undone :: before) ;
  let%lwt () = check_left_alone "a move that was undone" stolen in
  (* an admin can put it back *)
  run_sql "DELETE FROM firehose" ;
  let%lwt outcome =
    publish ~permission:Kem_backfill.Types.Restore ~endpoint did
  in
  check string "restored" "done" outcome ;
  let%lwt () = check_published ~operations:5 directory did in
  (* only once *)
  remove did ;
  let%lwt () = check_left_alone "removed again" did in
  (* also while we don't know yet that it worked *)
  Directory.on directory Submit (fun answer ->
      ignore (answer ()) ;
      Directory.error 502 "Bad Gateway" ) ;
  let%lwt outcome =
    publish ~permission:Kem_backfill.Types.Restore ~endpoint did
  in
  check string "uncertain"
    "postponed for everyone: the PLC directory returned an error: Bad Gateway \
     (HTTP 502)"
    outcome ;
  remove did ;
  let operations = List.length (Directory.log directory did) in
  let%lwt outcome = process ~endpoint did in
  check string "removed before we knew" ("obstructed: " ^ removed) outcome ;
  (* the same if the directory got our operation, but says no *)
  Directory.on directory Submit (fun answer ->
      ignore (answer ()) ;
      remove did ;
      Directory.error 412 "Outdated" ) ;
  let%lwt outcome =
    publish ~permission:Kem_backfill.Types.Restore ~endpoint did
  in
  check string "removed at once" ("obstructed: " ^ removed) outcome ;
  check int "put back once" (operations + 2)
    (List.length (Directory.log directory did)) ;
  Lwt.return_unit

let test_hold ~endpoint directory =
  let did = new_account directory "alice" in
  let changing = Kem_backfill.obstacle_to_string Changing in
  let%lwt () = Kem_backfill.hold_off ~did db in
  let%lwt outcome = publish ~endpoint did in
  check string "held" ("obstructed: " ^ changing) outcome ;
  let minutes = 60 * 1000 in
  let until =
    sql "SELECT held_until FROM plc_operation_holds"
    |> List.hd |> List.hd |> int_of_string
  in
  let left = until - Util.Time.now_ms () in
  check bool "for an hour" true (left > 59 * minutes && left <= 60 * minutes) ;
  run_sql
    (Printf.sprintf "UPDATE plc_operation_holds SET held_until = %d"
       (Util.Time.now_ms ()) ) ;
  let%lwt outcome = publish ~endpoint did in
  check string "afterwards" "done" outcome ;
  let%lwt () = Kem_backfill.hold_off ~did db in
  let%lwt () = Kem_backfill.hold_off ~did db in
  check
    (list (list string))
    "one for each account" [["1"]]
    (sql "SELECT count(*) FROM plc_operation_holds") ;
  Lwt.return_unit

(* the owner can submit operations without this server, with a key of their own *)
let test_owners_changes ~endpoint directory =
  let add_alias did =
    change directory did (fun op ->
        {op with also_known_as= op.also_known_as @ ["at://mine.invalid"]} )
  in
  (* [f] happens after our operation was made, and before the directory has it *)
  let in_between f =
    Directory.on directory Submit (fun answer -> f () ; answer ())
  in
  let submitted () = Directory.count directory Submit in
  (* the handle *)
  let did = new_account directory "alice" in
  let rename name =
    Identity_util.update_handle ~plc_endpoint:endpoint ~did
      ~handle:(name ^ "." ^ Env.hostname)
      db
    |> Lwt.map (Result.map_error Identity_util.update_handle_error_to_string)
  in
  let check_handle message name =
    let%lwt actor = get_actor did in
    check string message (name ^ "." ^ Env.hostname) actor.handle ;
    Lwt.return_unit
  in
  let outcome = result unit string in
  in_between (fun () -> add_alias did) ;
  let%lwt renamed = rename "first" in
  check outcome "renamed" (Ok ()) renamed ;
  let%lwt () = check_handle "here" "first" in
  check (list string) "both changes"
    ["at://first." ^ Env.hostname; "at://mine.invalid"]
    (latest directory did).also_known_as ;
  check int "nothing undone" 0 (undone directory did) ;
  let before = submitted () in
  Directory.always directory Submit (fun answer -> add_alias did ; answer ()) ;
  let%lwt renamed = rename "second" in
  check outcome "always something else"
    (Error
       "the handle wasn't changed: the PLC directory returned an error: Not \
        the latest operation (HTTP 412)" )
    renamed ;
  let%lwt () = check_handle "not here either" "first" in
  check int "gives up" (before + 3) (submitted ()) ;
  directory.intercept <- Directory.as_usual ;
  let%lwt renamed = rename "second" in
  check outcome "later" (Ok ()) renamed ;
  let%lwt () = check_handle "here" "second" in
  check string "in the directory"
    ("at://second." ^ Env.hostname)
    (List.hd (latest directory did).also_known_as) ;
  in_between (fun () ->
      change directory did (fun op ->
          {op with rotation_keys= [new_did_key ()]} ) ) ;
  let%lwt renamed = rename "third" in
  check outcome "without our key" (Error Plc.cannot_sign_next) renamed ;
  let%lwt () = check_handle "put back" "second" in
  check int "nothing undone at all" 0 (undone directory did) ;
  (* the identity page *)
  let did = new_account directory "bob" in
  let submit credentials =
    Api.Account_.Identity.submit ~endpoint ~did credentials db
    |> Lwt.map (Result.map_error snd)
  in
  let credentials () =
    let%lwt {handle; signing_key; kem_key; _} = get_actor did in
    Lwt.return
      (Plc.get_recommended_credentials ~handle ~signing_key ~kem_key ())
  in
  let%lwt from_before = credentials () in
  let%lwt result = submit from_before in
  check outcome "before there's a key" (Ok ()) result ;
  let%lwt published = publish ~endpoint did in
  check string "published" "done" published ;
  let before = submitted () in
  let%lwt result = submit from_before in
  check outcome "page from before"
    (Error
       "Failed to submit operation. It leaves out the key for spaces \
        (atproto_kem), which is now in your DID document and can't be removed. \
        Reload this page to get the key back, then make your changes again." )
    result ;
  check int "not submitted" before (submitted ()) ;
  in_between (fun () -> add_alias did) ;
  let%lwt reloaded = credentials () in
  let%lwt result = submit reloaded in
  check outcome "changed in between"
    (Error
       "Failed to submit operation. Your identity was updated elsewhere at the \
        same time, and this operation would replace that update. Check it in \
        the PLC directory before you try again." )
    result ;
  check int "their change is still there" 0 (undone directory did) ;
  let%lwt result = submit reloaded in
  check outcome "again" (Ok ()) result ;
  let%lwt held = held_key did in
  check (option string) "still has the key" held (published_key directory did) ;
  Lwt.return_unit

(* what the first use of a space does *)
let test_request ~endpoint:_ directory =
  let did = new_account directory "alice" in
  let request () = Kem_backfill.request ~did db in
  let set fields =
    run_sql ("UPDATE kem_publication SET next_attempt_at = NULL, " ^ fields)
  in
  let minutes_ago n = Util.Time.now_ms () - (n * Util.Time.minute) in
  let state () =
    let state, _, _ = row did in
    state
  in
  let%lwt () = request () in
  check row_testable "queued" ("queued", "", false) (row did) ;
  run_sql "UPDATE kem_publication SET attempts = 3, detail = 'x'" ;
  let%lwt () = request () in
  check row_testable "already queued" ("queued", "x", false) (row did) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, age, expected) ->
        set
          (Printf.sprintf "state = '%s', updated_at = %d" name (minutes_ago age)) ;
        let%lwt () = request () in
        check string
          (Printf.sprintf "%s %d minutes ago" name age)
          expected (state ()) ;
        Lwt.return_unit )
      [ ("published", 1000, "published")
      ; ("submitting", 1000, "submitting")
      ; ("skipped", 59, "skipped")
      ; ("skipped", 61, "queued")
      ; ("failed", 59, "failed")
      ; ("failed", 61, "queued")
      ; (* before the clock was set back *)
        ("failed", -59, "failed")
      ; ("failed", -61, "queued") ]
  in
  (* an admin doesn't have to wait. what may have been submitted stays that way *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, expected) ->
        set
          (Printf.sprintf "state = '%s', detail = 'x', updated_at = %d" name
             (minutes_ago 0) ) ;
        let%lwt () = Kem_backfill.request_now ~did db in
        check row_testable (name ^ " for an admin") (expected, "", false)
          (row did) ;
        Lwt.return_unit )
      [ ("published", "queued")
      ; ("submitting", "submitting")
      ; ("skipped", "queued")
      ; ("failed", "queued") ]
  in
  check int "without asking the directory" 0 (List.length directory.requests) ;
  Lwt.return_unit

let rec until ?(tries = 1000) name condition =
  if condition () then Lwt.return_unit
  else if tries = 0 then fail ("never happened: " ^ name)
  else
    let%lwt () = Lwt_unix.sleep 0.01 in
    until ~tries:(tries - 1) name condition

let test_worker ~endpoint directory =
  let run () = Kem_backfill.run ~endpoint ~poll_interval:0.05 ~spacing:0. db in
  let has_state state did =
    let s, _, _ = row did in
    s = state
  in
  let names = ["a"; "b"; "c"] in
  let dids = List.map (new_account directory) names in
  let blocked =
    new_account directory "blocked" ~change:(fun op -> {op with services= []})
  in
  (* trouble with the directory pauses everything, once it's not just with one *)
  Directory.always directory Read (fun _ -> Directory.error 429 "slow down") ;
  let%lwt () =
    Lwt_list.iter_s (fun did -> Kem_backfill.request_now ~did db) dids
  in
  let start = Util.Time.now_ms () in
  let%lwt () =
    Lwt.pick
      [ run ()
      ; (let%lwt () =
           until "everything is paused" (fun () ->
               List.for_all
                 (fun did ->
                   let _, detail, _ = row did in
                   detail <> "" )
                 dids )
         in
         Lwt_unix.sleep 0.3 ) ]
  in
  check int "requests before the pause" 2 (List.length directory.requests) ;
  let next =
    sql "SELECT min(next_attempt_at) FROM kem_publication"
    |> List.hd |> List.hd |> int_of_string
  in
  check bool "for about a minute" true
    (next - start >= 59_000 && next - start < 80_000) ;
  (* after a restart, one at a time. requests from another process are noticed *)
  directory.intercept <- Directory.as_usual ;
  run_sql "UPDATE kem_publication SET next_attempt_at = 0" ;
  (* by an account that was deleted by hand *)
  run_sql
    "PRAGMA foreign_keys=OFF; INSERT INTO kem_publication (did, state, \
     next_attempt_at, updated_at) VALUES ('did:plc:gone', 'queued', 0, 0)" ;
  let late = new_account directory "late" in
  let%lwt () =
    Lwt.pick
      [ run ()
      ; (let%lwt () =
           until "all are published" (fun () ->
               List.for_all (has_state "published") dids )
         in
         run_sql
           (Printf.sprintf
              "INSERT INTO kem_publication (did, state, next_attempt_at, \
               updated_at) VALUES ('%s', 'queued', 0, 0), ('%s', 'queued', 1, \
               1)"
              blocked late ) ;
         until "the late ones are handled" (fun () ->
             has_state "skipped" blocked && has_state "published" late ) ) ]
  in
  let%lwt () = Lwt_list.iter_s (check_published directory) (late :: dids) in
  check int "submitted" 4 (Directory.count directory Submit) ;
  run_sql "DELETE FROM kem_publication" ;
  Lwt.return_unit

let test_did_web_keys ~endpoint:_ _ =
  let signing_key =
    Kleidos.K256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  let did = "did:web:web.invalid" in
  insert_actor ~signing_key ~did "web" ;
  let check_methods expected =
    let%lwt actor = get_actor did in
    let methods =
      Api.Account_.Identity.did_web_keys_json actor
      |> Yojson.Safe.from_string
      |> Yojson.Safe.Util.member "verificationMethod"
      |> Yojson.Safe.Util.convert_each (fun json ->
          match Id_resolver.Did.Document.verification_method_of_yojson json with
          | Ok {id; type'; controller; public_key_multibase} ->
              check string "type" "Multikey" type' ;
              check string "controller" did controller ;
              (id, "did:key:" ^ Option.get public_key_multibase)
          | Error e ->
              fail e )
    in
    check (list (pair string string)) "methods" expected methods ;
    Lwt.return_unit
  in
  let signing_method =
    (did ^ "#atproto", Plc.did_key_of_multikey signing_key)
  in
  let%lwt () = check_methods [signing_method] in
  let%lwt _ = Kem_backfill.generate_keys db in
  let%lwt held = held_key did in
  check_methods [signing_method; (did ^ "#atproto_kem", Option.get held)]

let () =
  at_exit (fun () ->
      List.iter
        (fun suffix ->
          try Sys.remove (db_path ^ suffix) with Sys_error _ -> () )
        [""; "-wal"; "-shm"] ) ;
  let test name f = (name, `Quick, with_directory f) in
  run "kem backfill"
    [ ( "accounts"
      , [ test "nothing else is changed" test_publish
        ; test "removed keys" test_removed
        ; test "owners with an operation" test_hold
        ] )
    ; ( "trouble"
      , [ test "unsafe directory" test_unsafe_directory
        ; test "owners' own changes" test_owners_changes
        ] )
    ; ( "requests"
      , [ test "first use of a space" test_request
        ; test "worker" test_worker
        ] )
    ; ( "keys"
      , [ test "did:web" test_did_web_keys
        ] ) ]
