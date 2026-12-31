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

(* accounts that have to be left alone *)
let test_obstacles ~endpoint directory =
  let deactivate did =
    run_sql
      (Printf.sprintf "UPDATE actors SET deactivated_at = 1 WHERE did = '%s'"
         did ) ;
    Lwt.return_unit
  in
  let nothing _ = Lwt.return_unit in
  let service endpoint (op : Plc.unsigned_operation_op) =
    { op with
      services=
        [("atproto_pds", {Plc.type'= "AtprotoPersonalDataServer"; endpoint})] }
  in
  let cases :
      ( string
      * obstacle
      * (Plc.unsigned_operation_op -> Plc.unsigned_operation_op)
      * (string -> unit Lwt.t) )
      list =
    [ ( "other-signing-key"
      , Moved
      , (fun op -> {op with verification_methods= [("atproto", new_did_key ())]})
      , nothing )
    ; ( "no-signing-key"
      , Moved
      , (fun op -> {op with verification_methods= []})
      , nothing )
    ; ("other-server", Moved, service "https://elsewhere.invalid", nothing)
    ; ( "similar-server"
      , Moved
      , service (Env.host_endpoint ^ ".example.invalid")
      , nothing )
    ; ("no-server", Moved, (fun op -> {op with services= []}), nothing)
    ; ( "foreign-key"
      , Foreign_key
      , (fun op ->
          { op with
            verification_methods=
              op.verification_methods @ [("atproto_kem", new_did_key ())] } )
      , nothing )
    ; ( "no-rotation-key"
      , No_rotation_key
      , (fun op -> {op with rotation_keys= [new_did_key ()]})
      , nothing )
    ; ("deactivated", Deactivated, Fun.id, deactivate)
    ; ( "asked-for-code"
      , Changing
      , Fun.id
      , fun did ->
          Auth_code.create ~purpose:Sign_plc_operation ~did
            ~ttl_ms:Util.Time.hour db
          |> Lwt.map ignore )
    ; ( "was-given-operation"
      , Changing
      , Fun.id
      , fun did -> Kem_backfill.hold_off ~did db ) ]
  in
  let check_blocked ~did name obstacle =
    let reason = Kem_backfill.obstacle_to_string obstacle in
    let before = Directory.log directory did in
    let%lwt found = inspect ~endpoint did in
    check string (name ^ " found") ("blocked: " ^ reason) found ;
    let%lwt outcome = publish ~endpoint did in
    check string (name ^ " outcome") ("obstructed: " ^ reason) outcome ;
    check row_testable (name ^ " recorded") ("skipped", reason, true) (row did) ;
    check bool (name ^ " untouched") true (before = Directory.log directory did) ;
    Lwt.return_unit
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, obstacle, change, prepare) ->
        let did = new_account directory name ~change in
        let%lwt () = prepare did in
        check_blocked ~did name obstacle )
      cases
  in
  let did = new_account directory "tombstoned" in
  Plc.sign_operation Env.rotation_key
    (Tombstone
       {type'= "plc_tombstone"; prev= (Directory.latest directory did).cid} )
  |> Plc.signed_operation_to_yojson
  |> Directory.append directory did ;
  let%lwt () = check_blocked ~did "tombstoned" Tombstoned in
  let signing_key =
    Kleidos.K256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  let insert did name =
    insert_actor ~signing_key ~did name ;
    did
  in
  let%lwt () =
    check_blocked "unregistered" Unregistered
      ~did:(insert "did:plc:unregistered" "unregistered")
  in
  let%lwt () =
    check_blocked "did:web" Did_web ~did:(insert "did:web:web.invalid" "web")
  in
  check int "submitted" 0 (Directory.count directory Submit) ;
  Lwt.return_unit

let test_corrupt_keys ~endpoint directory =
  let reason = "its keys in this server's database can't be read" in
  Lwt_list.iter_s
    (fun (name, column, value) ->
      let did = new_account directory name in
      run_sql
        (Printf.sprintf "UPDATE actors SET %s = '%s' WHERE did = '%s'" column
           value did ) ;
      let%lwt found = inspect ~endpoint did in
      check string (name ^ " found") ("refused: " ^ reason) found ;
      let%lwt outcome = publish ~endpoint did in
      check string (name ^ " outcome") ("rejected: " ^ reason) outcome ;
      check row_testable (name ^ " recorded") ("failed", reason, true) (row did) ;
      check int (name ^ " requests") 0 (List.length directory.requests) ;
      Lwt.return_unit )
    [ ("no-signing-key", "signing_key", "")
    ; ("bad-signing-key", "signing_key", "zzz")
    ; ("no-kem-key", "kem_key", "")
    ; ("bad-kem-key", "kem_key", "z42tbad!") ]

(* the same server written differently, and a key that's there already even though
   the account couldn't get one now *)
let test_not_obstacles ~endpoint directory =
  let did =
    new_account directory "same-server" ~change:(fun op ->
        { op with
          services=
            [ ( "atproto_pds"
              , { Plc.type'= "AtprotoPersonalDataServer"
                ; endpoint= String.uppercase_ascii Env.host_endpoint ^ "/" } )
            ] } )
  in
  let%lwt outcome = publish ~endpoint did in
  check string "same server" "done" outcome ;
  run_sql "UPDATE actors SET deactivated_at = 1" ;
  let%lwt () = Kem_backfill.hold_off ~did db in
  change directory did (fun op -> {op with rotation_keys= [new_did_key ()]}) ;
  let%lwt found = inspect ~endpoint did in
  check string "has its key" "listed" found ;
  Lwt.return_unit

(* the first accounts' operations, whose format has since changed *)
let test_legacy ~endpoint directory =
  let signing_key, signing_pubkey = Kleidos.K256.generate_keypair () in
  let signing_did_key = Kleidos.K256.pubkey_to_did_key signing_pubkey in
  let did = "did:plc:legacy" in
  let legacy service =
    `Assoc
      [ ("type", `String "create")
      ; ("signingKey", `String signing_did_key)
      ; ("recoveryKey", `String pds_key)
      ; ("handle", `String "legacy.invalid")
      ; ("service", `String service)
      ; ("prev", `Null)
      ; ("sig", `String "AAAA") ]
  in
  Directory.append directory did (legacy Env.hostname) ;
  insert_actor ~did "legacy"
    ~signing_key:(Kleidos.K256.privkey_to_multikey signing_key) ;
  let first = Directory.latest directory did in
  let%lwt outcome = publish ~endpoint did in
  check string "outcome" "done" outcome ;
  let%lwt () = check_published directory did in
  let%lwt held = held_key did in
  let op = latest directory did in
  check (option string) "follows it" (Some first.cid) op.prev ;
  check (list string) "rotation keys" [pds_key; signing_did_key]
    op.rotation_keys ;
  check
    (list (pair string string))
    "verification methods"
    [("atproto", signing_did_key); ("atproto_kem", Option.get held)]
    op.verification_methods ;
  check (list string) "aliases" ["at://legacy.invalid"] op.also_known_as ;
  check bool "services" true
    ( op.services
    = [ ( "atproto_pds"
        , {type'= "AtprotoPersonalDataServer"; endpoint= Env.host_endpoint} ) ]
    ) ;
  (* what handle changes use *)
  let%lwt log = Plc.get_audit_log ~endpoint did in
  check bool "readable for other updates" true (Result.is_ok log) ;
  let endpoint_of service =
    Yojson.Safe.Util.(
      Plc.normalize_legacy_operation (legacy service)
      |> member "services" |> member "atproto_pds" |> member "endpoint"
      |> to_string )
  in
  check string "http service" "http://x.invalid"
    (endpoint_of "http://x.invalid") ;
  check string "https service" "https://x.invalid"
    (endpoint_of "https://x.invalid") ;
  check bool "incomplete" true
    (Result.is_error
       (Plc.audit_log_operation_of_yojson
          (`Assoc [("type", `String "create"); ("handle", `Int 1)]) ) ) ;
  Lwt.return_unit

(* histories that can't be built on *)
let test_unreadable ~endpoint directory =
  let did = new_account directory "alice" in
  let%lwt _ = Kem_backfill.generate_keys db in
  let entry = Directory.latest directory did in
  let with_field name value =
    match entry.operation with
    | `Assoc fields ->
        `Assoc ((name, value) :: List.remove_assoc name fields)
    | _ ->
        fail "expected an object"
  in
  let try_answer name expected answer =
    Directory.always directory Read (fun _ -> answer) ;
    let%lwt found = inspect ~endpoint did in
    check string name expected found ;
    let%lwt _ = publish ~endpoint did in
    check int (name ^ " submitted") 0 (Directory.count directory Submit) ;
    Lwt.return_unit
  in
  let try_operation name expected operation =
    Hashtbl.replace directory.logs did [] ;
    Directory.append directory did operation ;
    let answer = Directory.read directory did in
    let%lwt () = try_answer name expected answer in
    let state, _, _ = row did in
    check string (name ^ " recorded") "failed" state ;
    Lwt.return_unit
  in
  let refused reason =
    "refused: the account's audit log in the PLC directory can't be read: "
    ^ reason
  in
  let unknown =
    refused
      "the latest operation has fields this PDS doesn't support, or doesn't \
       match its CID"
  in
  let%lwt () =
    try_operation "unknown field" unknown (with_field "new" (`String "x"))
  in
  let%lwt () =
    try_operation "unknown field in a service" unknown
      (with_field "services"
         (`Assoc
            [ ( "atproto_pds"
              , `Assoc
                  [ ("type", `String "AtprotoPersonalDataServer")
                  ; ("endpoint", `String Env.host_endpoint)
                  ; ("new", `String "x") ] ) ] ) )
  in
  let%lwt () =
    try_operation "unknown type"
      (refused "unexpected operation type plc_new")
      (with_field "type" (`String "plc_new"))
  in
  Hashtbl.replace directory.logs did [{entry with cid= Directory.cid_of `Null}] ;
  let%lwt () = try_answer "wrong cid" unknown (Directory.read directory did) in
  let%lwt () =
    try_answer "no operations" (refused "there are no operations") (200, "[]")
  in
  let%lwt () =
    try_answer "not json" "unavailable: the PLC directory returned invalid JSON"
      (200, "<html></html>")
  in
  let%lwt () =
    try_answer "maintenance page"
      "unavailable: the PLC directory returned HTTP 503" (503, "<html></html>")
  in
  let%lwt () =
    try_answer "overloaded"
      "unavailable: the PLC directory returned an error: slow down (HTTP 429)"
      (Directory.error 429 "slow down")
  in
  (* an operation that was undone doesn't count *)
  directory.intercept <- Directory.as_usual ;
  Hashtbl.replace directory.logs did [entry] ;
  rename directory did "undone.invalid" ;
  Hashtbl.replace directory.logs did
    [{(Directory.latest directory did) with nullified= true}; entry] ;
  let%lwt outcome = publish ~endpoint did in
  check string "after an undone operation" "done" outcome ;
  check (option string) "follows the current one" (Some entry.cid)
    (latest directory did).prev ;
  check_published ~operations:3 ~already_undone:1 directory did

let lost = (504, "<html>timeout</html>")

(* the ways to be interrupted, after each of which starting over has to work *)
let test_interrupted ~endpoint directory =
  let resume ?(state = "submitting") did =
    let%lwt () = Kem_backfill.request_now ~did db in
    run_sql
      (Printf.sprintf "UPDATE kem_publication SET state = '%s' WHERE did = '%s'"
         state did ) ;
    process ~endpoint did
  in
  (* stopped right before submitting *)
  let did = new_account directory "before" in
  let%lwt _ = Kem_backfill.generate_keys db in
  let%lwt outcome = resume did in
  check string "before submitting" "done" outcome ;
  let%lwt () = check_published directory did in
  (* stopped while the operation was on its way *)
  let did = new_account directory "after" in
  let%lwt _ = Kem_backfill.generate_keys db in
  let%lwt held = held_key did in
  let add_held_key () =
    change directory did (fun op ->
        { op with
          verification_methods=
            op.verification_methods @ [("atproto_kem", Option.get held)] } )
  in
  add_held_key () ;
  let submitted = Directory.count directory Submit in
  let%lwt outcome = resume did in
  check string "after submitting" "done" outcome ;
  let%lwt () = check_published directory did in
  check int "not submitted again" submitted (Directory.count directory Submit) ;
  (* the owner did it, so it's been announced already *)
  run_sql "DELETE FROM firehose" ;
  let%lwt outcome = resume ~state:"queued" did in
  check string "by the owner" "done" outcome ;
  check int "not announced again" 0 (events did) ;
  Lwt.return_unit

let test_uncertain_answers ~endpoint directory =
  let try_once ?(submitted = 1) ?(state = "submitting") name request answer
      ~expected =
    let did = new_account directory name in
    let before = Directory.count directory Submit in
    Directory.on directory request answer ;
    let%lwt outcome = publish ~endpoint did in
    check string name expected outcome ;
    let recorded, detail, is_finished = row did in
    check string (name ^ " can continue") state recorded ;
    check bool (name ^ " says why") true (detail <> "" && not is_finished) ;
    check int (name ^ " not announced") 0 (events did) ;
    directory.intercept <- Directory.as_usual ;
    let%lwt outcome = process ~endpoint did in
    check string (name ^ " afterwards") "done" outcome ;
    check int (name ^ " submitted") submitted
      (Directory.count directory Submit - before) ;
    check_published directory did
  in
  let postponed = "postponed for everyone: " in
  let%lwt () =
    try_once "accepted-but-lost" Submit
      (fun answer ->
        ignore (answer ()) ;
        lost )
      ~expected:(postponed ^ "the PLC directory returned HTTP 504")
  in
  let%lwt () =
    try_once "not-accepted" Submit
      (fun _ -> Directory.error 429 "slow down")
      ~submitted:2
      ~expected:
        (postponed ^ "the PLC directory returned an error: slow down (HTTP 429)")
  in
  let%lwt () =
    try_once "unavailable-at-first" Read
      (fun _ -> lost)
      ~state:"queued"
      ~expected:(postponed ^ "the PLC directory returned HTTP 504")
  in
  let%lwt () =
    try_once "unavailable-at-the-second-look" Read_last
      (fun _ -> lost)
      ~state:"queued"
      ~expected:(postponed ^ "the PLC directory returned HTTP 504")
  in
  (* something on the way sends it again, and we only see the second answer *)
  let did = new_account directory "sent-twice" in
  Directory.on directory Submit (fun answer ->
      ignore (answer ()) ;
      answer () ) ;
  let%lwt outcome = publish ~endpoint did in
  check string "sent twice" "done" outcome ;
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

(* a key that isn't ours is only replaced if an admin says so *)
let test_replaced ~endpoint directory =
  let foreign = Kem_backfill.obstacle_to_string Foreign_key in
  let with_key key (op : Plc.unsigned_operation_op) =
    { op with
      verification_methods=
        ("atproto_kem", key)
        :: List.remove_assoc "atproto_kem" op.verification_methods }
  in
  let check_left_alone ?permission ?(reason = foreign) name did =
    let operations = List.length (Directory.log directory did) in
    let%lwt outcome = publish ?permission ~endpoint did in
    check string name ("obstructed: " ^ reason) outcome ;
    check int (name ^ ", untouched") operations
      (List.length (Directory.log directory did)) ;
    Lwt.return_unit
  in
  (* the main database was replaced with one from before the key was made *)
  let did =
    new_account directory "alice" ~change:(fun op ->
        { op with
          rotation_keys= [new_did_key (); pds_key]
        ; verification_methods= ("a", new_did_key ()) :: op.verification_methods
        } )
  in
  let%lwt _ = publish ~endpoint did in
  let earlier = published_key directory did in
  let before = latest directory did in
  run_sql
    (Printf.sprintf
       "UPDATE actors SET kem_key = NULL WHERE did = '%s'; DELETE FROM \
        kem_publication WHERE did = '%s'; DELETE FROM firehose"
       did did ) ;
  let%lwt found = inspect ~endpoint did in
  check string "found" ("blocked: " ^ foreign) found ;
  let%lwt () = check_left_alone "by using a space" did in
  let%lwt () =
    check_left_alone ~permission:Restore "only allowed to put one back" did
  in
  let%lwt outcome = publish ~permission:Replace ~endpoint did in
  check string "replaced" "done" outcome ;
  let%lwt () = check_published ~operations:3 directory did in
  check bool "another key" true (published_key directory did <> earlier) ;
  let after = latest directory did in
  let others (op : Plc.signed_operation_op) =
    List.remove_assoc "atproto_kem" op.verification_methods |> List.sort compare
  in
  check
    (list (pair string string))
    "the other keys are the same" (others before) (others after) ;
  check int "one of each"
    (List.length before.verification_methods)
    (List.length after.verification_methods) ;
  check (list string) "the same rotation keys" before.rotation_keys
    after.rotation_keys ;
  check (list string) "the same names" before.also_known_as after.also_known_as ;
  check bool "the same services" true (before.services = after.services) ;
  (* only once *)
  change directory did (with_key (new_did_key ())) ;
  let%lwt () = check_left_alone "changed again" did in
  (* also while we don't know yet that it worked *)
  Directory.on directory Submit (fun answer ->
      ignore (answer ()) ;
      Directory.error 502 "Bad Gateway" ) ;
  let%lwt outcome = publish ~permission:Replace ~endpoint did in
  check string "uncertain"
    "postponed for everyone: the PLC directory returned an error: Bad Gateway \
     (HTTP 502)"
    outcome ;
  change directory did (with_key (new_did_key ())) ;
  let operations = List.length (Directory.log directory did) in
  let%lwt outcome = process ~endpoint did in
  check string "changed before we knew" ("obstructed: " ^ foreign) outcome ;
  check int "and left alone" operations
    (List.length (Directory.log directory did)) ;
  (* the permission stays for as long as nothing was sent *)
  Directory.on directory Read_last (fun _ -> lost) ;
  let%lwt _ = publish ~permission:Replace ~endpoint did in
  directory.intercept <- Directory.as_usual ;
  let%lwt outcome = process ~endpoint did in
  check string "tried again" "done" outcome ;
  (* it doesn't cover anything else *)
  change directory did (fun op ->
      { op with
        verification_methods=
          List.remove_assoc "atproto_kem" op.verification_methods } ) ;
  let%lwt () =
    check_left_alone ~permission:Replace
      ~reason:(Kem_backfill.obstacle_to_string Removed)
      "removed" did
  in
  let refuse name change obstacle =
    let did =
      new_account directory name ~change:(fun op ->
          change (with_key (new_did_key ()) op) )
    in
    let%lwt _ = Kem_backfill.generate_keys db in
    check_left_alone ~permission:Replace
      ~reason:(Kem_backfill.obstacle_to_string obstacle)
      name did
  in
  let%lwt () =
    refuse "elsewhere"
      (fun op ->
        { op with
          services=
            [ ( "atproto_pds"
              , { type'= "AtprotoPersonalDataServer"
                ; endpoint= "https://elsewhere.invalid" } ) ] } )
      Moved
  in
  let%lwt () =
    refuse "another-signing-key"
      (fun op ->
        { op with
          verification_methods=
            ("atproto", new_did_key ())
            :: List.remove_assoc "atproto" op.verification_methods } )
      Moved
  in
  refuse "not-ours-to-change"
    (fun op -> {op with rotation_keys= [new_did_key ()]})
    Unreplaceable_key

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

let test_refused ~endpoint directory =
  let did = new_account directory "alice" in
  let refusal _ = Directory.error 400 "Too many verification methods" in
  Directory.always directory Submit refusal ;
  let%lwt outcome = publish ~endpoint did in
  let reason =
    "the PLC directory returned an error: Too many verification methods (HTTP \
     400)"
  in
  check string "refused" ("rejected: " ^ reason) outcome ;
  check row_testable "recorded" ("failed", reason, true) (row did) ;
  check int "tried once" 1 (Directory.count directory Submit) ;
  check int "not announced" 0 (events did) ;
  (* a refusal that isn't one *)
  Directory.always directory Submit (fun answer ->
      ignore (answer ()) ;
      refusal () ) ;
  let%lwt outcome = publish ~endpoint did in
  check string "accepted after all" "done" outcome ;
  check_published directory did

(* the owner changes something at the worst moment *)
let test_late_changes ~endpoint directory =
  let try_change name request =
    let did = new_account directory name in
    let%lwt _ = Kem_backfill.generate_keys db in
    Directory.on directory request (fun answer ->
        rename directory did "renamed.invalid" ;
        answer () ) ;
    let%lwt outcome = publish ~endpoint did in
    check string name "done" outcome ;
    check (list string) (name ^ " kept") ["at://renamed.invalid"]
      (latest directory did).also_known_as ;
    check_published ~operations:3 directory did
  in
  let%lwt () = try_change "before-the-second-look" Read_last in
  let%lwt () = try_change "after-the-second-look" Submit in
  (* moving away at that moment *)
  let did = new_account directory "leaving" in
  Directory.on directory Submit (fun answer ->
      change directory did (fun op ->
          {op with verification_methods= [("atproto", new_did_key ())]} ) ;
      answer () ) ;
  let%lwt outcome = publish ~endpoint did in
  check string "moved"
    ("obstructed: " ^ Kem_backfill.obstacle_to_string Moved)
    outcome ;
  check int "moved without a key" 2 (List.length (Directory.log directory did)) ;
  (* gives up at some point *)
  let did = new_account directory "restless" in
  let before = Directory.count directory Submit in
  let renames = ref 0 in
  Directory.always directory Submit (fun answer ->
      incr renames ;
      rename directory did (Printf.sprintf "renamed%d.invalid" !renames) ;
      answer () ) ;
  let%lwt outcome = publish ~endpoint did in
  check string "keeps changing"
    "postponed: the account's identity keeps changing" outcome ;
  check int "tries" 3 (Directory.count directory Submit - before) ;
  check (option string) "no key" None (published_key directory did) ;
  Lwt.return_unit

(* another update by this server has to finish first *)
let test_update_lock ~endpoint directory =
  let did = new_account directory "alice" in
  let started, start = Lwt.wait () in
  let finished, finish = Lwt.wait () in
  let update =
    Plc.with_update_lock did (fun () ->
        Lwt.wakeup start () ;
        let%lwt () = finished in
        rename directory did "renamed.invalid" ;
        Lwt.return_unit )
  in
  let%lwt () = started in
  let publishing = publish ~endpoint did in
  let%lwt () = Lwt_unix.sleep 0.1 in
  check int "waits" 0 (List.length directory.requests) ;
  Lwt.wakeup finish () ;
  let%lwt () = update in
  let%lwt outcome = publishing in
  check string "outcome" "done" outcome ;
  check (list string) "kept" ["at://renamed.invalid"]
    (latest directory did).also_known_as ;
  let%lwt () = check_published ~operations:3 directory did in
  (* handle changes wait for it too *)
  let handle = "robert." ^ Env.hostname in
  let requests = List.length directory.requests in
  let%lwt renaming =
    Plc.with_update_lock did (fun () ->
        let renaming =
          Identity_util.update_handle ~plc_endpoint:endpoint ~did ~handle db
        in
        let%lwt () = Lwt_unix.sleep 0.1 in
        check int "a handle change waits" requests
          (List.length directory.requests) ;
        Lwt.return [renaming] )
  in
  let%lwt renamed = List.hd renaming in
  check (result unit string) "renamed" (Ok ())
    (Result.map_error Identity_util.update_handle_error_to_string renamed) ;
  check string "new handle" ("at://" ^ handle)
    (List.hd (latest directory did).also_known_as) ;
  let%lwt held = held_key did in
  check (option string) "still has the key" held (published_key directory did) ;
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
       "Failed to submit operation. Another operation was submitted to the PLC \
        directory at the same time, and this one would replace it. Check the \
        latest operation in the PLC directory before you try again." )
    result ;
  check int "their change is still there" 0 (undone directory did) ;
  let%lwt result = submit reloaded in
  check outcome "again" (Ok ()) result ;
  let%lwt held = held_key did in
  check (option string) "still has the key" held (published_key directory did) ;
  Lwt.return_unit

(* an operation of the owner's own that they submit here *)
let test_submit_during_publication ~endpoint directory =
  let did = new_account directory "alice" in
  let submit operation =
    Lwt.catch
      (fun () ->
        let%lwt () =
          Api.Identity.SubmitPlcOperation.submit ~endpoint ~did operation db
        in
        Lwt.return "ok" )
      (function
        | Errors.InvalidRequestError (_, message) ->
            Lwt.return message
        | exn ->
            Lwt.reraise exn )
  in
  let make () =
    let {cid; _} : Directory.entry = Directory.latest directory did in
    let op = latest directory did in
    match
      sign
        { type'= op.type'
        ; rotation_keys= op.rotation_keys
        ; verification_methods= op.verification_methods
        ; also_known_as= op.also_known_as @ ["at://mine.invalid"]
        ; services= op.services
        ; prev= Some cid }
    with
    | Operation op ->
        op
    | Tombstone _ ->
        fail "expected a regular operation"
  in
  let%lwt _ = Kem_backfill.generate_keys db in
  let%lwt result = submit (make ()) in
  check string "without a published key" "ok" result ;
  let operation = make () in
  let submitting = ref None in
  (* that's right before the key is submitted *)
  Directory.on directory Read_last (fun answer ->
      submitting := Some (submit operation) ;
      answer () ) ;
  let%lwt outcome = publish ~endpoint did in
  check string "published" "done" outcome ;
  let%lwt result = Option.get !submitting in
  check string "during that" Plc.removes_kem_key result ;
  let%lwt () = check_published ~operations:3 directory did in
  let%lwt result = submit (make ()) in
  check string "made after it" "ok" result ;
  check int "nothing undone" 0 (undone directory did) ;
  Lwt.return_unit

(* another program can lock the database for longer than we wait for it *)
let test_locked_database ~endpoint directory =
  let set_timeout ms =
    Util.Sqlite.use_pool db (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        C.find
          Caqti_request.Infix.(
            Caqti_type.(unit ->! int)
              ~oneshot:true
              (Printf.sprintf "PRAGMA busy_timeout = %d" ms) )
          () )
  in
  let did = new_account directory "alice" in
  let%lwt _ = Kem_backfill.generate_keys db in
  let locking = Sqlite3.db_open db_path in
  let exec query = Sqlite3.Rc.check (Sqlite3.exec locking query) in
  let%lwt _ = set_timeout 200 in
  let%lwt () = Kem_backfill.request_now ~did db in
  Directory.on directory Read_last (fun answer ->
      exec "BEGIN IMMEDIATE" ;
      Lwt.async (fun () ->
          let%lwt () = Lwt_unix.sleep 0.3 in
          exec "ROLLBACK" ; Lwt.return_unit ) ;
      answer () ) ;
  let%lwt outcome = process ~endpoint did in
  check string "outcome"
    "postponed: another program is keeping the database locked" outcome ;
  let state, detail, _ = row did in
  check (pair string string) "recorded"
    ("queued", "another program is keeping the database locked")
    (state, detail) ;
  check int "nothing submitted" 0 (Directory.count directory Submit) ;
  exec "BEGIN IMMEDIATE" ;
  let%lwt explained =
    match%lwt Kem_backfill.request_now ~did db with
    | () ->
        Lwt.return_none
    | exception exn ->
        Lwt.return (Util.Sqlite.explain_error exn)
  in
  exec "ROLLBACK" ;
  close locking ;
  check (option string) "explained"
    (Some "another program is keeping the database locked") explained ;
  check (option string) "something else" None
    (Util.Sqlite.explain_error Not_found) ;
  let%lwt _ = set_timeout 5000 in
  let%lwt outcome = publish ~endpoint did in
  check string "later" "done" outcome ;
  check_published directory did

let test_withdrawn ~endpoint directory =
  let withdraw did = Kem_backfill.withdraw ~did db in
  let did = new_account directory "alice" in
  let%lwt () = Kem_backfill.request_now ~did db in
  let%lwt withdrawn = withdraw did in
  check bool "in time" true withdrawn ;
  let%lwt withdrawn = withdraw did in
  check bool "nothing to withdraw" false withdrawn ;
  let%lwt outcome = process ~endpoint did in
  check string "ignored" "withdrawn" outcome ;
  check int "no requests" 0 (List.length directory.requests) ;
  (* while the directory is being asked *)
  Directory.on directory Read (fun answer ->
      run_sql "DELETE FROM kem_publication" ;
      answer () ) ;
  let%lwt outcome = publish ~endpoint did in
  check string "during the first look" "withdrawn" outcome ;
  check int "nothing submitted" 0 (Directory.count directory Submit) ;
  (* too late *)
  Directory.on directory Submit (fun answer ->
      let row = row did in
      check row_testable "about to submit" ("submitting", "", false) row ;
      check bool "too late" true
        ( sql "DELETE FROM kem_publication WHERE state = 'queued' RETURNING did"
        = [] ) ;
      answer () ) ;
  let%lwt outcome = publish ~endpoint did in
  check string "too late" "done" outcome ;
  let%lwt () = check_published directory did in
  (* what there was before is still known, whatever the attempt came to *)
  let did = new_account directory "carol" in
  let refuse _ = Directory.error 400 "no" in
  Directory.always directory Submit refuse ;
  let%lwt _ = publish ~endpoint did in
  let failed = row did in
  let%lwt earlier = Kem_backfill.get ~did db in
  let give_up () =
    let%lwt () = Kem_backfill.request_now ~did db in
    let%lwt withdrawn = Kem_backfill.withdraw ?earlier ~did db in
    check bool "put back" true withdrawn ;
    check row_testable "failed before" failed (row did) ;
    let%lwt now = Kem_backfill.get ~did db in
    check bool "all of it" true (now = earlier) ;
    Lwt.return_unit
  in
  let%lwt () = give_up () in
  let%lwt outcome = process ~endpoint did in
  check string "not due" "withdrawn" outcome ;
  let put_back_during answer =
    Directory.on directory Read (fun as_usual ->
        run_sql
          "UPDATE kem_publication SET state = 'failed', next_attempt_at = NULL \
           WHERE state = 'queued'" ;
        answer as_usual ) ;
    let submitted = Directory.count directory Submit in
    let%lwt () = Kem_backfill.request_now ~did db in
    let%lwt _ = process ~endpoint did in
    let state, _, is_finished = row did in
    check (pair string bool) "stays that way" ("failed", true)
      (state, is_finished) ;
    check int "not submitted" submitted (Directory.count directory Submit) ;
    Lwt.return_unit
  in
  let%lwt () = put_back_during (fun answer -> answer ()) in
  let%lwt () =
    put_back_during (fun _ -> Directory.error 503 "Service Unavailable")
  in
  let%lwt () = put_back_during (fun _ -> Directory.error 404 "unknown") in
  directory.intercept <- Directory.as_usual ;
  (* the account goes away *)
  let did = new_account directory "bob" in
  Directory.on directory Read (fun answer ->
      run_sql (Printf.sprintf "DELETE FROM actors WHERE did = '%s'" did) ;
      answer () ) ;
  let%lwt outcome = publish ~endpoint did in
  check string "deleted" "withdrawn" outcome ;
  check row_testable "forgotten" ("none", "", true) (row did) ;
  check (option string) "no key" None (published_key directory did) ;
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

(* trouble with one account only slows down the others *)
let test_worker_with_bad_account ~endpoint directory =
  let bad = new_account directory "bad" in
  let good = List.map (new_account directory) ["a"; "b"; "c"] in
  let ask did ~attempts =
    run_sql
      (Printf.sprintf
         "INSERT INTO kem_publication (did, state, attempts, next_attempt_at, \
          updated_at) VALUES ('%s', 'queued', %d, 0, 0)"
         did attempts )
  in
  Directory.always directory Read (fun as_usual ->
      match directory.requests with
      | (_, did) :: _ when did = bad ->
          Directory.error 500 "Internal Server Error"
      | _ ->
          as_usual () ) ;
  let tries () =
    List.length (List.filter (fun (_, did) -> did = bad) directory.requests)
  in
  let is_published did =
    let state, _, _ = row did in
    state = "published"
  in
  let run_until what condition =
    Lwt.pick
      [ Kem_backfill.run ~endpoint ~poll_interval:0.05 ~spacing:0. db
      ; until what condition ]
  in
  (* it's the first one, and doesn't delay the others *)
  ask bad ~attempts:0 ;
  List.iter (ask ~attempts:1) (List.take 2 good) ;
  let%lwt () =
    run_until "the others are published" (fun () ->
        List.for_all is_published (List.take 2 good) )
  in
  check int "tried once" 1 (tries ()) ;
  (* the same if it's the only one that's left, however often it was tried *)
  let last = List.nth good 2 in
  let again () =
    run_sql
      (Printf.sprintf
         "UPDATE kem_publication SET next_attempt_at = 0 WHERE did = '%s'" bad )
  in
  let%lwt () =
    run_until "one that's asked for later is published" (fun () ->
        let state, _, _ = row last in
        if tries () < 5 then again ()
        else if state = "none" then ask last ~attempts:0 ;
        state = "published" )
  in
  Lwt_list.iter_s (check_published directory) good

(* nothing waits for the clock to get back to where it was *)
let test_worker_with_wrong_clock ~endpoint directory =
  let did = new_account directory "alice" in
  let run_for seconds =
    Lwt.pick
      [ Kem_backfill.run ~endpoint ~poll_interval:0.05 ~spacing:0. db
      ; Lwt_unix.sleep seconds ]
  in
  let due_in minutes =
    run_sql
      (Printf.sprintf
         "INSERT OR REPLACE INTO kem_publication (did, state, attempts, \
          next_attempt_at, updated_at) VALUES ('%s', 'queued', 7, %d, 0)"
         did
         (Util.Time.now_ms () + (minutes * Util.Time.minute)) )
  in
  due_in 60 ;
  let%lwt () = run_for 0.3 in
  check int "in an hour" 0 (List.length directory.requests) ;
  due_in 61 ;
  let%lwt () = run_for 0.3 in
  check_published directory did

let test_fold_accounts ~endpoint:_ directory =
  let names = List.init 5 string_of_int in
  let dids =
    List.map (fun name -> new_account directory ("user" ^ name)) names
    |> List.sort compare
  in
  let collect limit =
    Kem_backfill.fold_accounts
      (fun found (actor : Data_store.Types.actor) ->
        let found = actor.did :: found in
        Lwt.return
          (if List.length found = limit then `Stop found else `Continue found) )
      [] db
    |> Lwt.map List.rev
  in
  let%lwt all = collect 100 in
  check (list string) "all of them" dids all ;
  let%lwt some = collect 3 in
  check (list string) "until it's told to stop"
    (List.filteri (fun i _ -> i < 3) dids)
    some ;
  Lwt.return_unit

let test_retry_delay () =
  check (list int) "minutes"
    [1; 1; 2; 4; 32; 60; 60; 60]
    (List.map
       (fun attempts -> Kem_backfill.retry_delay ~attempts / Util.Time.minute)
       [0; 1; 2; 3; 6; 7; 100; max_int] )

let test_pause () =
  check (list int) "minutes" [0; 0; 1; 2; 4; 5; 5; 5]
    (List.map
       (fun accounts -> Kem_backfill.pause ~accounts / Util.Time.minute)
       [0; 1; 2; 3; 4; 5; 100; max_int] )

let test_generate ~endpoint:_ directory =
  let first = new_account directory "first" in
  let%lwt () = Kem_backfill.generate_keys db |> Lwt.map (check int "one" 1) in
  let%lwt before = held_key first in
  (* more than are looked up at once *)
  let count = 250 in
  List.init count (fun i ->
      Printf.sprintf
        "('did:plc:many%d', 'many%d.invalid', 'many%d@example.invalid', '', \
         '', '[]', 0, %s)"
        i i i
        (if i mod 2 = 0 then "NULL" else "1") )
  |> String.concat ", "
  |> ( ^ )
       "INSERT INTO actors (did, handle, email, password_hash, signing_key, \
        preferences, created_at, deactivated_at) VALUES "
  |> run_sql ;
  let%lwt made = Kem_backfill.generate_keys db in
  check int "the others" count made ;
  let%lwt made = Kem_backfill.generate_keys db in
  check int "again" 0 made ;
  let%lwt after = held_key first in
  check (option string) "never replaced" before after ;
  check
    (list (list string))
    "all different"
    [[string_of_int (count + 1); string_of_int (count + 1)]]
    (sql "SELECT count(kem_key), count(DISTINCT kem_key) FROM actors") ;
  check int "nothing was published" 0 (List.length directory.requests) ;
  check
    (list (list string))
    "nothing was asked for" []
    (sql "SELECT did FROM kem_publication") ;
  Lwt.return_unit

let test_backup ~endpoint:_ directory =
  (* the wal is emptied when the last connection is closed, which the pool does now
     and then *)
  let keep_wal = Sqlite3.db_open db_path in
  ignore (Sqlite3.exec keep_wal "SELECT count(*) FROM actors") ;
  let missing path =
    Kem_backfill.missing_from_backup ~path db
    |> Lwt.map
         (Result.map
            (List.map (fun (actor : Data_store.Types.actor) -> actor.handle)) )
  in
  let accounts = result (list string) string in
  let _ = new_account directory "alice" in
  let _ = new_account directory "bob" in
  let dir = Filename.temp_dir "pegasus-kem-backup" " 100%?#x" in
  let copy = Filename.concat dir "copy.db" in
  let take_copy () =
    if Sys.file_exists copy then Sys.remove copy ;
    run_sql (Printf.sprintf "VACUUM INTO '%s'" copy)
  in
  take_copy () ;
  let%lwt none = missing copy in
  check accounts "no keys yet" (Ok []) none ;
  let%lwt _ = Kem_backfill.generate_keys db in
  let%lwt both = missing copy in
  check
    (result (slist string compare) string)
    "made before the keys"
    (Ok ["alice.invalid"; "bob.invalid"])
    both ;
  take_copy () ;
  let%lwt none = missing copy in
  check accounts "complete" (Ok []) none ;
  run_sql ~path:copy
    "UPDATE actors SET kem_key = 'x' WHERE handle = 'bob.invalid'" ;
  let%lwt bob = missing copy in
  check accounts "other key" (Ok ["bob.invalid"]) bob ;
  check (list string) "nothing left behind" ["copy.db"]
    (Array.to_list (Sys.readdir dir)) ;
  (* copied as it is, with the latest changes in another file *)
  Sys.remove copy ;
  let copy_file suffix =
    let contents =
      In_channel.with_open_bin (db_path ^ suffix) In_channel.input_all
    in
    Out_channel.with_open_bin (copy ^ suffix) (fun file ->
        Out_channel.output_string file contents )
  in
  let%lwt checkpointed = Util.Sqlite.checkpoint db in
  check bool "checkpointed" true checkpointed ;
  let carol = new_account directory "carol" in
  let%lwt _ = Kem_backfill.generate_keys db in
  copy_file "" ;
  let%lwt only = missing copy in
  check accounts "without its wal" (Ok ["carol.invalid"]) only ;
  copy_file "-wal" ;
  let%lwt none = missing copy in
  check accounts "with its wal" (Ok []) none ;
  let link = Filename.concat dir "link.db" in
  Unix.symlink copy link ;
  let%lwt none = missing link in
  check accounts "link to it" (Ok []) none ;
  Sys.remove link ;
  if Sys.file_exists (copy ^ "-shm") then Sys.remove (copy ^ "-shm") ;
  Unix.chmod dir 0o500 ;
  let%lwt unreadable = missing copy in
  Unix.chmod dir 0o700 ;
  check accounts "in a read-only folder"
    (* root can write to it anyway *)
    ( if Unix.geteuid () = 0 then Ok []
      else
        Error
          "it has a -wal file, which can't be read in a read-only folder. Copy \
           both files to another folder first." )
    unreadable ;
  let%lwt held = held_key carol in
  check bool "has a key" true (held <> None) ;
  (* like an s3 backup that's been downloaded *)
  Array.iter
    (fun file -> Sys.remove (Filename.concat dir file))
    (Sys.readdir dir) ;
  let%lwt damage =
    Util.Sqlite.copy (Util.Sqlite.uri_of_file db_path) ~file:copy
  in
  check (option string) "not damaged" None damage ;
  (* macos keeps these, but only the database is uploaded *)
  List.iter
    (fun suffix -> try Sys.remove (copy ^ suffix) with Sys_error _ -> ())
    ["-wal"; "-shm"] ;
  let%lwt none = missing copy in
  check accounts "from a backup" (Ok []) none ;
  let _ = new_account directory "dave" in
  let%lwt _ = Kem_backfill.generate_keys db in
  let%lwt dave = missing copy in
  check accounts "older backup" (Ok ["dave.invalid"]) dave ;
  check (list string) "nothing left behind either" ["copy.db"]
    (Array.to_list (Sys.readdir dir)) ;
  close keep_wal ;
  Array.iter
    (fun file -> Sys.remove (Filename.concat dir file))
    (Sys.readdir dir) ;
  let write contents =
    Out_channel.with_open_bin copy (fun file ->
        Out_channel.output_string file contents )
  in
  let is_error name path =
    let%lwt result = missing path in
    check bool name true (Result.is_error result) ;
    Lwt.return_unit
  in
  write "" ;
  let%lwt () = is_error "empty" copy in
  write (String.make 5000 'x') ;
  let%lwt () = is_error "not a database" copy in
  Sys.remove copy ;
  let%lwt () = is_error "no file" copy in
  check bool "none was made" false (Sys.file_exists copy) ;
  Sys.rmdir dir ;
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

let test_key_lock () =
  let locks = Util.Keyed_lock.create () in
  let order = ref [] in
  let step name = order := name :: !order in
  let hold name key =
    Util.Keyed_lock.with_lock locks key (fun () ->
        step (name ^ " starts") ;
        let%lwt () = Lwt_unix.sleep 0.02 in
        step (name ^ " ends") ;
        Lwt.return_unit )
  in
  Lwt_main.run
    (let all = Lwt_list.iter_p (fun (name, key) -> hold name key) in
     let%lwt () = all [("a", "x"); ("b", "x"); ("c", "x")] in
     check (list string) "one at a time"
       ["a starts"; "a ends"; "b starts"; "b ends"; "c starts"; "c ends"]
       (List.rev !order) ;
     order := [] ;
     let%lwt () = all [("a", "x"); ("b", "y")] in
     check (list string) "others don't wait" ["a starts"; "b starts"]
       (List.take 2 (List.rev !order)) ;
     let%lwt () =
       match%lwt
         Util.Keyed_lock.with_lock locks "x" (fun () -> failwith "oops")
       with
       | () ->
           fail "expected an exception"
       | exception Failure _ ->
           Lwt.return_unit
     in
     check int "nothing left behind" 0 (Hashtbl.length locks) ;
     hold "a" "x" )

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
        ; test "accounts to leave alone" test_obstacles
        ; test "accounts that only look like that" test_not_obstacles
        ; test "removed keys" test_removed
        ; test "replaced keys" test_replaced
        ; test "owners with an operation" test_hold
        ; test "corrupt keys" test_corrupt_keys
        ; test "legacy operations" test_legacy
        ; test "unreadable histories" test_unreadable ] )
    ; ( "trouble"
      , [ test "interrupted" test_interrupted
        ; test "uncertain answers" test_uncertain_answers
        ; test "unsafe directory" test_unsafe_directory
        ; test "refused" test_refused
        ; test "late changes" test_late_changes
        ; test "other updates" test_update_lock
        ; test "owners' own changes" test_owners_changes
        ; test "submitted during a publication" test_submit_during_publication
        ; test "locked database" test_locked_database
        ; test "withdrawn" test_withdrawn ] )
    ; ( "requests"
      , [ test "first use of a space" test_request
        ; test "worker" test_worker
        ; test "worker with a bad account" test_worker_with_bad_account
        ; test "worker with a wrong clock" test_worker_with_wrong_clock
        ; ("retry delay", `Quick, test_retry_delay)
        ; ("pause", `Quick, test_pause) ] )
    ; ( "keys"
      , [ test "generate" test_generate
        ; test "every account" test_fold_accounts
        ; test "check a backup" test_backup
        ; test "did:web" test_did_web_keys
        ; ("key lock", `Quick, test_key_lock) ] ) ]
