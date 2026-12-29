open Alcotest
open Pegasus

let user_db_path = Util.Constants.user_db_filepath

let remove_db_files path =
  List.iter
    (fun suffix -> try Sys.remove (path ^ suffix) with Sys_error _ -> ())
    [""; "-wal"; "-shm"]

(* repositories always use the main database, so this takes its place *)
let with_db f () =
  let path = Filename.temp_file "pegasus-accounts-test" ".db" in
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     Data_store.pool := Some db ;
     Lwt.finalize
       (fun () ->
         let%lwt () = Migrations.run_migrations Data_store db in
         f db )
       (fun () ->
         Data_store.pool := None ;
         let%lwt () = Caqti_lwt_unix.Pool.drain db in
         remove_db_files path ; Lwt.return_unit ) )

(* user databases outlive a test, so each account has its own did *)
let next_did =
  let next = ref 0 in
  fun () ->
    incr next ;
    Printf.sprintf "did:web:account%d-%d.invalid" (Unix.getpid ()) !next

let add_actor ?deactivated_at ?did ?handle ?email ~name db =
  let did = match did with Some did -> did | None -> next_did () in
  let%lwt () =
    Data_store.create_actor ?deactivated_at db ~did
      ~handle:(Option.value handle ~default:(name ^ ".invalid"))
      ~email:(Option.value email ~default:(name ^ "@example.invalid"))
      ~password:"test-only"
      ~signing_key:(fst (Data_store.generate_key Signing))
      ~kem_key:(fst (Data_store.generate_key Kem))
  in
  Lwt.return did

let exec db sql =
  Util.Sqlite.use_pool db (fun conn -> Migrations.execute_raw conn sql)

let found = option string

let did_of = Option.map (fun (actor : Data_store.Types.actor) -> actor.did)

let request ?(client = "10.1.1.1:5000") ?(headers = []) target =
  let req = Dream.request ~target ~headers "" in
  Dream.set_client req client ;
  req

let call db handler req =
  let%lwt response = handler ({req; db} : Xrpc.init) in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), body)

(* finding accounts *)

let test_lookups db =
  let%lwt alice = add_actor db ~name:"alice" in
  let%lwt bob = add_actor db ~name:"bob" in
  let expect name expected lookup id =
    let%lwt actor = lookup id db in
    check found (name ^ " " ^ id) expected (did_of actor) ;
    Lwt.return_unit
  in
  let public = expect "identifier" in
  let login = expect "login" in
  let open Data_store in
  let%lwt () = public (Some alice) get_actor_by_identifier alice in
  let%lwt () = public (Some alice) get_actor_by_identifier "alice.invalid" in
  let%lwt () = public (Some alice) get_actor_by_identifier "Alice.INVALID" in
  let%lwt () = public None get_actor_by_identifier "alice@example.invalid" in
  let%lwt () = public None get_actor_by_identifier "" in
  let%lwt () = login (Some alice) get_actor_by_login alice in
  let%lwt () = login (Some alice) get_actor_by_login "alice.invalid" in
  let%lwt () = login (Some alice) get_actor_by_login "alice@example.invalid" in
  let%lwt () = login (Some alice) get_actor_by_login "ALICE@example.invalid" in
  let%lwt () = login None get_actor_by_login "carol@example.invalid" in
  let%lwt () = expect "email" None get_actor_by_email "alice.invalid" in
  let%lwt () = expect "handle" None get_actor_by_handle alice in
  (* differ only by case *)
  let%lwt upper = add_actor db ~name:"twin" ~handle:"BOB.invalid" in
  let%lwt () = public (Some upper) get_actor_by_identifier "BOB.invalid" in
  let%lwt () = public (Some bob) get_actor_by_identifier "bob.invalid" in
  public (Some bob) get_actor_by_identifier "Bob.invalid"

let test_public_endpoints db =
  let%lwt did = add_actor db ~name:"alice" in
  let resolve handle =
    call db Api.Identity.ResolveHandle.handler
      (request
         ( "/xrpc/com.atproto.identity.resolveHandle?handle="
         ^ Uri.pct_encode ~component:`Query_value handle ) )
  in
  let%lwt status, body = resolve "Alice.invalid" in
  check (pair int string) "handle"
    (200, {|{"did":"|} ^ did ^ {|"}|})
    (status, body) ;
  Lwt_list.iter_s
    (fun handle ->
      let%lwt status, body = resolve handle in
      check int (handle ^ ": " ^ body) 400 status ;
      Lwt.return_unit )
    [""; "alice"; "https://alice.invalid"]

let test_handle_migration db =
  let%lwt _ = add_actor db ~name:"a" ~handle:"Alice.invalid" in
  let%lwt _ = add_actor db ~name:"b" ~handle:"Bob.invalid" in
  let%lwt _ = add_actor db ~name:"c" ~handle:"bob.invalid" in
  let%lwt () = exec db "DELETE FROM schema_migrations WHERE id = 15" in
  let%lwt () = Migrations.run_migrations Data_store db in
  let%lwt handles =
    Util.Sqlite.use_pool db (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        C.collect_list
          Caqti_request.Infix.(
            Caqti_type.(unit ->* string)
              ~oneshot:true "SELECT handle FROM actors ORDER BY email" )
          () )
  in
  check (list string) "in lower case, unless that's taken"
    ["alice.invalid"; "Bob.invalid"; "bob.invalid"]
    handles ;
  Lwt.return_unit

(* the format of handles and email addresses *)

let test_handle_format () =
  let valid input expected =
    check (result string reject) input (Ok expected)
      (Identity_util.validate_handle input)
  in
  let invalid input =
    match Identity_util.validate_handle input with
    | Ok handle ->
        failf "%S was accepted as %S" input handle
    | Error _ ->
        ()
  in
  let local name = name ^ "." ^ Env.hostname in
  valid "example.com" "example.com" ;
  valid " Example.COM\n" "example.com" ;
  valid "a-b.c.example.com" "a-b.c.example.com" ;
  valid (local "alice") (local "alice") ;
  valid (local "ALICE-1") (local "alice-1") ;
  valid (local (String.make 18 'a')) (local (String.make 18 'a')) ;
  List.iter invalid
    [ ""
    ; " "
    ; "."
    ; "alice"
    ; ".com"
    ; "example."
    ; "example..com"
    ; "-example.com"
    ; "example.com/path"
    ; "https://example.com"
    ; "@example.com"
    ; "example.123"
    ; "ex ample.com"
    ; "ex\x00ample.com"
    ; "ex\xc3\xa4mple.com"
    ; "did:web:example.com"
    ; "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
    ; "someone@example.com"
    ; String.make 64 'a' ^ ".com"
    ; String.concat "." (List.init 64 (fun _ -> "aaa")) ^ ".com"
    ; local ""
    ; local "ab"
    ; local (String.make 19 'a')
    ; local "a.bc"
    ; local "did:web:a"
    ; local "ali ce"
    ; local "ali_ce"
    ; local "-alice"
    ; local "alice-"
    ; local "al@ce" ]

let test_email_format () =
  let check_all expected =
    List.iter (fun input ->
        check (option string) input (expected input)
          (Identity_util.validate_email input) )
  in
  check_all
    (fun input -> Some (String.lowercase_ascii (String.trim input)))
    [ "someone@example.com"
    ; "Some.One+tag@Example.COM"
    ; " someone@example.com\t"
    ; "o'brien_1-x@mail.example.co.uk"
    ; "someone@localhost"
    ; "s\xc3\xb6meone@example.com" ] ;
  check_all
    (fun _ -> None)
    [ ""
    ; " "
    ; "@"
    ; "someone"
    ; "someone@"
    ; "@example.com"
    ; "a@b@example.com"
    ; "example.com"
    ; "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
    ; "did:web:example.com"
    ; "did:web:example.com@example.com"
    ; "Someone <someone@example.com>"
    ; "<someone@example.com>"
    ; "someone(comment)@example.com"
    ; "\"some one\"@example.com"
    ; "some one@example.com"
    ; "someone@example.com, other@example.com"
    ; "someone@example.com\r\nBcc: other@example.com"
    ; "someone\x00@example.com"
    ; "someone@[127.0.0.1]"
    ; String.make 250 'a' ^ "@example.com" ]

(* creating accounts *)

let invite db =
  Api.Server.CreateInviteCode.create_invite_code ~db ~did:"admin" ~use_count:1

let create ?(name = "newcomer") ?email ?invite_code ~did db =
  let%lwt invite_code =
    match invite_code with Some code -> Lwt.return code | None -> invite db
  in
  Api.Server.CreateAccount.create_account ~did ~invite_code
    ~handle:(name ^ "." ^ Env.hostname)
    ~email:(Option.value email ~default:(name ^ "@example.invalid"))
    ~password:"test-only" db

let create_ok ?name ?email ?invite_code ~did db =
  match%lwt create ?name ?email ?invite_code ~did db with
  | Ok _ ->
      Lwt.return_unit
  | Error _ ->
      fail "expected the account to be created"

let list_repos ?(query = "") db =
  let%lwt status, body =
    call db Api.Sync.ListRepos.handler
      (request ("/xrpc/com.atproto.sync.listRepos" ^ query))
  in
  check int body 200 status ;
  let open Yojson.Safe.Util in
  let json = Yojson.Safe.from_string body in
  Lwt.return
    ( json |> member "repos"
      |> convert_each (fun repo -> member "did" repo |> to_string)
    , json |> member "cursor" |> to_string_option )

let page = pair (list string) (option string)

let remaining db code =
  Data_store.get_invite ~code db
  |> Lwt.map (Option.map (fun (i : Data_store.Types.invite_code) -> i.remaining))

let test_failed_creation db =
  let did = next_did () in
  let path = user_db_path did in
  let%lwt invite_code = invite db in
  let%lwt key = Data_store.reserve_key ~purpose:Signing ~did db in
  (* so that the account's database can't be opened *)
  Util.mkfile_p path ~perm:0o644 ;
  Sys.remove path ;
  Sys.mkdir path 0o755 ;
  let%lwt () =
    match%lwt create ~did ~invite_code db with
    | _ ->
        fail "expected an error"
    | exception _ ->
        Lwt.return_unit
  in
  Sys.rmdir path ;
  let%lwt actor = Data_store.get_actor_by_identifier did db in
  check found "nothing is left" None (did_of actor) ;
  let%lwt remaining_uses = remaining db invite_code in
  check (option int) "the invite can still be used" (Some 1) remaining_uses ;
  let%lwt () = create_ok ~did ~invite_code db in
  let%lwt actor = Data_store.get_actor_by_identifier did db in
  let actor = Option.get actor in
  check (option string) "it has the key that was reserved" key
    (Some actor.signing_key) ;
  check (option int) "it's active" None actor.deactivated_at ;
  let%lwt remaining_uses = remaining db invite_code in
  check (option int) "the invite is used" (Some 0) remaining_uses ;
  let%lwt repos = list_repos db in
  check page "it's listed" ([did], None) repos ;
  Lwt.return_unit

(* the database is there, but the commit can't be saved *)
let test_failed_commit db =
  let did = next_did () in
  let path = user_db_path did in
  let%lwt store = User_store.connect ~create:true did in
  let%lwt () = exec store.db "DROP TABLE repo_commit" in
  let%lwt () =
    match%lwt create ~did db with
    | _ ->
        fail "expected an error"
    | exception _ ->
        Lwt.return_unit
  in
  let%lwt actor = Data_store.get_actor_by_identifier did db in
  check found "nothing is left" None (did_of actor) ;
  check bool "a database from before isn't deleted" true (Sys.file_exists path) ;
  let%lwt () =
    User_store.with_closed did (fun () ->
        Lwt.return (User_store.delete_files did) )
  in
  create_ok ~did db

(* someone can sign in and activate it before that *)
let test_failed_after_activation db =
  let%lwt did = add_actor db ~name:"alice" in
  let%lwt store = User_store.connect ~create:true did in
  let%lwt () = exec store.db "DROP TABLE repo_commit" in
  let%lwt () =
    match%lwt Api.Server.CreateAccount.set_up_new_account ~did db with
    | _ ->
        fail "expected an error"
    | exception _ ->
        Lwt.return_unit
  in
  let%lwt actor = Data_store.get_actor_by_identifier did db in
  check found "an active account isn't removed" (Some did) (did_of actor) ;
  Lwt.return_unit

let test_taken db =
  let did = next_did () in
  let%lwt () = create_ok ~did db in
  let%lwt before = Data_store.get_actor_by_identifier did db in
  let%lwt invite_code = invite db in
  let expect expected ?name ?email ?(did = next_did ()) () =
    let%lwt result = create ?name ?email ~invite_code ~did db in
    check bool "refused for the right reason" true (result = Error expected) ;
    Lwt.return_unit
  in
  let%lwt () = expect EmailAlreadyExists () in
  let%lwt () =
    expect EmailAlreadyExists ~name:"other" ~email:"NEWCOMER@example.invalid" ()
  in
  let%lwt () =
    expect HandleAlreadyExists ~name:"NewComer" ~email:"other@example.invalid"
      ()
  in
  let%lwt () = expect DidAlreadyExists ~name:"other" ~did () in
  let%lwt () = expect InvalidEmail ~name:"other" ~email:"other" () in
  let%lwt () =
    expect InvalidDid ~name:"other"
      ~did:("did:web:" ^ String.make 240 'a' ^ ".invalid")
      ()
  in
  let%lwt after = Data_store.get_actor_by_identifier did db in
  check bool "the first account didn't change" true (before = after) ;
  let%lwt remaining_uses = remaining db invite_code in
  check (option int) "the invite wasn't used" (Some 1) remaining_uses ;
  Lwt.return_unit

let test_simultaneous_creation db =
  let did = next_did () in
  let%lwt invite_code = invite db in
  let%lwt () =
    Data_store.update_invite ~code:invite_code ~did:"admin" ~remaining:10 db
  in
  let%lwt results =
    Lwt_list.map_p
      (fun i ->
        try%lwt
          create ~did ~invite_code ~name:(Printf.sprintf "racing%d" i) db
          |> Lwt.map Result.is_ok
        with _ -> Lwt.return_false )
      (List.init 8 Fun.id)
  in
  check int "one is created" 1 (List.length (List.filter Fun.id results)) ;
  let%lwt remaining_uses = remaining db invite_code in
  check (option int) "it used the invite once" (Some 9) remaining_uses ;
  let%lwt repos = list_repos db in
  check page "it still has its repo" ([did], None) repos ;
  Lwt.return_unit

let test_longest_did db =
  let did_of_length n =
    let labels = List.init 3 (fun _ -> String.make 60 'a') in
    let prefix = "did:web:" ^ String.concat "." labels ^ "." in
    let suffix = Printf.sprintf "%d" (Unix.getpid ()) in
    prefix
    ^ String.make (n - String.length prefix - String.length suffix) 'b'
    ^ suffix
  in
  let longest = did_of_length User_store.max_did_length in
  let%lwt () = create_ok ~did:longest db in
  let%lwt repos = list_repos db in
  check page "is listed" ([longest], None) repos ;
  check bool "one more" false
    (User_store.is_supported_did
       (did_of_length (User_store.max_did_length + 1)) ) ;
  Lwt.return_unit

(* listing accounts *)

let test_list_repos db =
  let%lwt dids =
    Lwt_list.map_s
      (fun i ->
        let did = next_did () in
        let%lwt () = create_ok ~did ~name:(Printf.sprintf "listed%d" i) db in
        Lwt.return did )
      (List.init 5 Fun.id)
  in
  let dids = List.sort compare dids in
  (* accounts without a repo that can be read, from the start to the end *)
  let%lwt no_file = add_actor db ~name:"nofile" ~did:"did:web:a.invalid" in
  let no_commit = "did:web:b.invalid" in
  let%lwt _ = add_actor db ~name:"nocommit" ~did:no_commit in
  let%lwt _ = User_store.connect ~create:true no_commit in
  let%lwt _ =
    add_actor db ~name:"toolong"
      ~did:("did:web:z" ^ String.make 300 'z' ^ ".invalid")
  in
  let%lwt inactive = add_actor db ~name:"inactive" ~deactivated_at:1 in
  let%lwt all = list_repos db in
  check page "the others are listed" (dids, None) all ;
  let rec collect cursor acc pages =
    let query =
      "?limit=2" ^ Option.fold ~none:"" ~some:(( ^ ) "&cursor=") cursor
    in
    let%lwt repos, next = list_repos ~query db in
    if pages > 10 then fail "endless"
    else if next = None then Lwt.return (acc @ repos)
    else collect next (acc @ repos) (pages + 1)
  in
  let%lwt collected = collect None [] 0 in
  check (list string) "each of them once with pages" dids collected ;
  check bool "but not these" false
    (List.exists (fun did -> List.mem did collected) [no_file; inactive]) ;
  (* older accounts whose did comes later, and newer ones whose did comes before *)
  let%lwt first = Data_store.list_actors ~limit:3 db in
  let%lwt rest =
    Data_store.list_actors
      ~cursor:(List.nth first 2 : Data_store.Types.actor).did db
  in
  check int "all accounts are in one of the pages" 8
    (List.length
       (List.sort_uniq compare
          (List.map (fun (a : Data_store.Types.actor) -> a.did) (first @ rest)) ) ) ;
  Lwt.return_unit

let test_activation db =
  let activate did = Api.Server.ActivateAccount.activate_account ~did db in
  let is_active did =
    let%lwt actor = Data_store.get_actor_by_identifier did db in
    Lwt.return ((Option.get actor).deactivated_at = None)
  in
  let expect name did expected =
    let%lwt result = activate did in
    check bool (name ^ " can be activated") expected (Result.is_ok result) ;
    let%lwt active = is_active did in
    check bool (name ^ " is active") expected active ;
    Lwt.return_unit
  in
  let%lwt no_file = add_actor db ~name:"nofile" ~deactivated_at:1 in
  let%lwt () = expect "no database" no_file false in
  let%lwt empty = add_actor db ~name:"empty" ~deactivated_at:1 in
  Util.mkfile_p (user_db_path empty) ~perm:0o644 ;
  let%lwt () = expect "an empty database" empty false in
  let%lwt unfinished =
    add_actor db ~name:"unfinished" ~deactivated_at:Data_store.being_created
  in
  let%lwt () = expect "one that wasn't finished" unfinished true in
  let%lwt repos = list_repos db in
  check page "it has a repo now" ([unfinished], None) repos ;
  let%lwt twice =
    add_actor db ~name:"twice" ~deactivated_at:Data_store.being_created
  in
  let%lwt results = Lwt.all (List.init 5 (fun _ -> activate twice)) in
  check bool "several times at once" true (List.for_all Result.is_ok results) ;
  let did = next_did () in
  let%lwt () = create_ok ~did db in
  let%lwt () = Data_store.deactivate_actor did db in
  expect "an account with a repo" did true

(* rate limits *)

let test_request_ip () =
  let ip ?client forwarded =
    let headers =
      match forwarded with
      | Some value ->
          [("X-Forwarded-For", value)]
      | None ->
          []
    in
    Util.request_ip (request ?client ~headers "/")
  in
  let forwarded header expected =
    check string header expected (ip (Some header))
  in
  let client address expected =
    check string address expected (ip ~client:address None)
  in
  forwarded "1.2.3.4" "1.2.3.4" ;
  forwarded " 1.2.3.4 " "1.2.3.4" ;
  forwarded "1.2.3.4:567" "1.2.3.4" ;
  forwarded "2600:1f18::1" "2600:1f18::1" ;
  forwarded "2600:1F18:0:0:0:0:0:1" "2600:1f18::1" ;
  forwarded "[2600:1f18::1]" "2600:1f18::1" ;
  forwarded "[2600:1f18::1]:567" "2600:1f18::1" ;
  forwarded "::ffff:1.2.3.4" "1.2.3.4" ;
  forwarded "[::ffff:1.2.3.4]:567" "1.2.3.4" ;
  (* only what a proxy added is used *)
  forwarded "1.2.3.4, 5.6.7.8" "5.6.7.8" ;
  forwarded "1.2.3.4, 5.6.7.8, 10.0.0.1, 172.18.0.1" "5.6.7.8" ;
  forwarded "2600:1f18::1, fd00::1, 100.64.0.2" "2600:1f18::1" ;
  forwarded "1.2.3.4, unknown" "10.1.1.1" ;
  forwarded "1.2.3.4, unknown, 10.0.0.1" "10.0.0.1" ;
  forwarded "10.0.0.2, 10.0.0.1" "10.0.0.2" ;
  check string "a second header" "5.6.7.8"
    (Util.request_ip
       (request "/"
          ~headers:
            [("X-Forwarded-For", "1.2.3.4"); ("X-Forwarded-For", "5.6.7.8")] ) ) ;
  List.iter
    (fun (address, expected) ->
      check string address expected (ip ~client:address (Some "1.2.3.4")) )
    [ ("127.0.0.1:5000", "1.2.3.4")
    ; ("::1:5000", "1.2.3.4")
    ; ("::ffff:172.18.0.1:5000", "1.2.3.4")
    ; ("172.31.255.255:5000", "1.2.3.4")
    ; ("172.32.0.1:5000", "172.32.0.1")
    ; ("5.6.7.8:5000", "5.6.7.8")
    ; ("2600:1f18::1:5000", "2600:1f18::1") ] ;
  (* anything else is ignored *)
  List.iter
    (fun header -> forwarded header "10.1.1.1")
    [ ""
    ; ","
    ; "unknown"
    ; "["
    ; "[]"
    ; "]"
    ; "[]:1"
    ; ":"
    ; "1.2.3"
    ; "1.2.3.4.5"
    ; "2600"
    ; "2600:1f18"
    ; "[1.2.3.4"
    ; "example.com:80"
    ; String.make 10_000 ':' ] ;
  client "1.2.3.4:5000" "1.2.3.4" ;
  client "::1:5000" "::1" ;
  client "2600:1f18::1:5000" "2600:1f18::1" ;
  client "::ffff:1.2.3.4:5000" "1.2.3.4" ;
  client "/run/pegasus.sock" "/run/pegasus.sock"

let test_trusted_proxies () =
  let parse = Env.parse_proxies in
  let mem list ip =
    List.exists (Ipaddr.Prefix.mem (Ipaddr.of_string_exn ip)) (parse list)
  in
  check bool "address" true (mem "1.2.3.4" "1.2.3.4") ;
  check bool "only that address" false (mem "1.2.3.4" "1.2.3.5") ;
  check bool "ranges" true (mem "loopback, 1.2.0.0/16,2600::/32" "2600::5") ;
  check bool "preset" true (mem "loopback, 1.2.0.0/16,2600::/32" "127.0.0.1") ;
  check bool "takes the place of the default" false (mem "1.2.3.4" "10.0.0.1") ;
  check int "nothing" 0 (List.length (parse " , ")) ;
  check int "none" 0 (List.length (parse "none")) ;
  List.iter
    (fun list ->
      match parse list with
      | _ ->
          failf "accepted %s" list
      | exception Failure _ ->
          () )
    ["example.com"; "1.2.3"; "1.2.3.4/33"; "true"; "loopback 10.0.0.1"]

let test_networks () =
  let same a b =
    check string (a ^ " and " ^ b) (Util.network_of_ip a) (Util.network_of_ip b)
  in
  let different a b =
    check bool
      (a ^ " and " ^ b)
      false
      (Util.network_of_ip a = Util.network_of_ip b)
  in
  same "2600:1f18:1:2::1" "2600:1f18:1:2:ffff:ffff:ffff:ffff" ;
  different "2600:1f18:1:2::1" "2600:1f18:1:3::1" ;
  different "2600:1f18::1" "2600:aaaa::1" ;
  different "1.2.3.4" "1.2.3.5" ;
  different "::1" "1.2.3.4"

let test_limits_by_network db =
  let rate_limits =
    [ Xrpc.Route
        { duration_ms= Util.Time.minute
        ; points= 3
        ; calc_key= None
        ; calc_points= None } ]
  in
  let handler = Xrpc.handler ~rate_limits (fun _ -> Dream.empty `OK) in
  let get ip =
    call db handler
      (request ~headers:[("X-Forwarded-For", ip)] "/xrpc/com.example.limited")
    |> Lwt.map fst
  in
  let%lwt statuses =
    Lwt_list.map_s
      (fun i -> get (Printf.sprintf "2600:1f18::%d" i))
      (List.init 4 Fun.id)
  in
  check (list int) "one network" [200; 200; 200; 429] statuses ;
  let%lwt other = get "2600:aaaa::1" in
  check int "another network" 200 other ;
  Lwt.return_unit

let test_forgets_old_keys () =
  let limiter = Rate_limiter.create ~duration_ms:200 ~points:1 in
  let consume key =
    match Rate_limiter.consume limiter ~key ~points:1 with
    | Ok _ ->
        true
    | _ ->
        false
  in
  let long = String.make 100_000 'a' in
  check bool "first" true (consume long) ;
  check bool "second" false (consume long) ;
  check bool "another one" true (consume (long ^ "b")) ;
  Rate_limiter.reset limiter ~key:long ;
  check bool "after a reset" true (consume long) ;
  Hashtbl.iter
    (fun key _ -> check bool "short" true (String.length key <= 64))
    limiter.buckets ;
  for i = 1 to 1000 do
    ignore (consume (string_of_int i))
  done ;
  Unix.sleepf 0.25 ;
  check bool "in the next window" true (consume long) ;
  check int "the others are gone" 1 (Hashtbl.length limiter.buckets) ;
  check bool "the limit still works" false (consume long)

let () =
  run "accounts"
    [ ( "find"
      , [ ("by did, handle or email", `Quick, with_db test_lookups)
        ; ("in public endpoints", `Quick, with_db test_public_endpoints)
        ; ("with handles from before", `Quick, with_db test_handle_migration) ]
      )
    ; ( "format"
      , [ ("handles", `Quick, test_handle_format)
        ; ("email addresses", `Quick, test_email_format) ] )
    ; ( "create"
      , [ ("again after an error", `Quick, with_db test_failed_creation)
        ; ("again after another error", `Quick, with_db test_failed_commit)
        ; ( "unless it's active already"
          , `Quick
          , with_db test_failed_after_activation )
        ; ("with something that's taken", `Quick, with_db test_taken)
        ; ("at the same time", `Quick, with_db test_simultaneous_creation)
        ; ("with the longest did", `Quick, with_db test_longest_did) ] )
    ; ( "list"
      , [("all accounts that have a repo", `Quick, with_db test_list_repos)] )
    ; ("activate", [("needs a repo", `Quick, with_db test_activation)])
    ; ( "rate limits"
      , [ ("find the address", `Quick, test_request_ip)
        ; ("know their proxies", `Quick, test_trusted_proxies)
        ; ("find the network", `Quick, test_networks)
        ; ("are by network", `Quick, with_db test_limits_by_network)
        ; ("don't remember everything", `Quick, test_forgets_old_keys) ] ) ]
