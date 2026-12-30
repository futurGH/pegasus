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
         let%lwt () = Util.Sqlite.close db in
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
  let%lwt () =
    login (Some alice) get_actor_by_login (String.uppercase_ascii alice)
  in
  let%lwt () = login None get_actor_by_login "carol@example.invalid" in
  let%lwt () = expect "email" None get_actor_by_email "alice.invalid" in
  let%lwt () = expect "handle" None get_actor_by_handle alice in
  (* differ only by case *)
  let%lwt upper = add_actor db ~name:"twin" ~handle:"BOB.invalid" in
  let%lwt () = public (Some upper) get_actor_by_identifier "BOB.invalid" in
  let%lwt () = public (Some bob) get_actor_by_identifier "bob.invalid" in
  public (Some bob) get_actor_by_identifier "Bob.invalid"

(* two accounts whose email addresses differ only by case, from before that was
   refused *)
let test_login db =
  let%lwt lower = add_actor db ~name:"lower" ~email:"twin@example.invalid" in
  let%lwt upper = add_actor db ~name:"upper" ~email:"Twin@example.invalid" in
  let expect identifier did =
    let body =
      Yojson.Safe.to_string
        (`Assoc
           [ ("identifier", `String identifier)
           ; ("password", `String "test-only") ] )
    in
    let req =
      Dream.request ~method_:`POST
        ~target:"/xrpc/com.atproto.server.createSession"
        ~headers:[("Content-Type", "application/json")]
        body
    in
    Dream.set_client req "10.1.1.1:5000" ;
    let%lwt status, body = call db Api.Server.CreateSession.handler req in
    check int body 200 status ;
    check string identifier did
      Yojson.Safe.(from_string body |> Util.member "did" |> Util.to_string) ;
    Lwt.return_unit
  in
  let%lwt () = expect "twin@example.invalid" lower in
  let%lwt () = expect "Twin@example.invalid" upper in
  let%lwt () = expect "TWIN@example.invalid" lower in
  let%lwt () = expect " twin@example.invalid\xc2\xa0" lower in
  (* saved before that was refused *)
  let odd = "odd@example.invalid\xe2\x80\x8b" in
  let%lwt spaced = add_actor db ~name:"spaced" ~email:odd in
  let%lwt () = expect odd spaced in
  let%lwt () = expect (String.uppercase_ascii odd) spaced in
  expect "LOWER.invalid" lower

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

let test_check_handle db =
  let expect handle expected =
    let%lwt _, body =
      call db Api.Account_.Signup.check_handle_handler
        (request
           ( "/account/signup/check-handle?handle="
           ^ Uri.pct_encode ~component:`Query_value handle ) )
    in
    check bool
      (handle ^ ": " ^ body)
      expected
      Yojson.Safe.(from_string body |> Util.member "available" |> Util.to_bool) ;
    Lwt.return_unit
  in
  let%lwt () = expect "someone" true in
  let%lwt () = expect " someone " true in
  let%lwt () = expect " example.com\t" true in
  let%lwt () = expect "some one" false in
  expect " " false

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
    ; "someone@1password.com"
    ; "someone@xn--bcher-kva.example"
    ; "s\xc3\xb6meone@b\xc3\xbccher.example" ] ;
  List.iter
    (fun space ->
      check (option string)
        (Printf.sprintf "%S around it" space)
        (Some "someone@example.com")
        (Identity_util.validate_email
           (space ^ " someone@example.com" ^ space ^ space) ) ;
      check bool "around a handle" true
        ( Identity_util.validate_handle (space ^ "example.com" ^ space)
        = Ok "example.com" ) ;
      check (option string)
        (Printf.sprintf "%S in it" space)
        None
        (Identity_util.validate_email ("some" ^ space ^ "one@example.com")) )
    [ "\xc2\xa0"
    ; "\xc2\x85"
    ; "\xc2\xad"
    ; "\xe2\x80\x8b"
    ; "\xe2\x80\xa8"
    ; "\xe2\x80\xae"
    ; "\xe2\x81\xa0"
    ; "\xe3\x80\x80"
    ; "\xef\xbb\xbf" ] ;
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
    ; "some\xffone@example.com"
    ; "\xc2\xa0\xe2\x80\x8b"
    ; "someone@[127.0.0.1]"
    ; "someone@127.0.0.1"
    ; "someone@localhost"
    ; "someone@example..com"
    ; "someone@.example.com"
    ; "someone@example.com."
    ; "someone@example.com/"
    ; "someone@example.com:25"
    ; "someone@example.com,b"
    ; "someone@example.com;b"
    ; "someone@-example.com"
    ; "someone@example-.com"
    ; "someone@exa_mple.com"
    ; "someone@" ^ String.make 64 'a' ^ ".com"
    ; String.make 250 'a' ^ "@example.com" ]

(* creating accounts *)

let invite db =
  Api.Server.CreateInviteCode.create_invite_code ~db ~did:"admin" ~use_count:1

let create ?(name = "newcomer") ?email ?invite_code ~did db =
  let%lwt invite_code =
    match invite_code with Some code -> Lwt.return code | None -> invite db
  in
  let%lwt created =
    Api.Server.CreateAccount.create_account ~did ~invite_code
      ~handle:(name ^ "." ^ Env.hostname)
      ~email:(Option.value email ~default:(name ^ "@example.invalid"))
      ~password:"test-only" db
  in
  (* new accounts are active at once, but nothing here can create a did for one *)
  let%lwt () =
    if Result.is_ok created then Data_store.activate_actor did db
    else Lwt.return_unit
  in
  Lwt.return created

let create_ok ?name ?email ?invite_code ~did db =
  match%lwt create ?name ?email ?invite_code ~did db with
  | Ok _ ->
      Lwt.return_unit
  | Error _ ->
      fail "expected the account to be created"

let remaining db code =
  Data_store.get_invite ~code db
  |> Lwt.map (Option.map (fun (i : Data_store.Types.invite_code) -> i.remaining))

let test_invite_codes db =
  let start = String.concat "-" (String.split_on_char '.' Env.hostname) in
  let format =
    Re.Pcre.regexp ("^" ^ Re.Pcre.quote start ^ "-[a-z2-7]{5}-[a-z2-7]{5}$")
  in
  let authorization =
    "Basic " ^ Base64.encode_string ("admin:" ^ Env.admin_password)
  in
  let post handler body =
    let req =
      Dream.request ~method_:`POST
        ~headers:
          [ ("Authorization", authorization)
          ; ("Content-Type", "application/json") ]
        (Yojson.Safe.to_string (`Assoc body))
    in
    let%lwt status, body = call db handler req in
    check int body 200 status ;
    Lwt.return (Yojson.Safe.from_string body)
  in
  let open Yojson.Safe.Util in
  let%lwt one =
    post Api.Server.CreateInviteCode.handler [("useCount", `Int 2)]
  in
  let one = one |> member "code" |> to_string in
  let%lwt many =
    post Api.Server.CreateInviteCodes.handler
      [ ("codeCount", `Int 100)
      ; ("useCount", `Int 1)
      ; ("forAccounts", `List [`String "admin"; `String "did:web:a.invalid"]) ]
  in
  let many =
    many |> member "codes" |> to_list
    |> List.concat_map (fun account ->
        account |> member "codes" |> to_list |> List.map to_string )
  in
  let codes = one :: many in
  check int "all of them" 201 (List.length (List.sort_uniq compare codes)) ;
  List.iter (fun code -> check bool code true (Re.execp format code)) codes ;
  let%lwt remaining_uses = remaining db one in
  check (option int) "can be used twice" (Some 2) remaining_uses ;
  let%lwt () = create_ok ~name:"first" ~did:(next_did ()) ~invite_code:one db in
  let%lwt remaining_uses = remaining db one in
  check (option int) "used once" (Some 1) remaining_uses ;
  (* what codes looked like before, and one that an admin has chosen *)
  Lwt_list.iteri_s
    (fun i code ->
      let%lwt () =
        Data_store.create_invite ~code ~did:"admin" ~remaining:1 db
      in
      let name = Printf.sprintf "other%d" i in
      let%lwt () = create_ok ~name ~did:(next_did ()) ~invite_code:code db in
      let%lwt remaining_uses = remaining db code in
      check (option int) code (Some 0) remaining_uses ;
      Lwt.return_unit )
    ["1a2b3c4d"; "Friends of the server!"]

(* phones start with a capital letter *)
let test_typed_invite_codes db =
  let add code = Data_store.create_invite ~code ~did:"admin" ~remaining:1 db in
  let next = ref 0 in
  let try_code invite_code =
    incr next ;
    create db ~did:(next_did ()) ~invite_code
      ~name:(Printf.sprintf "typed%d" !next)
  in
  let accepted typed ~used =
    let%lwt created = try_code typed in
    check bool (typed ^ " is accepted") true (Result.is_ok created) ;
    let%lwt remaining_uses = remaining db used in
    check (option int) (typed ^ " uses " ^ used) (Some 0) remaining_uses ;
    Lwt.return_unit
  in
  let refused typed =
    let%lwt created = try_code typed in
    check bool (typed ^ " is refused") true
      (created = Error Api.Server.CreateAccount.InvalidInviteCode) ;
    Lwt.return_unit
  in
  let%lwt first = invite db in
  let%lwt () = accepted (String.capitalize_ascii first) ~used:first in
  let%lwt () = refused (String.capitalize_ascii first) in
  let%lwt second = invite db in
  let%lwt () = accepted (String.uppercase_ascii second) ~used:second in
  let%lwt () = add "1a2b3c4d" in
  let%lwt () = accepted "1A2b3c4d" ~used:"1a2b3c4d" in
  (* two that an admin has chosen *)
  let%lwt () = add "friends" in
  let%lwt () = add "Friends" in
  let%lwt () = accepted "Friends" ~used:"Friends" in
  let%lwt () = refused "Friends" in
  let%lwt remaining_uses = remaining db "friends" in
  check (option int) "the other one isn't used" (Some 1) remaining_uses ;
  let%lwt () = accepted "friends" ~used:"friends" in
  let%lwt () = add "Family" in
  let%lwt () = refused "family" in
  accepted "Family" ~used:"Family"

let test_list_invites db =
  let listed () =
    let%lwt status, body =
      call db Api.Admin.GetInviteCodes.handler
        (request "/xrpc/com.atproto.admin.getInviteCodes"
           ~headers:
             [ ( "Authorization"
               , "Basic " ^ Base64.encode_string ("admin:" ^ Env.admin_password)
               ) ] )
    in
    check int body 200 status ;
    let open Yojson.Safe.Util in
    Yojson.Safe.from_string body
    |> member "codes"
    |> convert_each (fun code -> member "code" code |> to_string)
    |> Lwt.return
  in
  let%lwt () =
    (* used up ones stay. they sort before the new ones, and after them *)
    Lwt_list.iter_s
      (fun i ->
        Data_store.create_invite db ~did:"admin" ~remaining:0
          ~code:(Printf.sprintf (if i mod 2 = 0 then "%08x" else "zz%06x") i) )
      (List.init 120 Fun.id)
  in
  let%lwt first = invite db in
  let%lwt second = invite db in
  let%lwt () =
    Data_store.update_invite ~code:first ~did:"did:web:a.invalid" ~remaining:5
      db
  in
  let%lwt codes = listed () in
  check int "up to 100" 100 (List.length codes) ;
  check (list string) "newest first"
    [second; first; "zz000077"; "00000076"]
    (List.filteri (fun i _ -> i < 4) codes) ;
  let%lwt () = Data_store.delete_invite ~code:second db in
  let%lwt third = invite db in
  let%lwt codes = listed () in
  check (list string) "also after one was deleted" [third; first]
    (List.filteri (fun i _ -> i < 2) codes) ;
  Lwt.return_unit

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
    match%lwt
      create ~did ~invite_code:(String.uppercase_ascii invite_code) db
    with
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

(* it can still be finished by its owner *)
let test_failed_removal db =
  let did = next_did () in
  let%lwt invite_code = invite db in
  let%lwt () =
    exec db
      "CREATE TRIGGER keep BEFORE DELETE ON actors BEGIN SELECT RAISE(ABORT, \
       'disk full'); END"
  in
  let path = user_db_path did in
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
  check found "it's still there" (Some did) (did_of actor) ;
  let%lwt remaining_uses = remaining db invite_code in
  check (option int) "with its invite" (Some 0) remaining_uses ;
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

(* everyone but one is told what's taken *)
let race name db ~remaining:uses create =
  let%lwt invite_code = invite db in
  let%lwt () =
    Data_store.update_invite ~code:invite_code ~did:"admin" ~remaining:uses db
  in
  let%lwt results = Lwt.all (List.init 8 (create ~invite_code)) in
  let created, refused = List.partition Result.is_ok results in
  check int (name ^ ": one is created") 1 (List.length created) ;
  let%lwt remaining_uses = remaining db invite_code in
  check (option int)
    (name ^ ": the invite is used once")
    (Some (uses - 1))
    remaining_uses ;
  Lwt.return (List.map Result.get_error refused)

let test_simultaneous_names db =
  let expect name expected errors =
    check bool name true (List.for_all (fun e -> List.mem e expected) errors)
  in
  let open Api.Server.CreateAccount in
  let%lwt errors =
    race "handle" db ~remaining:10 (fun ~invite_code i ->
        create db ~did:(next_did ()) ~invite_code ~name:"same"
          ~email:(Printf.sprintf "same%d@example.invalid" i) )
  in
  expect "the handle is taken" [HandleAlreadyExists] errors ;
  let%lwt errors =
    race "email address" db ~remaining:10 (fun ~invite_code i ->
        create db ~did:(next_did ()) ~invite_code
          ~name:(Printf.sprintf "email%d" i)
          ~email:"one@example.invalid" )
  in
  expect "the email address is taken" [EmailAlreadyExists] errors ;
  let did = next_did () in
  let%lwt errors =
    race "did" db ~remaining:10 (fun ~invite_code i ->
        create db ~did ~invite_code ~name:(Printf.sprintf "did%d" i) )
  in
  expect "the did is taken" [DidAlreadyExists] errors ;
  let%lwt errors =
    race "invite" db ~remaining:1 (fun ~invite_code i ->
        create db ~did:(next_did ()) ~invite_code
          ~name:(Printf.sprintf "invite%d" i) )
  in
  expect "the invite is used up" [InviteUseFailure; InvalidInviteCode] errors ;
  Lwt.return_unit

(* the server can stop right after any commit *)
let test_invite_is_used_with_account db =
  let did = next_did () in
  let%lwt invite_code = invite db in
  let%lwt () =
    exec db
      "CREATE TRIGGER full_disk BEFORE INSERT ON actors BEGIN SELECT \
       RAISE(ABORT, 'disk full'); END"
  in
  let%lwt () =
    match%lwt
      Data_store.create_migrating_actor ~invite_code ~did ~handle:"a.invalid"
        ~email:"a@example.invalid" ~password:"test-only" db
    with
    | _ ->
        fail "expected an error"
    | exception _ ->
        Lwt.return_unit
  in
  let%lwt remaining_uses = remaining db invite_code in
  check (option int) "not without the account" (Some 1) remaining_uses ;
  exec db "DROP TRIGGER full_disk"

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
  (* the same when their databases aren't open, and they stay closed *)
  let close did = User_store.with_closed did Lwt.return in
  let%lwt () = Lwt_list.iter_s close (no_commit :: dids) in
  (* on macos, the -wal file stays when a database is closed *)
  let count_open_files () = Array.length (Sys.readdir "/dev/fd") in
  let open_files = count_open_files () in
  let%lwt all = list_repos db in
  check page "from closed databases" (dids, None) all ;
  check int "they're closed again" open_files (count_open_files ()) ;
  check bool "and not kept" false
    (List.exists (Hashtbl.mem User_store.pool_cache) dids) ;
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

let write_file path content =
  let channel = open_out_bin path in
  output_string channel content ;
  close_out channel

let with_too_many_files f =
  let open Core_unix.RLimit in
  let limits = get num_file_descriptors in
  set num_file_descriptors {limits with cur= Limit 128L} ;
  let rec use_all files =
    match Unix.openfile "/dev/null" [O_RDONLY; O_CLOEXEC] 0 with
    | file ->
        use_all (file :: files)
    | exception Unix.Unix_error (EMFILE, _, _) ->
        files
  in
  let files = use_all [] in
  Lwt.finalize f (fun () ->
      List.iter Unix.close files ;
      set num_file_descriptors limits ;
      Lwt.return_unit )

let test_unreadable db =
  let create name =
    let did = next_did () in
    let%lwt () = create_ok ~did ~name db in
    let%lwt () = User_store.with_closed did Lwt.return in
    Lwt.return did
  in
  let%lwt fine = create "fine" in
  let%lwt damaged = create "damaged" in
  let%lwt odd = create "odd" in
  write_file (user_db_path damaged) (String.make 8192 'x') ;
  let%lwt odd_db = User_store.connect odd in
  let%lwt () = exec odd_db.db "UPDATE repo_commit SET data = x'ff'" in
  let%lwt odd_text = create "oddtext" in
  let%lwt odd_db = User_store.connect odd_text in
  let%lwt () = exec odd_db.db "UPDATE repo_commit SET data = 'text'" in
  let%lwt unfinished = add_actor db ~name:"unfinished" in
  Util.mkfile_p (user_db_path unfinished) ~perm:0o644 ;
  let%lwt repos = list_repos db in
  check page "damaged ones are left out" ([fine], None) repos ;
  (* a problem that can pass *)
  let%lwt status, _ =
    with_too_many_files (fun () ->
        call db Api.Sync.ListRepos.handler
          (request "/xrpc/com.atproto.sync.listRepos") )
  in
  check int "fails rather than leaving it out" 500 status ;
  let%lwt repos = list_repos db in
  check page "it's listed the next time" ([fine], None) repos ;
  (* files that someone has to repair *)
  let%lwt replaced = create "replaced" in
  remove_db_files (user_db_path replaced) ;
  Sys.mkdir (user_db_path replaced) 0o755 ;
  let%lwt newer = create "newer" in
  let%lwt newer_db = User_store.connect newer in
  let%lwt () =
    exec newer_db.db "ALTER TABLE repo_commit RENAME COLUMN data TO content"
  in
  let%lwt repos = list_repos db in
  check page "neither are these" ([fine], None) repos ;
  let%lwt () = User_store.with_closed newer Lwt.return in
  let%lwt repos = list_repos db in
  check page "nor when they're closed" ([fine], None) repos ;
  Sys.rmdir (user_db_path replaced) ;
  List.iter
    (fun did -> remove_db_files (user_db_path did))
    [damaged; odd; odd_text; newer] ;
  Lwt.return_unit

(* the DID document of an account here *)
let document ?(service_id = "#atproto_pds") ?(key_id = "#atproto") ?key
    ?(endpoint = `String Env.host_endpoint) ?(context = `Null)
    (actor : Data_store.Types.actor) =
  let key =
    Option.value key ~default:(Plc.did_key_of_multikey actor.signing_key)
  in
  `Assoc
    [ ("@context", context)
    ; ("id", `String actor.did)
    ; ( "verificationMethod"
      , `List
          [ `Assoc
              [ ("id", `String key_id)
              ; ("type", `String "Multikey")
              ; ("controller", `String actor.did)
              ; ( "publicKeyMultibase"
                , `String (Str.string_after key (String.length "did:key:")) ) ]
          ] )
    ; ( "service"
      , `List
          [ `Assoc
              [ ("id", `String service_id)
              ; ("type", `String "AtprotoPersonalDataServer")
              ; ("serviceEndpoint", endpoint) ] ] ) ]
  |> Id_resolver.Did.Document.of_yojson

let new_did_key () =
  Kleidos.K256.generate_keypair () |> snd |> Kleidos.K256.pubkey_to_did_key

let test_location db =
  let did = next_did () in
  let%lwt () = create_ok ~did db in
  let%lwt actor = Data_store.get_actor_by_identifier did db in
  let actor = Option.get actor in
  let expect name expected document =
    check bool name true
      (Result.map (Identity_util.find_location ~actor) document = Ok expected)
  in
  let open Identity_util in
  expect "here" Here (document actor) ;
  expect "with the whole ids" Here
    (document actor ~service_id:(did ^ "#atproto_pds") ~key_id:(did ^ "#atproto")) ;
  List.iter
    (fun endpoint ->
      expect (Yojson.Safe.to_string endpoint) Here (document actor ~endpoint) )
    [ `String ("HTTPS://" ^ String.uppercase_ascii Env.hostname ^ ":443/")
    ; `List [`String Env.host_endpoint]
    ; `Assoc [("pds", `String Env.host_endpoint)] ] ;
  List.iter
    (fun context ->
      expect (Yojson.Safe.to_string context) Here (document actor ~context) )
    [ `String "https://www.w3.org/ns/did/v1"
    ; `List [`String "https://www.w3.org/ns/did/v1"]
    ; `List [`String "https://www.w3.org/ns/did/v1"; `Assoc [("a", `String "b")]]
    ; `Assoc [("a", `String "b")] ] ;
  List.iter
    (fun endpoint ->
      expect endpoint (Elsewhere (Some endpoint))
        (document actor ~endpoint:(`String endpoint)) )
    [ "https://other.invalid"
    ; "http://" ^ Env.hostname
    ; Env.host_endpoint ^ ":8443"
    ; Env.host_endpoint ^ ".invalid"
    ; "" ] ;
  List.iter
    (fun endpoint ->
      expect
        (Yojson.Safe.to_string endpoint)
        (Elsewhere None) (document actor ~endpoint) )
    [`List []; `Assoc []; `List [`Assoc []]] ;
  expect "another service" (Elsewhere None)
    (document actor ~service_id:"#other") ;
  let key = new_did_key () in
  expect "another key"
    (Here_with_other_key (Some (Str.string_after key 8)))
    (document actor ~key) ;
  expect "no key" (Here_with_other_key None) (document actor ~key_id:"#other") ;
  Lwt.return_unit

let activate did db = Api.Server.ActivateAccount.activate_account ~did db

(* both at once, in either order *)
let test_activate_deleted db =
  Lwt_list.iter_s
    (fun delete_first ->
      let did = next_did () in
      let%lwt () = create_ok ~did db in
      let%lwt () = Data_store.deactivate_actor did db in
      let delete () =
        Api.Server.DeleteAccount.delete_account ~did db |> Lwt.map ignore
      in
      let%lwt result =
        if delete_first then
          let deleted = delete () in
          let%lwt result = activate did db in
          let%lwt () = deleted in
          Lwt.return result
        else
          let activated = activate did db in
          let%lwt () = delete () in
          activated
      in
      check bool "nothing else went wrong" true
        (result = Ok () || result = Error NoRepo) ;
      let%lwt actor = Data_store.get_actor_by_identifier did db in
      check found "it stays deleted" None (did_of actor) ;
      check bool "without a database" false (Sys.file_exists (user_db_path did)) ;
      Lwt.return_unit )
    [true; false; true; false]

(* the server stopped before the database was created. the pages need to load, so that
   its owner can activate it *)
let test_interrupted_early db =
  let did = next_did () in
  let%lwt () = create_ok ~did db in
  let%lwt () = User_store.with_closed did Lwt.return in
  remove_db_files (user_db_path did) ;
  let%lwt () =
    exec db
      (Printf.sprintf "UPDATE actors SET deactivated_at = 0 WHERE did = '%s'"
         did )
  in
  let%lwt avatar = Session.find_avatar did in
  check (option string) "no picture" None avatar ;
  let%lwt result = activate did db in
  check bool "activated" true (result = Ok ()) ;
  let%lwt repos = list_repos db in
  check page "and listed" ([did], None) repos ;
  Lwt.return_unit

let test_reserved_keys_are_forgotten db =
  let did = next_did () in
  let%lwt key = Data_store.reserve_key ~purpose:Signing ~did db in
  let%lwt signing_key =
    Data_store.create_migrating_actor ~did ~handle:"moving.invalid"
      ~email:"moving@example.invalid" ~password:"test-only" db
  in
  check (option string) "it's the account's key" key (Some signing_key) ;
  let reserved () =
    Util.Sqlite.use_pool db
      (Data_store.get_reserved_key_by_did ~purpose:Signing ~did)
    |> Lwt.map Option.is_some
  in
  let%lwt _ = Api.Server.CreateAccount.create_repo did in
  let%lwt is_reserved = reserved () in
  check bool "reserved until it's active" true is_reserved ;
  let%lwt result = activate did db in
  check bool "activated" true (Result.is_ok result) ;
  let%lwt is_reserved = reserved () in
  check bool "only the account has it now" false is_reserved ;
  Lwt.return_unit

let test_activation db =
  let activate did = activate did db in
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
  (* nobody knows its did, so it doesn't matter what that points to *)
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
  check bool "ipv4 range in ipv6" true (mem "::ffff:10.0.0.0/104" "10.200.0.1") ;
  check bool "only that range" false (mem "::ffff:10.0.0.0/104" "11.0.0.1") ;
  check bool "ipv4 address in ipv6" true (mem "::ffff:1.2.3.4" "1.2.3.4") ;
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

(* a handler can look at a limit itself *)
let test_limit_in_handler db =
  let handler =
    Xrpc.handler (fun _ ->
        raise
          (Rate_limiter.Rate_limit_exceeded
             { limit= 1
             ; duration_ms= 1000
             ; remaining_points= 0
             ; ms_before_next= 1000
             ; consumed_points= 2 } ) )
  in
  let%lwt status, _ = call db handler (request "/xrpc/com.example.limited") in
  check int "too many" 429 status ;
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
        ; ("by exactly what was typed", `Quick, with_db test_login)
        ; ("in public endpoints", `Quick, with_db test_public_endpoints)
        ; ("with spaces around the handle", `Quick, with_db test_check_handle)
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
        ; ("unless it can't be removed", `Quick, with_db test_failed_removal)
        ; ("with something that's taken", `Quick, with_db test_taken)
        ; ("at the same time", `Quick, with_db test_simultaneous_creation)
        ; ("with the same names", `Quick, with_db test_simultaneous_names)
        ; ("using the invite", `Quick, with_db test_invite_is_used_with_account)
        ; ("with any invite code", `Quick, with_db test_invite_codes)
        ; ("with a typed invite code", `Quick, with_db test_typed_invite_codes)
        ; ("newest invite codes first", `Quick, with_db test_list_invites)
        ; ("with the longest did", `Quick, with_db test_longest_did) ] )
    ; ( "list"
      , [ ("all accounts that have a repo", `Quick, with_db test_list_repos)
        ; ("some can't be read", `Quick, with_db test_unreadable) ] )
    ; ( "activate"
      , [ ("needs a repo", `Quick, with_db test_activation)
        ; ("find the pds", `Quick, with_db test_location)
        ; ("while it's deleted", `Quick, with_db test_activate_deleted)
        ; ("without a database", `Quick, with_db test_interrupted_early)
        ; ( "forgets reserved keys"
          , `Quick
          , with_db test_reserved_keys_are_forgotten ) ] )
    ; ( "rate limits"
      , [ ("find the address", `Quick, test_request_ip)
        ; ("know their proxies", `Quick, test_trusted_proxies)
        ; ("find the network", `Quick, test_networks)
        ; ("are by network", `Quick, with_db test_limits_by_network)
        ; ("can be in a handler", `Quick, with_db test_limit_in_handler)
        ; ("don't remember everything", `Quick, test_forgets_old_keys) ] ) ]
