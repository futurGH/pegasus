open Alcotest
open Pegasus

let did = "did:plc:identityupdatetest"

let handle = "identity-test.invalid"

let new_key () =
  Kleidos.K256.generate_keypair () |> snd |> Kleidos.K256.pubkey_to_did_key

let multikey did_key = String.sub did_key 8 (String.length did_key - 8)

let pds_key =
  Env.rotation_key |> Kleidos.derive_pubkey |> Kleidos.pubkey_to_did_key

(* moving to another host replaces this PDS's rotation key with that of the new
   one, but it's this PDS that has to sign that *)
let test_sign_without_own_key () =
  let new_host_key = new_key () in
  let unsigned : Plc.unsigned_operation =
    Operation
      { type'= "plc_operation"
      ; rotation_keys= [new_host_key]
      ; verification_methods= [("atproto", new_key ())]
      ; also_known_as= ["at://" ^ handle]
      ; services= []
      ; prev= Some "prev" }
  in
  match Plc.sign_operation Env.rotation_key unsigned with
  | Tombstone _ ->
      fail "expected an operation"
  | Operation {signature; rotation_keys; _} ->
      let msg =
        Plc.unsigned_operation_to_yojson unsigned |> Dag_cbor.encode_yojson
      in
      let signature =
        Base64.decode_exn ~pad:false ~alphabet:Base64.uri_safe_alphabet
          signature
        |> Bytes.of_string
      in
      check (list string) "keys are as asked" [new_host_key] rotation_keys ;
      check bool "signed by this PDS" true
        (Util.sig_matches_some_did_key ~did_keys:[pds_key] ~signature ~msg)

let test_can_sign_next () =
  let can_sign rotation_keys = Plc.can_sign_next ~rotation_keys in
  check bool "only key" true (can_sign [pds_key]) ;
  check bool "any position" true (can_sign [new_key (); pds_key]) ;
  check bool "other keys" false (can_sign [new_key ()]) ;
  check bool "no keys" false (can_sign [])

(* stands in for the plc directory; never talks to the real one *)
let with_directory callback f () =
  Lwt_main.run
    (let socket = Lwt_unix.socket PF_INET SOCK_STREAM 0 in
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
         (Cohttp_lwt_unix.Server.make ~callback ())
     in
     Lwt.finalize
       (fun () -> f ~endpoint:(Printf.sprintf "http://127.0.0.1:%d" port))
       (fun () -> Lwt.wakeup stopper () ; server) )

let entry ?(nullified = false) cid operation =
  `Assoc
    [ ("did", `String did)
    ; ("operation", operation)
    ; ("cid", `String cid)
    ; ("nullified", `Bool nullified)
    ; ("createdAt", `String "2026-12-28T00:00:00.000Z") ]

let operation ?(also_known_as = ["at://" ^ handle]) ?pds key =
  Plc.signed_operation_to_yojson
    (Operation
       { type'= "plc_operation"
       ; rotation_keys= [pds_key]
       ; verification_methods= [("atproto", key)]
       ; also_known_as
       ; services=
           Option.to_list pds
           |> List.map (fun endpoint : (string * Plc.service) ->
               ("atproto_pds", {type'= "AtprotoPersonalDataServer"; endpoint}) )
       ; prev= Some "prev"
       ; signature= "" } )

let delete (repo : Repository.t) rkey =
  Repository.apply_writes repo
    [ Delete
        { type'= "com.atproto.repo.applyWrites#delete"
        ; collection= "app.example.note"
        ; rkey
        ; swap_record= None } ]
    None
  |> Lwt.map ignore

let write (repo : Repository.t) rkey =
  Repository.apply_writes repo
    [ Create
        { type'= "com.atproto.repo.applyWrites#create"
        ; collection= "app.example.note"
        ; rkey= Some rkey
        ; value=
            `Assoc [("$type", `String "app.example.note")]
            |> Repository.Lex.repo_record_of_yojson |> Result.get_ok } ]
    None
  |> Lwt.map ignore

let test_import () =
  Lwt_main.run
    (let%lwt db = Data_store.connect ~create:true () in
     let key () = Kleidos.K256.generate_keypair () in
     let old_key, old_public = key () in
     let own_key, own_public = key () in
     let _, other_public = key () in
     let multikey key =
       Kleidos.K256.pubkey_to_did_key key
       |> multikey |> Kleidos.parse_multikey_str
     in
     let%lwt () =
       Data_store.create_actor db ~did ~handle ~email:"identity@example.invalid"
         ~password:"test-only"
         ~signing_key:(Kleidos.K256.privkey_to_multikey own_key)
         ~kem_key:
           ( Kleidos.P256.generate_keypair ()
           |> fst |> Kleidos.P256.privkey_to_multikey )
     in
     Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
     Lwt.finalize
       (fun () ->
         let%lwt here = Repository.load ~create:true did in
         let there =
           { here with
             key=
               Kleidos.K256.privkey_to_multikey old_key
               |> Kleidos.parse_multikey_str }
         in
         let export () =
           let%lwt repo = Repository.load did in
           let stream = Repository.export_car repo in
           Car.collect_stream stream
         in
         let import ?(earlier = [multikey old_public]) ~current car =
           let%lwt repo = Repository.load did in
           Repository.import_car repo
             ~signing_keys:(fun _ ->
               Lwt.return
                 Repository.{current; earlier= (fun () -> Lwt.return earlier)} )
             (Lwt_seq.return car)
           |> Lwt.map
                (Result.fold
                   ~ok:(fun _ -> "imported")
                   ~error:(function Failure e -> e | e -> Printexc.to_string e) )
         in
         let check_records expected =
           let%lwt records = User_store.get_all_record_cids here.db in
           check (list string) "records" expected
             ( List.map (fun (path, _) -> Filename.basename path) records
             |> List.sort String.compare ) ;
           Lwt.return_unit
         in
         let older =
           "this repository is older than the one that's already here"
         in
         let%lwt _ = Repository.put_initial_commit there in
         let%lwt () = write there "one" in
         let%lwt saved = export () in
         let%lwt () = write there "three" in
         let%lwt () = delete there "three" in
         let%lwt before_move = export () in
         let%lwt () = delete here "one" in
         let%lwt result =
           import before_move ~current:(multikey own_public) ~earlier:[]
         in
         check string "key it never had"
           "repository commit signature is invalid" result ;
         let%lwt result = import before_move ~current:(multikey own_public) in
         check string "nothing here yet" "imported" result ;
         let%lwt result = import before_move ~current:(multikey own_public) in
         check string "the same copy again" "imported" result ;
         let%lwt result = import saved ~current:(multikey own_public) in
         check string "older, and nothing written since the move" older result ;
         let%lwt () = write here "two" in
         let%lwt after_move = export () in
         let%lwt result = import before_move ~current:(multikey own_public) in
         check string "written since the move" older result ;
         let%lwt () = check_records ["one"; "two"] in
         (* the account moved on, so what's here was signed with an earlier key *)
         let%lwt result =
           import before_move ~current:(multikey other_public)
             ~earlier:[multikey old_public; multikey own_public]
         in
         check string "moved on" "imported" result ;
         let%lwt () = check_records ["one"] in
         let%lwt result = import after_move ~current:(multikey own_public) in
         check string "current key" "imported" result ;
         let%lwt () = check_records ["one"; "two"] in
         (* the account was somewhere else for a while, and is back without what
            was written there *)
         let%lwt () = write there "four" in
         let%lwt newer = export () in
         let%lwt _ = import after_move ~current:(multikey own_public) in
         let%lwt () = check_records ["one"; "two"] in
         let%lwt result = import newer ~current:(multikey own_public) in
         check string "newer copy from another host" "imported" result ;
         check_records ["four"; "one"; "two"] )
       (fun () ->
         let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
         Lwt.return_unit ) )

(* names from elsewhere, which stay when the handle changes *)
let aliases = ["at://alias.invalid"; "https://blog." ^ Env.hostname]

(* a directory that keeps what it's sent. [delay] is how long it takes to answer.
   [on_read] and [on_submit] can answer instead, and get what the usual answer is *)
let with_handles f =
  let logs = Hashtbl.create 2 in
  let as_usual answer = answer () in
  let on_read = ref as_usual in
  let on_submit = ref as_usual in
  let delay = ref 0. in
  let respond status body =
    Cohttp_lwt_unix.Server.respond_string ~status ~body ()
  in
  let callback _conn req body =
    let path = Cohttp.Request.uri req |> Uri.path in
    match (Cohttp.Request.meth req, String.split_on_char '/' path) with
    | `GET, [""; did; "log"; "audit"] ->
        !on_read
        @@ fun () ->
        let log = Hashtbl.find logs did in
        let%lwt () = Lwt_unix.sleep !delay in
        respond `OK (Yojson.Safe.to_string (`List log))
    | `POST, [""; did] ->
        let%lwt body = Cohttp_lwt.Body.to_string body in
        !on_submit
        @@ fun () ->
        let operation = Yojson.Safe.from_string body in
        let log = Hashtbl.find logs did in
        let last = Mist.Util.last log |> Option.get in
        let open Yojson.Safe.Util in
        if member "prev" operation = member "cid" last then (
          let cid = Printf.sprintf "op%d" (List.length log) in
          Hashtbl.replace logs did (log @ [entry cid operation]) ;
          respond `OK "" )
        else respond `Conflict "outdated"
    | _ ->
        respond `Not_found ""
  in
  with_directory callback (fun ~endpoint ->
      let%lwt db = Data_store.connect ~create:true () in
      let dids = [did; did ^ "2"] in
      let%lwt () =
        Lwt_list.iteri_s
          (fun i did ->
            let signing_key, public = Kleidos.K256.generate_keypair () in
            let handle = Printf.sprintf "start%d.%s" i Env.hostname in
            Hashtbl.replace logs did
              [ entry "op0"
                  (operation
                     ~also_known_as:(("at://" ^ handle) :: aliases)
                     (Kleidos.K256.pubkey_to_did_key public) ) ] ;
            Data_store.create_actor db ~did ~handle
              ~email:(Printf.sprintf "mail%d@test.%s" i Env.hostname)
              ~password:"test-only"
              ~signing_key:(Kleidos.K256.privkey_to_multikey signing_key)
              ~kem_key:
                ( Kleidos.P256.generate_keypair ()
                |> fst |> Kleidos.P256.privkey_to_multikey ) )
          dids
      in
      let update ?(did = did) ?(endpoint = endpoint) name =
        Identity_util.update_handle ~plc_endpoint:endpoint ~did
          ~handle:(name ^ "." ^ Env.hostname)
          db
        |> Lwt.map (function
          | Ok () ->
              "ok"
          | Error e ->
              Identity_util.update_handle_error_to_string e )
      in
      let check_names ?(did = did) ?in_directory message name =
        let full name = name ^ "." ^ Env.hostname in
        let%lwt actor = Data_store.get_actor_by_identifier did db in
        check string (message ^ ": here") (full name) (Option.get actor).handle ;
        let latest = Hashtbl.find logs did |> Mist.Util.last |> Option.get in
        check (list string)
          (message ^ ": in the directory")
          (("at://" ^ full (Option.value in_directory ~default:name)) :: aliases)
          Yojson.Safe.Util.(
            latest |> member "operation" |> member "alsoKnownAs"
            |> convert_each to_string ) ;
        Lwt.return_unit
      in
      let operations did = List.length (Hashtbl.find logs did) in
      Lwt.finalize
        (fun () -> f ~update ~check_names ~operations ~on_read ~on_submit ~delay)
        (fun () ->
          Lwt_list.iter_s
            (fun did ->
              let%lwt _ = Api.Server.DeleteAccount.delete_account ~did db in
              Lwt.return_unit )
            dids ) )

let test_handles =
  with_handles
    (fun ~update ~check_names ~operations ~on_read:_ ~on_submit:_ ~delay ->
      let other = did ^ "2" in
      let%lwt result = update "first" in
      check string "changed" "ok" result ;
      let%lwt () = check_names "changed" "first" in
      let%lwt result = update ~did:other "first" in
      check string "someone else's" "handle already taken" result ;
      let before = operations did in
      let not_a_handle =
        "handle can only contain letters, numbers, and hyphens, and can't \
         start or end with a hyphen"
      in
      let%lwt results = Lwt.both (update "mail0@test") (update "mail1@test") in
      check (pair string string) "email addresses"
        (not_a_handle, not_a_handle)
        results ;
      let%lwt result = update "First" in
      check string "their own handle" "ok" result ;
      check int "nothing is sent" before (operations did) ;
      let%lwt () = check_names "still the same" "first" in
      delay := 0.1 ;
      let%lwt results =
        Lwt.both (update "second")
          (let%lwt () = Lwt_unix.sleep 0.05 in
           update ~did:other "second" )
      in
      check (pair string string) "two people at once"
        ("ok", "handle already taken")
        results ;
      let%lwt () = check_names "the first one" "second" in
      let%lwt () = check_names ~did:other "the other one" "start1" in
      let third = update "third" in
      let%lwt results = Lwt.both third (update "fourth") in
      check (pair string string) "two changes at once" ("ok", "ok") results ;
      let%lwt () = check_names "the last one" "fourth" in
      let before = operations did in
      let%lwt results = Lwt.both (update "fifth") (update "fifth") in
      check (pair string string) "the same twice" ("ok", "ok") results ;
      check int "is sent once" (before + 1) (operations did) ;
      check int "no locks are left" 0 (Hashtbl.length Plc.updating) ;
      Lwt.return_unit )

let respond status body = Cohttp_lwt_unix.Server.respond_string ~status ~body ()

(* the directory has the change, but doesn't say so *)
let test_saved_despite_errors =
  with_handles
    (fun ~update ~check_names ~operations ~on_read ~on_submit ~delay:_ ->
      let as_usual answer = answer () in
      let save_and status answer =
        let%lwt _ = answer () in
        respond status ""
      in
      let%lwt () =
        Lwt_list.iteri_s
          (fun i status ->
            let name = Printf.sprintf "name%d" i in
            let before = operations did in
            on_submit := save_and status ;
            let%lwt result = update name in
            check string name "ok" result ;
            check int (name ^ " is saved once") (before + 1) (operations did) ;
            check_names name name )
          [`Bad_gateway; `Bad_request; `Conflict; `Precondition_failed]
      in
      (* and can't be asked about it either. nobody can know then *)
      let is_down = ref false in
      (on_read :=
         fun answer -> if !is_down then respond `Bad_gateway "" else answer ()
      ) ;
      (on_submit :=
         fun answer ->
           is_down := true ;
           save_and `Bad_gateway answer ) ;
      let%lwt result = update "unclear" in
      check string "unclear"
        "the handle wasn't changed: the PLC directory returned HTTP 502" result ;
      let%lwt () = check_names "unclear" "name3" ~in_directory:"unclear" in
      is_down := false ;
      let before = operations did in
      let%lwt result = update "unclear" in
      check string "tried again" "ok" result ;
      check int "it's there already" before (operations did) ;
      let%lwt () = check_names "tried again" "unclear" in
      (* they'd rather keep the one from before *)
      is_down := false ;
      let%lwt _ = update "unclear2" in
      is_down := false ;
      on_submit := as_usual ;
      let%lwt () = check_names "again" "unclear" ~in_directory:"unclear2" in
      let%lwt result = update "unclear" in
      check string "the one from before" "ok" result ;
      check_names "the one from before" "unclear" )

let () =
  Mirage_crypto_rng_unix.use_default () ;
  run "identity update"
    [ ( "signing"
      , [ ( "an operation without this PDS's key"
          , `Quick
          , test_sign_without_own_key )
        ; ("only when the directory accepts it", `Quick, test_can_sign_next) ]
      )
    ; ("repo", [("importing an older copy", `Quick, test_import)])
    ; ( "handles"
      , [ ("changing", `Quick, test_handles)
        ; ("saved despite errors", `Quick, test_saved_despite_errors) ] ) ]
