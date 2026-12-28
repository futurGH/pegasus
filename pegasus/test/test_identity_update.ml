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
let with_audit_log ?(status = `OK) body f () =
  let callback _conn req _body =
    let path = Cohttp.Request.uri req |> Uri.path in
    if path = "/" ^ did ^ "/log/audit" then
      Cohttp_lwt_unix.Server.respond_string ~status ~body ()
    else Cohttp_lwt_unix.Server.respond_string ~status:`Not_found ~body:"" ()
  in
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

(* how accounts from before 2023 start *)
let create_operation key =
  `Assoc
    [ ("type", `String "create")
    ; ("signingKey", `String key)
    ; ("recoveryKey", `String (new_key ()))
    ; ("handle", `String handle)
    ; ("service", `String "https://old.invalid")
    ; ("prev", `Null)
    ; ("sig", `String "") ]

let operation key =
  Plc.signed_operation_to_yojson
    (Operation
       { type'= "plc_operation"
       ; rotation_keys= [pds_key]
       ; verification_methods= [("atproto", key)]
       ; also_known_as= ["at://" ^ handle]
       ; services= []
       ; prev= Some "prev"
       ; signature= "" } )

let test_old_accounts () =
  let k1, k2, k3, undone = (new_key (), new_key (), new_key (), new_key ()) in
  let log =
    Yojson.Safe.to_string
      (`List
         [ entry "one" (create_operation k1)
         ; entry "two" (operation k2)
         ; entry "three" (operation k3)
         ; entry ~nullified:true "four" (operation undone) ] )
  in
  with_audit_log log
    (fun ~endpoint ->
      let%lwt latest = Plc.get_latest_operation ~endpoint did in
      ( match latest with
      | Error e ->
          fail e
      | Ok {cid; operation; _} ->
          check string "skips what was undone" "three" cid ;
          check
            (list (pair string string))
            "its keys"
            [("atproto", k3)]
            operation.verification_methods ) ;
      let%lwt keys = Plc.get_signing_keys ~endpoint did in
      check
        (result (list string) string)
        "every key the account had"
        (Ok (List.map multikey [k1; k2; k3] |> List.sort String.compare))
        keys ;
      Lwt.return_unit )
    ()

let fails ~endpoint =
  let%lwt latest = Plc.get_latest_operation ~endpoint did in
  check bool "is an error" true (Result.is_error latest) ;
  Lwt.return_unit

let () =
  Mirage_crypto_rng_unix.use_default () ;
  run "identity update"
    [ ( "signing"
      , [ ( "an operation without this PDS's key"
          , `Quick
          , test_sign_without_own_key )
        ; ("only when the directory accepts it", `Quick, test_can_sign_next) ]
      )
    ; ( "history"
      , [ ("starting in the old format", `Quick, test_old_accounts)
        ; ("empty", `Quick, with_audit_log "[]" fails)
        ; ( "unknown account"
          , `Quick
          , with_audit_log ~status:`Not_found "{}" fails ) ] ) ]
