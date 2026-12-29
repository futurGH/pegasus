open Alcotest
open Pegasus
open Lwt.Infix
module Json = Yojson.Safe
module Store = Space.Store

let did = "did:plc:spaceownertest"

let other_did = "did:plc:spaceothertest"

let space_type = "com.example.forum"

let personal = `Assoc [("$type", `String "com.atproto.personalspace.policy")]

let jwk =
  let raw = Kleidos.K256.normalize_pubkey_to_raw (fst Env.jwt_pubkey) in
  Oauth.Dpop.
    { crv= "secp256k1"
    ; kty= "EC"
    ; x= Jwt.b64_encode (Bytes.sub_string raw 0 32)
    ; y= Jwt.b64_encode (Bytes.sub_string raw 32 32) }

let limiters =
  List.map
    (fun name ->
      Rate_limiter.Shared.register ~name ~duration_ms:Util.Time.day
        ~points:1_000_000 ;
      Option.get (Rate_limiter.Shared.get name) )
    ["space-write-hour"; "space-write-day"]

(* requests *)

type auth =
  | Anonymous
  | Session of string
  | App of string  (** its scopes, besides atproto *)
  | Headers of (string * string) list
  | Website of string  (** signed in there, without an authorization header *)

let me = Session did

let auth_headers auth ~method_ ~target =
  match auth with
  | Anonymous | Website _ ->
      []
  | Headers headers ->
      headers
  | Session did ->
      [("Authorization", "Bearer " ^ fst (Jwt.generate_jwt did))]
  | App scope ->
      let now = Util.Time.now_s () in
      let token =
        Jwt.sign_jwt ~typ:"at+jwt" ~signing_key:Env.jwt_key
          (`Assoc
             [ ("sub", `String did)
             ; ("iat", `Int now)
             ; ("exp", `Int (now + 60))
             ; ("scope", `String ("atproto " ^ scope))
             ; ( "cnf"
               , `Assoc
                   [("jkt", `String (Oauth.Dpop.compute_jwk_thumbprint jwk))] )
             ] )
      in
      let encode json = Jwt.b64_encode (Json.to_string json) in
      let input =
        encode
          (`Assoc
             [ ("typ", `String "dpop+jwt")
             ; ("alg", `String "ES256K")
             ; ("jwk", Oauth.Dpop.ec_jwk_to_yojson jwk) ] )
        ^ "."
        ^ encode
            (`Assoc
               [ ("jti", `String (Oauth.Token.next_token_id "proof-"))
               ; ("htm", `String (Dream.method_to_string method_))
               ; ( "htu"
                 , `String
                     ( Env.host_endpoint
                     ^ List.hd (String.split_on_char '?' target) ) )
               ; ("iat", `Int now)
               ; ("nonce", `String (Oauth.Dpop.next_nonce ()))
               ; ( "ath"
                 , `String
                     Digestif.SHA256.(
                       digest_string token |> to_raw_string |> Jwt.b64_encode )
                 ) ] )
      in
      let signature =
        Kleidos.sign ~privkey:Env.jwt_key ~msg:(Bytes.of_string input)
      in
      [ ("Authorization", "DPoP " ^ token)
      ; ("DPoP", input ^ "." ^ Jwt.b64_encode (Bytes.to_string signature)) ]

let handlers =
  Api.Space_.
    [ ("createSpace", (`POST, CreateSpace.handler))
    ; ("updateSpace", (`POST, UpdateSpace.handler))
    ; ("deleteSpace", (`POST, DeleteSpace.handler))
    ; ("getSpace", (`GET, GetSpace.handler))
    ; ("listSpaces", (`GET, ListSpaces.handler))
    ; ("createRecord", (`POST, CreateRecord.handler))
    ; ("putRecord", (`POST, PutRecord.handler))
    ; ("deleteRecord", (`POST, DeleteRecord.handler))
    ; ("applyWrites", (`POST, ApplyWrites.handler))
    ; ("clearRecords", (`POST, ClearRecords.handler))
    ; ("getRecord", (`GET, GetRecord.handler))
    ; ("listRecords", (`GET, ListRecords.handler))
    ; ("getBlob", (`GET, GetBlob.handler))
    ; ("listBlobs", (`GET, ListBlobs.handler)) ]

let request ?body ?(query = []) ~auth db name =
  let method_, handler = List.assoc name handlers in
  let target =
    Uri.make
      ~path:("/xrpc/com.atproto.space." ^ name)
      ~query:(List.map (fun (k, v) -> (k, [v])) query)
      ()
    |> Uri.to_string
  in
  let headers =
    (if body = None then [] else [("Content-Type", "application/json")])
    @ auth_headers auth ~method_ ~target
  in
  Dream.request ~method_ ~target ~headers (Option.value body ~default:"")
  |> Dream.set_secret "test-only"
     @@ Dream.cookie_sessions
     @@ fun req ->
     let%lwt () =
       match auth with
       | Website did ->
           Pegasus.Session.log_in_did req did
       | _ ->
           Lwt.return_unit
     in
     (* like the server does *)
     Util.Http.limit_body (fun req -> handler ({req; db} : Xrpc.init)) req

let parse body = if body = "" then `Null else Json.from_string body

(* sends json, or a query for the methods that take one. returns the status and body *)
let call ?(auth = me) db name fields =
  let%lwt response =
    match fst (List.assoc name handlers) with
    | `POST ->
        request ~auth db name ~body:(Json.to_string (`Assoc fields))
    | _ ->
        request ~auth db name
          ~query:
            (List.map
               (fun (key, value) ->
                 ( key
                 , match value with
                   | `String s ->
                       s
                   | value ->
                       Json.to_string value ) )
               fields )
  in
  let%lwt body = Dream.body response in
  Lwt.return (Dream.status_to_int (Dream.status response), parse body)

let member = Json.Util.member

let text name json = Json.Util.(to_string (member name json))

let succeed ?auth db name fields =
  let%lwt status, body = call ?auth db name fields in
  if status <> 200 then
    failf "%s failed with %d: %s" name status (Json.to_string body) ;
  Lwt.return body

(* the message has to say something, since it's all that developers get to see *)
let refuse ?auth ?(why = "") db name fields (expected_status, expected_error) =
  let%lwt status, body = call ?auth db name fields in
  check (pair int string)
    (Printf.sprintf "%s %s %s" name (Json.to_string (`Assoc fields)) why)
    (expected_status, expected_error)
    (status, if body = `Null then "" else text "error" body) ;
  check bool "has a message" true (String.length (text "message" body) > 5) ;
  Lwt.return_unit

let invalid = (400, "InvalidRequest")

let insufficient_scope = (401, "InsufficientScope")

(* accounts *)

let remove_store did =
  Hashtbl.remove User_store.pool_cache did ;
  let file = Util.Constants.user_db_filepath did in
  List.iter
    (fun suffix -> try Sys.remove (file ^ suffix) with Sys_error _ -> ())
    [""; "-wal"; "-shm"]

let create_account db did name =
  remove_store did ;
  let%lwt () =
    Data_store.create_actor db ~did ~handle:(name ^ ".invalid")
      ~email:(name ^ "@example.invalid")
      ~password:"test-only"
      ~signing_key:(Kleidos.privkey_to_multikey Env.jwt_key)
      ~kem_key:Kleidos.P256.(generate_keypair () |> fst |> privkey_to_multikey)
  in
  User_store.connect ~create:true did >|= ignore

let with_db f () =
  let path = Filename.temp_file "pegasus-spaces-test" ".db" in
  let accounts = [(did, "space-owner"); (other_did, "space-other")] in
  Lwt_main.run
    (let%lwt db =
       Util.Sqlite.connect ~create:true (Uri.of_string ("sqlite3://" ^ path))
     in
     Lwt.finalize
       (fun () ->
         let%lwt () = Migrations.run_migrations Data_store db in
         Data_store.pool := Some db ;
         let%lwt () =
           Lwt_list.iter_s
             (fun (did, name) -> create_account db did name)
             accounts
         in
         List.iter (fun limiter -> Rate_limiter.reset limiter ~key:did) limiters ;
         let%lwt () = f db in
         let%lwt () =
           Lwt_list.iter_s
             (fun (did, _) ->
               match Hashtbl.find_opt User_store.pool_cache did with
               | Some store ->
                   User_store.wait_for_tidying store
               | None ->
                   Lwt.return_unit )
             accounts
         in
         check int "no locks are left" 0 (Hashtbl.length User_store.write_locks) ;
         Lwt.return_unit )
       (fun () ->
         let%lwt () =
           Lwt_list.iter_s
             (fun (did, _) ->
               let%lwt () =
                 match Hashtbl.find_opt User_store.pool_cache did with
                 | Some {db; _} ->
                     Caqti_lwt_unix.Pool.drain db
                 | None ->
                     Lwt.return_unit
               in
               Lwt.return (remove_store did) )
             accounts
         in
         Data_store.pool := None ;
         let%lwt () = Caqti_lwt_unix.Pool.drain db in
         List.iter
           (fun suffix ->
             try Sys.remove (path ^ suffix) with Sys_error _ -> () )
           [""; "-wal"; "-shm"] ;
         Lwt.return_unit ) )

(* spaces *)

let uri ?(authority = did) ?(space_type = space_type) skey =
  Printf.sprintf "at:space/%s/%s/%s" authority space_type skey

let create_space ?auth ?(space_type = space_type) db skey =
  succeed ?auth db "createSpace"
    [ ("spaceType", `String space_type)
    ; ("skey", `String skey)
    ; ("policy", personal) ]
  >|= text "space"

(* in someone else's space, which doesn't have to be known here *)
let foreign = uri ~authority:"did:web:forum.example.com" "lobby"

let in_repo ?(repo = did) space fields =
  ("space", `String space) :: ("repo", `String repo) :: fields

let at ?repo space path fields =
  match String.split_on_char '/' path with
  | [collection; rkey] ->
      in_repo ?repo space
        (("collection", `String collection) :: ("rkey", `String rkey) :: fields)
  | _ ->
      invalid_arg path

let apply writes = [("writes", `List writes)]

let record text = `Assoc [("text", `String text)]

(* the cid of a blob that nobody has *)
let no_blob = Cid.to_string (Cid.create Raw (Bytes.of_string "a"))

let put ?auth ?(value = record "hi") db space path =
  succeed ?auth db "putRecord" (at space path [("record", value)])

let list_records ?auth ?(fields = []) db space =
  succeed ?auth db "listRecords" (in_repo space fields)

let paths page =
  Json.Util.(member "records" page |> to_list)
  |> List.map (fun record ->
      text "collection" record ^ "/" ^ text "rkey" record )

let check_paths ?auth ?fields db space expected =
  let%lwt page = list_records ?auth ?fields db space in
  check (list string) "records" expected (paths page) ;
  Lwt.return_unit

let get_text ?auth db space path =
  succeed ?auth db "getRecord" (at space path [])
  >|= fun json -> text "text" (member "value" json)

(* tests *)

let test_manage db =
  let%lwt space = create_space db "general" in
  check string "its address" (uri "general") space ;
  let%lwt found = succeed db "getSpace" [("space", `String space)] in
  check string "what it's like"
    (Json.to_string (`Assoc [("space", `String space); ("policy", personal)]))
    (Json.to_string found) ;
  let%lwt () =
    refuse db "createSpace"
      [ ("spaceType", `String space_type)
      ; ("skey", `String "general")
      ; ("policy", personal) ]
      (400, "SpaceAlreadyExists")
  in
  let%lwt named =
    succeed db "createSpace"
      [("spaceType", `String space_type); ("policy", personal)]
    >|= text "space"
  in
  ( match Util.Space_uri.parse_space named with
  | Some {authority; space_type= t; skey} ->
      check string "its authority" did authority ;
      check string "its type" space_type t ;
      check bool "has a new key" true (Mist.Tid.is_valid skey)
  | None ->
      failf "invalid address: %s" named ) ;
  let%lwt () = put db space "com.example.post/a" >|= ignore in
  let%lwt body =
    succeed db "updateSpace" [("space", `String space); ("policy", personal)]
  in
  check bool "nothing to say" true (body = `Null) ;
  let%lwt () = check_paths db space ["com.example.post/a"] in
  let%lwt () =
    Lwt_list.iter_s
      (fun () ->
        let%lwt body = succeed db "deleteSpace" [("space", `String space)] in
        check bool "nothing to say" true (body = `Null) ;
        Lwt.return_unit )
      [(); ()]
  in
  let not_found = (400, "SpaceNotFound") in
  let%lwt () = refuse db "getSpace" [("space", `String space)] not_found in
  let%lwt () =
    refuse db "updateSpace"
      [("space", `String space); ("policy", personal)]
      not_found
  in
  let%lwt () =
    refuse db "createRecord"
      (in_repo space
         [ ("collection", `String "com.example.post")
         ; ("record", record "too late") ] )
      not_found
  in
  let%lwt () = check_paths db space [] in
  let never = [("space", `String (uri "never"))] in
  let%lwt () = refuse db "getSpace" never not_found in
  let%lwt () = refuse db "deleteSpace" never not_found in
  (* it can be created again, but nothing comes back *)
  let%lwt _ = create_space db "general" in
  check_paths db space []

let test_policies db =
  let create policy =
    [ ("spaceType", `String space_type)
    ; ("skey", `String "policies")
    ; ("policy", policy) ]
  in
  let policy ?(fields = []) name = `Assoc (("$type", `String name) :: fields) in
  let unsupported = (400, "UnsupportedPolicy") in
  let refused =
    [ (policy "com.atproto.memberspace.policy", unsupported)
    ; ( policy "com.atproto.memberspace.policy"
          ~fields:[("publicRead", `Bool true)]
      , unsupported )
    ; ( policy "com.atproto.managedspace.policy"
          ~fields:[("managingApp", `String "did:web:example.com#forum")]
      , unsupported )
    ; (policy "com.example.policy", unsupported)
    ; (policy "com.atproto.personalspace.policy#main", unsupported)
    ; (policy "", unsupported)
    ; (`Assoc [], invalid)
    ; (`Assoc [("$type", `Int 1)], invalid)
    ; (`String "com.atproto.personalspace.policy", invalid)
    ; (`Null, invalid)
    ; (`List [], invalid) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (policy, expected) ->
        refuse db "createSpace" (create policy) expected )
      refused
  in
  let%lwt space =
    succeed db "createSpace"
      (create
         (policy "com.atproto.personalspace.policy"
            ~fields:[("publicRead", `Bool true)] ) )
    >|= text "space"
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (policy, expected) ->
        refuse db "updateSpace"
          [("space", `String space); ("policy", policy)]
          expected )
      refused
  in
  let%lwt found = succeed db "getSpace" [("space", `String space)] in
  check string "only what's enforced" (Json.to_string personal)
    (Json.to_string (member "policy" found)) ;
  Lwt.return_unit

let write kind path fields =
  match String.split_on_char '/' path with
  | [collection; rkey] ->
      `Assoc
        ( ("$type", `String ("com.atproto.space.applyWrites#" ^ kind))
        :: ("collection", `String collection)
        :: ((if rkey = "" then [] else [("rkey", `String rkey)]) @ fields) )
  | _ ->
      invalid_arg path

let create_ ?(text = "hi") path = write "create" path [("value", record text)]

let update_ ?(text = "hi") path = write "update" path [("value", record text)]

let delete_ path = write "delete" path []

(* apps find out from a space's rev that something in it has changed *)
let test_space_rev db =
  let%lwt own = create_space db "own" in
  let path = "com.example.post/a" in
  let rev space =
    let%lwt body = succeed db "listSpaces" [] in
    let view =
      List.find
        (fun view -> text "space" view = space)
        Json.Util.(to_list (member "spaces" body))
    in
    Lwt.return
      ( match member "spaceRev" view with
      | `String rev ->
          check bool "a tid" true (Mist.Tid.is_valid rev) ;
          Some rev
      | _ ->
          None )
  in
  let%lwt () = rev own >|= check (option string) "nothing yet" None in
  let%lwt _ =
    Lwt_list.fold_left_s
      (fun last (name, fields, is_change) ->
        let%lwt () = succeed db name fields >|= ignore in
        let%lwt next = rev own in
        check bool (name ^ " is a change") is_change (next > last) ;
        check bool "never goes back" true (next >= last) ;
        Lwt.return next )
      None
      [ ("putRecord", at own path [("record", record "a")], true)
      ; ("putRecord", at own path [("record", record "b")], true)
      ; ("applyWrites", in_repo own (apply []), false)
      ; ("applyWrites", in_repo own (apply [write "delete" path []]), true)
      ; ("deleteRecord", at own path [], false)
      ; ("clearRecords", in_repo own [], false)
      ; ("putRecord", at own path [("record", record "a")], true)
      ; ("clearRecords", in_repo own [], true) ]
  in
  (* the clock can be wrong for a while *)
  let future =
    Mist.Tid.of_timestamp_ms
      (Int64.of_int (Util.Time.now_ms () + Util.Time.day))
  in
  let%lwt {db= user_db; _} = User_store.connect did in
  let%lwt () =
    Util.Sqlite.use_pool user_db (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        C.exec
          Caqti_request.Infix.(
            Caqti_type.(string ->. unit) "UPDATE space_writer SET space_rev = ?" )
          future )
  in
  let%lwt () = put db own path >|= ignore in
  let%lwt next = rev own in
  check bool "still a later one" true (next > Some future) ;
  let%lwt () = put db foreign path >|= ignore in
  let%lwt () =
    rev foreign >|= check (option string) "only its authority knows" None
  in
  let%lwt () = succeed db "deleteSpace" [("space", `String own)] >|= ignore in
  let%lwt own = create_space db "own" in
  rev own >|= check (option string) "starts again" None

let bad_spaces =
  [ ""
  ; "at:space/"
  ; "at:space/" ^ did
  ; "at:space/" ^ did ^ "/" ^ space_type
  ; uri "a" ^ "/"
  ; uri "a" ^ "#b"
  ; uri "a" ^ "?b=c"
  ; uri "."
  ; uri ".."
  ; uri ""
  ; uri "a b"
  ; uri "a\000"
  ; uri "%61"
  ; uri (String.make 513 'a')
  ; uri ~space_type:"forum" "a"
  ; uri ~space_type:"*" "*"
  ; uri ~authority:"example.com" "a"
  ; uri ~authority:"self" "a"
  ; "at://" ^ did ^ "/" ^ space_type ^ "/a"
  ; uri "a" ^ "/" ^ did ^ "/com.example.post/a"
  ; uri (String.make 9000 'a') ]

let test_invalid_input db =
  let%lwt space = create_space db "a" in
  let post = "com.example.post" in
  let%lwt () =
    Lwt_list.iter_s
      (fun bad ->
        let space = ("space", `String bad) in
        let repo = [("repo", `String did)] in
        let key = [("collection", `String post); ("rkey", `String "a")] in
        Lwt_list.iter_s
          (fun (name, fields) -> refuse db name (space :: fields) invalid)
          [ ("getSpace", [])
          ; ("deleteSpace", [])
          ; ("updateSpace", [("policy", personal)])
          ; ("createRecord", repo @ key @ [("record", record "a")])
          ; ("putRecord", repo @ key @ [("record", record "a")])
          ; ("deleteRecord", repo @ key)
          ; ("applyWrites", repo @ [("writes", `List [])])
          ; ("clearRecords", repo)
          ; ("getRecord", repo @ key)
          ; ("listRecords", repo)
          ; ("listBlobs", repo)
          ; ("getBlob", repo @ [("cid", `String no_blob)]) ] )
      bad_spaces
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (space_type, skey) ->
        refuse db "createSpace"
          [("spaceType", space_type); ("skey", skey); ("policy", personal)]
          invalid )
      [ (`String "forum", `String "a")
      ; (`String "", `String "a")
      ; (`String "*", `String "a")
      ; (`Int 1, `String "a")
      ; (`Null, `String "a")
      ; (`String space_type, `String "")
      ; (`String space_type, `String ".")
      ; (`String space_type, `String "..")
      ; (`String space_type, `String "a/b")
      ; (`String space_type, `String "*")
      ; (`String space_type, `String (String.make 513 'a'))
      ; (`String space_type, `Int 1) ]
  in
  (* the longest that are allowed *)
  let%lwt _ = create_space db (String.make 512 'a') in
  let%lwt () =
    Lwt_list.iter_s
      (fun (collection, rkey) ->
        let key =
          [("collection", `String collection); ("rkey", `String rkey)]
        in
        Lwt_list.iter_s
          (fun (name, fields) ->
            refuse db name (in_repo space (key @ fields)) invalid )
          [ ("createRecord", [("record", record "a")])
          ; ("putRecord", [("record", record "a")])
          ; ("deleteRecord", [])
          ; ("getRecord", []) ] )
      [ ("post", "a")
      ; ("", "a")
      ; ("*", "a")
      ; ("com.example.post/a", "b")
      ; (post, "")
      ; (post, ".")
      ; (post, "..")
      ; (post, "a/b")
      ; (post, String.make 513 'a') ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields, expected) ->
        refuse db name (in_repo space fields) expected )
      [ ("listRecords", [("limit", `Int 0)], invalid)
      ; ("listRecords", [("limit", `Int (-1))], invalid)
      ; ("listRecords", [("limit", `Int 1001)], invalid)
      ; ("listRecords", [("limit", `String "many")], invalid)
      ; ("listRecords", [("limit", `String "99999999999999999999")], invalid)
      ; ("listRecords", [("collection", `String "post")], invalid)
      ; ("listRecords", [("excludeValues", `String "maybe")], invalid)
      ; ("listRecords", [("cursor", `String "a")], (400, "InvalidCursor"))
      ; ( "listRecords"
        , [("cursor", `String (post ^ "/a/b"))]
        , (400, "InvalidCursor") )
      ; ("listBlobs", [("limit", `Int 0)], invalid)
      ; ("listBlobs", [("limit", `Int 1001)], invalid)
      ; ("listBlobs", [("cursor", `String "a")], (400, "InvalidCursor"))
      ; ("getBlob", [("cid", `String "a")], invalid)
      ; ("getBlob", [("cid", `String "")], invalid) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun (fields, expected) -> refuse db "listSpaces" fields expected)
      [ ([("limit", `Int 0)], invalid)
      ; ([("limit", `Int 101)], invalid)
      ; ([("spaceDid", `String "self")], invalid)
      ; ([("spaceDid", `String "*")], invalid)
      ; ([("spaceType", `String "*")], invalid)
      ; ([("cursor", `String (uri "a" ^ "/"))], (400, "InvalidCursor")) ]
  in
  let key = [("collection", `String post); ("rkey", `String "a")] in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields) ->
        Lwt_list.iter_s
          (fun repo ->
            refuse db name
              (("space", `String space) :: ("repo", `String repo) :: fields)
              invalid )
          [""; "a"; "space-owner.invalid"; "did:plc:"; "at://" ^ did] )
      [ ("createRecord", key @ [("record", record "a")])
      ; ("putRecord", key @ [("record", record "a")])
      ; ("deleteRecord", key)
      ; ("applyWrites", apply [])
      ; ("clearRecords", [])
      ; ("getRecord", key)
      ; ("listRecords", [])
      ; ("getBlob", [("cid", `String no_blob)])
      ; ("listBlobs", []) ]
  in
  (* bodies that aren't what the method takes *)
  Lwt_list.iter_s
    (fun (name, (method_, _)) ->
      if method_ = `GET then
        (* nothing at all, and the same thing twice *)
        Lwt_list.iter_s
          (fun query ->
            let%lwt response = request ~auth:me db name ~query in
            check int name
              (if name = "listSpaces" && query = [] then 200 else 400)
              (Dream.status_to_int (Dream.status response)) ;
            Lwt.return_unit )
          [ []
          ; [ ("space", space)
            ; ("space", uri "b")
            ; ("repo", did)
            ; ("limit", "1")
            ; ("limit", "2") ] ]
      else
        Lwt_list.iter_s
          (fun body ->
            let%lwt response = request ~auth:me db name ~body in
            check int
              (name ^ " " ^ body)
              400
              (Dream.status_to_int (Dream.status response)) ;
            Lwt.return_unit )
          [ ""
          ; "null"
          ; "[]"
          ; "{"
          ; "{}"
          ; {|{"space": 1}|}
          ; {|{"space": "\ud83d"}|}
          ; {|{"space": null, "repo": null}|}
          ; Printf.sprintf {|{"space": ["%s"], "repo": "%s"}|} space did ] )
    handlers

let test_records db =
  let%lwt own = create_space db "own" in
  Lwt_list.iter_s
    (fun space ->
      let post = "com.example.post" in
      let%lwt created =
        succeed db "createRecord"
          (in_repo space
             [("collection", `String post); ("record", record "first")] )
      in
      let created_uri = text "uri" created in
      let rkey =
        match Util.Space_uri.parse_record created_uri with
        | Some {space= s; author; collection; rkey} ->
            check string "in the space" space (Util.Space_uri.space_to_string s) ;
            check string "by the account" did author ;
            check string "in the collection" post collection ;
            check bool "has a new key" true (Mist.Tid.is_valid rkey) ;
            rkey
        | None ->
            failf "invalid address: %s" created_uri
      in
      check string "not checked" "unknown" (text "validationStatus" created) ;
      let%lwt found =
        succeed db "getRecord" (at space (post ^ "/" ^ rkey) [])
      in
      let expected =
        `Assoc [("$type", `String post); ("text", `String "first")]
      in
      check string "same address" created_uri (text "uri" found) ;
      check string "same cid" (text "cid" created) (text "cid" found) ;
      check bool "same value" true (Json.equal expected (member "value" found)) ;
      check string "its cid"
        (Cid.to_string (Cid.create Dcbor (Dag_cbor.encode_yojson expected)))
        (text "cid" found) ;
      let path = post ^ "/named" in
      let%lwt () =
        succeed db "createRecord"
          (at space path [("record", record "a"); ("validate", `Bool false)])
        >|= fun body ->
        check bool "nothing about validation" true
          (List.sort compare (Json.Util.keys body) = ["cid"; "uri"])
      in
      let%lwt () =
        refuse db "createRecord"
          (at space path [("record", record "b")])
          (400, "RecordAlreadyExists")
      in
      let%lwt () = get_text db space path >|= check string "unchanged" "a" in
      let%lwt () = put db space path ~value:(record "b") >|= ignore in
      let%lwt () = get_text db space path >|= check string "updated" "b" in
      let%lwt () = put db space (post ^ "/new") >|= ignore in
      let%lwt () =
        Lwt_list.iter_s
          (fun () ->
            let%lwt body = succeed db "deleteRecord" (at space path []) in
            check string "an empty object" "{}" (Json.to_string body) ;
            Lwt.return_unit )
          [(); ()]
      in
      let%lwt () =
        refuse db "getRecord" (at space path []) (400, "RecordNotFound")
      in
      check_paths db space [post ^ "/new"; post ^ "/" ^ rkey] )
    [own; foreign]

let test_apply_writes db =
  let space = foreign in
  let%lwt body = succeed db "applyWrites" (in_repo space (apply [])) in
  check string "nothing to do" {|{"results":[]}|} (Json.to_string body) ;
  let%lwt () = put db space "com.example.post/old" >|= ignore in
  let%lwt body =
    succeed db "applyWrites"
      (in_repo space
         (apply
            [ create_ "com.example.post/"
            ; update_ "com.example.post/old" ~text:"changed"
            ; delete_ "com.example.post/old"
            ; create_ "com.example.like/a"
            ; create_ "com.example.post/" ] ) )
  in
  let results = Json.Util.(to_list (member "results" body)) in
  check (list string) "in the same order"
    [ "createResult"
    ; "updateResult"
    ; "deleteResult"
    ; "createResult"
    ; "createResult" ]
    (List.map
       (fun result ->
         Scanf.sscanf (text "$type" result) "com.atproto.space.applyWrites#%s"
           Fun.id )
       results ) ;
  check string "nothing about what was deleted"
    {|{"$type":"com.atproto.space.applyWrites#deleteResult"}|}
    (Json.to_string (List.nth results 2)) ;
  check string "the address"
    (space ^ "/" ^ did ^ "/com.example.like/a")
    (text "uri" (List.nth results 3)) ;
  check string "not checked" "unknown"
    (text "validationStatus" (List.nth results 3)) ;
  let%lwt before = list_records db space in
  check int "records" 3 (List.length (paths before)) ;
  (* all or nothing *)
  let too_large = String.make Star.max_value_length 'a' in
  let%lwt () =
    Lwt_list.iter_s
      (fun (last, expected) ->
        refuse db "applyWrites"
          (in_repo space (apply [create_ "com.example.post/b"; last]))
          expected )
      [ (create_ "com.example.like/a", (400, "RecordAlreadyExists"))
      ; (create_ "com.example.post/b", (400, "RecordAlreadyExists"))
      ; (update_ "com.example.like/b", (400, "RecordNotFound"))
      ; (delete_ "com.example.like/b", (400, "RecordNotFound"))
      ; (create_ "com.example.post/c" ~text:too_large, invalid)
      ; (create_ "com.example.post/..", invalid)
      ; (create_ "post/a", invalid)
      ; (write "update" "com.example.post/" [("value", record "a")], invalid)
      ; (write "create" "com.example.post/c" [], invalid)
      ; (write "create" "com.example.post/c" [("value", `Null)], invalid)
      ; (write "replace" "com.example.post/c" [("value", record "a")], invalid)
      ; (`Null, invalid)
      ; (`Assoc [], invalid) ]
  in
  let%lwt after = list_records db space in
  check string "nothing changed" (Json.to_string before) (Json.to_string after) ;
  let creates count = List.init count (fun _ -> create_ "com.example.many/") in
  let%lwt () =
    refuse db "applyWrites" (in_repo space (apply (creates 201))) invalid
  in
  let%lwt body =
    succeed db "applyWrites" (in_repo space (apply (creates 200)))
  in
  let uris =
    List.map (text "uri") Json.Util.(to_list (member "results" body))
  in
  check bool "keys are in the order of the writes" true
    (List.sort_uniq String.compare uris = uris) ;
  check int "all of them" 200 (List.length uris) ;
  Lwt.return_unit

let test_clear db =
  let%lwt own = create_space db "own" in
  let%lwt () =
    Lwt_list.iter_s
      (fun space ->
        let%lwt () = put db space "com.example.post/a" >|= ignore in
        let%lwt () = put db space "com.example.like/a" >|= ignore in
        (* as if the server had published them *)
        let%lwt store = User_store.connect did in
        Store.transact store (fun tx ->
            Store.apply_writes tx
              (Option.get (Util.Space_uri.parse_space space))
              (List.map
                 (fun collection ->
                   Store.Create
                     { collection
                     ; rkey= "self"
                     ; value=
                         Mist.Lex.repo_record_of_yojson (record "a")
                         |> Result.get_ok } )
                 Space.Policy.published_collections ) )
        >|= ignore )
      [own; foreign]
  in
  (* what the server published isn't theirs to change, in any space *)
  let%lwt () =
    Lwt_list.iter_s
      (fun (space, collection) ->
        let path = collection ^ "/self" in
        let value = [("record", record "a")] in
        let%lwt () = refuse db "createRecord" (at space path value) invalid in
        let%lwt () = refuse db "putRecord" (at space path value) invalid in
        let%lwt () = refuse db "deleteRecord" (at space path []) invalid in
        Lwt_list.iter_s
          (fun write ->
            refuse db "applyWrites" (in_repo space (apply [write])) invalid )
          [create_ path; update_ path; delete_ path] )
      (List.concat_map
         (fun space ->
           List.map
             (fun collection -> (space, collection))
             Space.Policy.published_collections )
         [own; foreign] )
  in
  let clear ?auth space = succeed ?auth db "clearRecords" (in_repo space []) in
  let app =
    App
      "space:com.example.forum?authority=*&action=delete&collection=com.example.post"
  in
  let%lwt _, body = call db "clearRecords" (in_repo own []) ~auth:app in
  check string "why it's refused"
    {|{"error":"InsufficientScope","message":"scope doesn't allow delete on all collections in this repo"}|}
    (Json.to_string body) ;
  let%lwt () =
    succeed db "deleteRecord" (at own "com.example.like/a" []) >|= ignore
  in
  let%lwt body = clear own ~auth:app in
  check string "an empty object" "{}" (Json.to_string body) ;
  let kept =
    List.map (fun name -> name ^ "/self") Space.Policy.published_collections
  in
  let%lwt () = check_paths db own kept in
  let%lwt () = clear own >|= ignore in
  let%lwt () = check_paths db own kept in
  (* here they're not from the server that has the space *)
  let%lwt () = clear foreign >|= ignore in
  let%lwt () = check_paths db foreign [] in
  let empty = uri ~authority:other_did "never" in
  let%lwt () = clear empty ~auth:app >|= ignore in
  (* a record that's added after the app's access was checked *)
  let%lwt () = put db empty "com.example.post/a" >|= ignore in
  let%lwt store = User_store.connect did in
  let%lwt cleared =
    User_store.with_write_lock store (fun () ->
        let cleared = call db "clearRecords" (in_repo empty []) ~auth:app in
        let%lwt () = Lwt_unix.sleep 0.2 in
        let%lwt _ =
          Store.read store (fun conn ->
              Store.apply_writes
                {store; conn; changed_blobs= []; released_blobs= []}
                (Option.get (Util.Space_uri.parse_space empty))
                [ Create
                    { collection= "com.example.like"
                    ; rkey= "a"
                    ; value= Mist.Lex.String_map.empty } ] )
        in
        Lwt.return cleared )
  in
  let%lwt status, body = cleared in
  check (pair int string) "it looks again" insufficient_scope
    (status, text "error" body) ;
  let%lwt () =
    check_paths db empty ["com.example.post/a"; "com.example.like/a"]
  in
  let%lwt () = clear empty >|= ignore in
  (* an app without access can't even find out that there's nothing *)
  Lwt_list.iter_s
    (fun scope ->
      refuse db "clearRecords" (in_repo empty []) insufficient_scope
        ~auth:(App scope) ~why:scope )
    [ "transition:generic"
    ; "space:com.example.forum?authority=*&action=read"
    ; "space:com.example.forum?authority=*&action=create&collection=*"
    ; "space:com.example.other?authority=*&collection=*"
    ; Printf.sprintf "space:com.example.forum?authority=%s&collection=*" did ]

let test_own_repo_only db =
  let%lwt space = create_space db "own" in
  let%lwt () = put db space "com.example.post/a" >|= ignore in
  let path = "com.example.post/a" in
  let value = [("record", record "a")] in
  let%lwt () =
    Lwt_list.iter_s
      (fun (auth, repo) ->
        let%lwt () =
          Lwt_list.iter_s
            (fun (name, fields) ->
              refuse db name fields (403, "Forbidden") ~auth )
            [ ("createRecord", at ~repo space path value)
            ; ("putRecord", at ~repo space path value)
            ; ("deleteRecord", at ~repo space path [])
            ; ("applyWrites", in_repo ~repo space (apply [delete_ path]))
            ; ("clearRecords", in_repo ~repo space []) ]
        in
        Lwt_list.iter_s
          (fun (name, fields) ->
            refuse db name fields (400, "RepoNotFound") ~auth )
          [ ("getRecord", at ~repo space path [])
          ; ("listRecords", in_repo ~repo space [])
          ; ("getBlob", in_repo ~repo space [("cid", `String no_blob)])
          ; ("listBlobs", in_repo ~repo space []) ] )
      [ (Session other_did, did)
      ; (me, other_did)
      ; (App "space:*?authority=*&collection=*&manage=delete", other_did)
      ; (me, "did:plc:nobody") ]
  in
  let not_authorized = (400, "NotAuthorized") in
  let%lwt () =
    Lwt_list.iter_s
      (fun (auth, space) ->
        let%lwt () =
          refuse db "getSpace" [("space", `String space)] not_authorized ~auth
        in
        let%lwt () =
          refuse db "updateSpace"
            [("space", `String space); ("policy", personal)]
            not_authorized ~auth
        in
        refuse db "deleteSpace" [("space", `String space)] not_authorized ~auth )
      [ (Session other_did, space)
      ; (Session other_did, uri "never")
      ; (me, foreign)
      ; ( App "space:*?authority=*&action=read_self&manage=update&manage=delete"
        , foreign ) ]
  in
  (* everyone has their own repo *)
  let auth = Session other_did in
  let%lwt () =
    succeed ~auth db "putRecord"
      (at ~repo:other_did space path [("record", record "theirs")])
    >|= ignore
  in
  let%lwt () = get_text db space path >|= check string "mine" "hi" in
  succeed ~auth db "getRecord" (at ~repo:other_did space path [])
  >|= fun json ->
  check string "theirs" "theirs" (text "text" (member "value" json))

let test_authentication db =
  let%lwt space = create_space db "own" in
  let bearer token = Headers [("Authorization", "Bearer " ^ token)] in
  let access, refresh = Jwt.generate_jwt did in
  let service =
    Jwt.generate_service_jwt ~did ~aud:Env.did ~lxm:"com.atproto.space.getSpace"
      ~signing_key:Env.jwt_key
  in
  let basic =
    Headers
      [ ( "Authorization"
        , "Basic " ^ Base64.encode_string ("admin:" ^ Env.admin_password) ) ]
  in
  let path = "com.example.post/a" in
  let requests =
    [ ("createSpace", [("spaceType", `String space_type); ("policy", personal)])
    ; ("updateSpace", [("space", `String space); ("policy", personal)])
    ; ("deleteSpace", [("space", `String space)])
    ; ("getSpace", [("space", `String space)])
    ; ("listSpaces", [])
    ; ("createRecord", at space path [("record", record "a")])
    ; ("putRecord", at space path [("record", record "a")])
    ; ("deleteRecord", at space path [])
    ; ("applyWrites", in_repo space (apply [create_ path]))
    ; ("clearRecords", in_repo space [])
    ; ("getRecord", at space path [])
    ; ("listRecords", in_repo space [])
    ; ( "getBlob"
      , in_repo space
          [ ( "cid"
            , `String (Cid.to_string (Cid.create Raw (Bytes.of_string "a"))) )
          ] )
    ; ("listBlobs", in_repo space []) ]
  in
  check (list string) "every method" (List.map fst handlers)
    (List.map fst requests) ;
  let refuse_all what auth expected_status =
    Lwt_list.iter_s
      (fun (name, fields) ->
        let%lwt status, _ = call ~auth db name fields in
        check int (name ^ " with " ^ what) expected_status status ;
        Lwt.return_unit )
      requests
  in
  let%lwt () = refuse_all "nothing" Anonymous 401 in
  let%lwt () = refuse_all "the website" (Website did) 401 in
  let%lwt () = refuse_all "the admin password" basic 401 in
  let%lwt () = refuse_all "a refresh token" (bearer refresh) 400 in
  let%lwt () = refuse_all "a service token" (bearer service) 400 in
  let%lwt () = refuse_all "garbage" (bearer "a.b.c") 400 in
  let%lwt () =
    refuse_all "an app without access"
      (App "transition:generic transition:chat.bsky repo:* blob:*/*") 401
  in
  let%lwt () = Data_store.deactivate_actor did db in
  let%lwt () = refuse_all "a deactivated account" (bearer access) 400 in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt () = check_paths db space [] in
  succeed db "getSpace" [("space", `String space)] >|= ignore

(* whether an app may do each thing. records are written to com.example.post *)
let test_scopes db =
  let post = "com.example.post" in
  let path = post ^ "/a" in
  let%lwt own = create_space db "own" in
  let reads = ["read"; "list"] in
  let writes = ["create"; "update"; "delete"] in
  let manage = ["getSpace"] in
  let cases =
    [ ( "space:com.example.forum?collection=com.example.post"
      , reads @ manage @ writes )
      (* only scopes for the public repo were ever written like this *)
    ; ( "space:com.example.forum?collection=com.example.post&action=create,update"
      , [] )
    ; ( "space:com.example.forum?collection=com.example.post&action=create&action=update"
      , ["create"; "update"] )
    ; ( "space:com.example.forum?collection=com.example.post&action=create"
      , ["create"] )
    ; ("space:com.example.forum?collection=*&action=update", ["update"])
    ; ("space:com.example.forum?collection=com.example.*", [])
    ; ("space:com.example.forum?action=delete&collection=*", ["delete"])
    ; ("space:com.example.forum?action=read_self", reads @ manage)
    ; ("space:com.example.forum?action=read", reads @ manage)
    ; ("space:com.example.forum?collection=com.example.like", reads @ manage)
    ; ("space:com.example.other?collection=*", [])
    ; ("space:*?collection=*", reads @ manage @ writes)
      (* no space type to take the collections from *)
    ; ("space:*", reads @ manage)
    ; ("space:com.example.forum?skey=own&action=read_self", reads @ manage)
    ; ("space:com.example.forum?skey=other&collection=*", [])
    ; ( Printf.sprintf "space:com.example.forum?authority=%s&action=read_self"
          did
      , reads @ manage )
    ; ( Printf.sprintf "space:com.example.forum?authority=%s&collection=*"
          other_did
      , [] )
    ; ("space:com.example.forum?authority=*&action=read_self", reads @ manage)
    ; ( "space:com.example.forum?action=read_self&manage=update"
      , reads @ manage @ ["updateSpace"] )
    ; ( "space:com.example.forum?action=read_self&manage=delete"
      , reads @ manage @ ["deleteSpace"] )
    ; ("repo:com.example.post", [])
    ; ("transition:generic", []) ]
  in
  let resolved scope =
    Oauth.Scopes.(of_string scope |> resolve_self ~did |> scopes_to_string)
  in
  let float = `Assoc [("a", `Float 1.5)] in
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields) ->
        refuse db name fields insufficient_scope ~why:"nothing else matters"
          ~auth:(App (resolved "space:com.example.forum?action=read_self")) )
      [ ("createRecord", at own path [("record", float)])
      ; ("putRecord", at own path [("record", float)])
      ; ( "applyWrites"
        , in_repo own (apply [write "create" path [("value", float)]]) ) ]
  in
  Lwt_list.iter_s
    (fun (scope, allowed) ->
      let auth = App (resolved scope) in
      let attempt what name fields =
        let%lwt status, body = call ~auth db name fields in
        let message =
          Printf.sprintf "%s with %s: %s" what scope (Json.to_string body)
        in
        if List.mem what allowed then check int message 200 status
        else (
          check int message 401 status ;
          check string message "InsufficientScope" (text "error" body) ) ;
        Lwt.return_unit
      in
      let value = [("record", record "a")] in
      let reset () = succeed db "clearRecords" (in_repo own []) >|= ignore in
      let%lwt () = reset () in
      let%lwt () = attempt "create" "putRecord" (at own path value) in
      let%lwt () = reset () in
      let%lwt () = attempt "create" "createRecord" (at own path value) in
      let%lwt () = reset () in
      let%lwt () =
        attempt "create" "applyWrites" (in_repo own (apply [create_ path]))
      in
      let%lwt () = put db own path >|= ignore in
      let%lwt () = attempt "update" "putRecord" (at own path value) in
      let%lwt () =
        attempt "update" "applyWrites" (in_repo own (apply [update_ path]))
      in
      let%lwt () = attempt "read" "getRecord" (at own path []) in
      let%lwt () = attempt "list" "listRecords" (in_repo own []) in
      let%lwt () = attempt "list" "listBlobs" (in_repo own []) in
      let%lwt () =
        attempt "delete" "applyWrites" (in_repo own (apply [delete_ path]))
      in
      let%lwt () = put db own path >|= ignore in
      let%lwt () = attempt "delete" "deleteRecord" (at own path []) in
      let%lwt () = put db own path >|= ignore in
      let%lwt () = attempt "delete" "clearRecords" (in_repo own []) in
      let%lwt () = attempt "getSpace" "getSpace" [("space", `String own)] in
      let%lwt () =
        attempt "updateSpace" "updateSpace"
          [("space", `String own); ("policy", personal)]
      in
      let%lwt () =
        attempt "deleteSpace" "deleteSpace" [("space", `String own)]
      in
      if List.mem "deleteSpace" allowed then create_space db "own" >|= ignore
      else Lwt.return_unit )
    cases

let test_manage_scopes db =
  let create skey =
    ("spaceType", `String space_type)
    :: ("policy", personal)
    :: Option.fold skey ~none:[] ~some:(fun skey -> [("skey", `String skey)])
  in
  let app = Printf.sprintf "space:com.example.forum?authority=%s%s" did in
  let%lwt () =
    Lwt_list.iter_s
      (fun (scope, skey, is_allowed) ->
        let auth = App scope in
        if is_allowed then
          succeed db "createSpace" (create skey) ~auth >|= ignore
        else
          refuse db "createSpace" (create skey) insufficient_scope ~auth
            ~why:scope )
      [ (app "&manage=create", Some "a", true)
      ; (app "&manage=create", None, true)
      ; (app "&manage=create&skey=b", Some "b", true)
      ; (app "&manage=create&skey=c", Some "d", false)
        (* the key isn't the one that it may use *)
      ; (app "&manage=create&skey=c", None, false)
      ; (app "&manage=update&manage=delete", Some "c", false)
      ; (app "&collection=*", Some "c", false)
      ; ("space:com.example.other?authority=*&manage=create", Some "c", false)
      ; ( Printf.sprintf "space:com.example.forum?authority=%s&manage=create"
            other_did
        , Some "c"
        , false ) ]
  in
  let%lwt () = put db foreign "com.example.post/a" >|= ignore in
  let%lwt _ = create_space db "z" ~space_type:"com.example.other" in
  let list_spaces ?auth fields =
    let%lwt body = succeed ?auth db "listSpaces" fields in
    Lwt.return
      (List.map (text "space") Json.Util.(to_list (member "spaces" body)))
  in
  let everything = "space:*?authority=*&action=read_self" in
  let by_type = ("spaceType", `String space_type) in
  let by_authority = ("spaceDid", `String did) in
  let%lwt all = list_spaces [] in
  check int "all of them" 5 (List.length all) ;
  let%lwt () =
    list_spaces [] ~auth:(App everything) >|= check (list string) "same" all
  in
  Lwt_list.iter_s
    (fun (scope, fields, is_allowed) ->
      if is_allowed then list_spaces fields ~auth:(App scope) >|= ignore
      else
        refuse db "listSpaces" fields insufficient_scope ~auth:(App scope)
          ~why:scope )
    [ (app "&action=read_self", [], false)
    ; (app "&action=read_self", [by_type], false)
    ; (app "&action=read_self", [by_authority], false)
    ; (app "&action=read_self", [by_type; by_authority], true)
    ; (app "&action=read_self&skey=a", [by_type; by_authority], false)
    ; (app "&action=create&collection=*", [by_type; by_authority], false)
    ; ("space:com.example.forum?authority=*", [by_type], true)
    ; ("space:com.example.forum?authority=*", [], false)
    ; ( Printf.sprintf "space:*?authority=%s&action=read_self" did
      , [by_authority]
      , true )
    ; (Printf.sprintf "space:*?authority=%s&action=read_self" did, [], false) ]

let declare ?(collections = ["com.example.post"]) nsid =
  `Assoc
    [ ("lexicon", `Int 1)
    ; ("id", `String nsid)
    ; ( "defs"
      , `Assoc
          [ ( "main"
            , `Assoc
                [ ("type", `String "space")
                ; ("key", `String "any")
                ; ( "collections"
                  , `List (List.map (fun c -> `String c) collections) ) ] ) ] )
    ]
  |> Hermes_cli.Parser.parse_lexicon_doc
  |> Ttl_cache.String_cache.set Lexicon_resolver.schema_cache nsid

let forget nsid =
  Lexicon_resolver.clear_schema_cache nsid ;
  Ttl_cache.String_cache.remove Lexicon_resolver.last_declarations nsid ;
  Ttl_cache.String_cache.remove Lexicon_resolver.failed_declarations nsid

(* as if it had just been tried *)
let fail_lookup nsid =
  Lexicon_resolver.clear_schema_cache nsid ;
  Ttl_cache.String_cache.set Lexicon_resolver.failed_declarations nsid "down"

(* an app that doesn't say which collections it needs gets the ones that the space
   type declares when they're used *)
let test_declared_collections db =
  let%lwt space = create_space db "own" in
  let app ?(more = "") () =
    App (Printf.sprintf "space:%s?authority=%s%s" space_type did more)
  in
  let auth = app () in
  let fields collection =
    at space (collection ^ "/a") [("record", record "a")]
  in
  let refuse_ ?why ?(auth = auth) collection expected =
    Lwt_list.iter_s
      (fun name -> refuse ?why ~auth db name (fields collection) expected)
      ["createRecord"; "putRecord"]
  in
  let unavailable = (500, "LexiconUnavailable") in
  forget space_type ;
  fail_lookup space_type ;
  let%lwt () = refuse_ "com.example.post" unavailable in
  let%lwt () =
    refuse db "applyWrites" ~auth
      (in_repo space
         (apply [create_ "com.example.post/a"; create_ "com.example.like/a"]) )
      unavailable
  in
  (* only for what the write turns out to be *)
  let may_update =
    App
      (Printf.sprintf
         "space:%s?authority=%s&action=create \
          space:%s?authority=%s&action=update&collection=com.example.post"
         space_type did space_type did )
  in
  let%lwt () = refuse_ "com.example.post" unavailable ~auth:may_update in
  let%lwt () = put db space "com.example.post/a" >|= ignore in
  let%lwt () = put db space "com.example.post/a" ~auth:may_update >|= ignore in
  let%lwt () =
    succeed db "deleteRecord" (at space "com.example.post/a" []) >|= ignore
  in
  (* it doesn't matter for anything else *)
  let%lwt () = check_paths ~auth db space [] in
  let%lwt () = succeed ~auth db "clearRecords" (in_repo space []) >|= ignore in
  let%lwt () =
    refuse db "deleteRecord"
      (fields "com.example.post")
      insufficient_scope
      ~auth:(app () ~more:"&action=create")
  in
  let%lwt () =
    succeed db "createRecord"
      (fields "com.example.like")
      ~auth:
        ( match app () with
        | App scope ->
            App (scope ^ " " ^ scope ^ "&collection=com.example.like")
        | auth ->
            auth )
    >|= ignore
  in
  let%lwt () =
    refuse db "clearRecords" (in_repo space []) unavailable ~auth
      ~why:"there's a like, which could be declared"
  in
  forget space_type ;
  declare space_type ;
  let%lwt () = put db space ~auth "com.example.post/a" >|= ignore in
  let%lwt () = refuse_ "com.example.like" insufficient_scope in
  let%lwt () =
    refuse db "clearRecords" (in_repo space []) insufficient_scope ~auth
  in
  let%lwt () =
    refuse db "applyWrites" ~auth
      (in_repo space
         (apply [create_ "com.example.post/b"; create_ "com.example.like/b"]) )
      insufficient_scope
  in
  let%lwt () =
    refuse_ "com.example.post" insufficient_scope
      ~auth:(app () ~more:"&action=delete")
  in
  (* a declaration can change *)
  declare space_type ~collections:["com.example.post"; "com.example.like"] ;
  let%lwt () = put db space ~auth "com.example.like/a" >|= ignore in
  let%lwt () = succeed ~auth db "clearRecords" (in_repo space []) >|= ignore in
  (* one that can't be looked up anymore still counts *)
  fail_lookup space_type ;
  let%lwt () = put db space ~auth "com.example.like/a" >|= ignore in
  let%lwt () = refuse_ "com.example.other" insufficient_scope in
  forget space_type ; Lwt.return_unit

let test_declaration_lookups () =
  let nsid = "com.example.lookups" in
  let spec collections : Hermes_cli.Lexicon_types.space_spec =
    {key= "any"; title= None; title_lang= None; collections; description= None}
  in
  let calls = ref 0 in
  let answer = ref (Lwt.return_error "not set") in
  let look_up ?(wanted = ["com.example.a"]) () =
    Lexicon_resolver.declared_collections nsid ~wanted ~resolve:(fun _ ->
        incr calls ; !answer )
  in
  let result = Alcotest.(result (list string) string) in
  forget nsid ;
  Lwt_main.run
    ( answer := Lwt.return_error "down" ;
      let%lwt () = look_up () >|= check result "fails" (Error "down") in
      let%lwt () = look_up () >|= check result "fails" (Error "down") in
      check int "not tried again right away" 1 !calls ;
      forget nsid ;
      answer := Lwt.fail_with "broken" ;
      let%lwt () =
        look_up () >|= check result "fails" (Error {|Failure("broken")|})
      in
      forget nsid ;
      calls := 0 ;
      let waiting, waker = Lwt.wait () in
      answer := waiting ;
      let lookups = List.init 10 (fun _ -> look_up ()) in
      Lwt.wakeup waker (Ok (spec ["com.example.a"])) ;
      let%lwt results = Lwt.all lookups in
      List.iter (check result "all get it" (Ok ["com.example.a"])) results ;
      check int "only asked once" 1 !calls ;
      answer := Lwt.return_error "down" ;
      let%lwt () =
        look_up () >|= check result "the last one" (Ok ["com.example.a"])
      in
      Ttl_cache.String_cache.remove Lexicon_resolver.failed_declarations nsid ;
      Lexicon_resolver.declaration_timeout := 0.05 ;
      let waiting, waker = Lwt.wait () in
      answer := waiting ;
      let known = look_up () in
      check bool "doesn't wait for a new one" false (Lwt.is_sleeping known) ;
      let%lwt () =
        known >|= check result "the last one" (Ok ["com.example.a"])
      in
      let other = look_up () ~wanted:["com.example.a"; "com.example.b"] in
      check bool "unless it needs more" true (Lwt.is_sleeping other) ;
      let changed = ["com.example.b"; "com.example.a"] in
      Lwt.wakeup waker (Ok (spec changed)) ;
      let%lwt () = other >|= check result "the new one" (Ok changed) in
      answer := Lwt.return_ok (spec ["com.example.b"]) ;
      let%lwt () =
        look_up () >|= check result "at once" (Ok ["com.example.b"])
      in
      answer := fst (Lwt.wait ()) ;
      let%lwt () =
        Lwt_unix.with_timeout 5. look_up
        >|= check result "the last one, after a while" (Ok ["com.example.b"])
      in
      forget nsid ;
      let%lwt () =
        Lwt_unix.with_timeout 5. look_up
        >|= check result "gives up" (Error "timed out")
      in
      forget nsid ;
      let name i = Printf.sprintf "com.example.%026d" i in
      answer := Lwt.return_ok (spec (List.init 2000 name)) ;
      let%lwt () =
        look_up ()
        >|= check result "too many" (Error "it declares too many collections")
      in
      Lexicon_resolver.declaration_timeout := 10. ;
      check int "nothing is left" 0
        (Hashtbl.length Lexicon_resolver.declaration_lookups) ;
      forget nsid ;
      Lwt.return_unit )

let rec nest depth inner =
  if depth = 0 then inner else `List [nest (depth - 1) inner]

let test_record_values db =
  let space = foreign in
  let cid = Cid.to_string (Cid.create Raw (Bytes.of_string "a")) in
  let blob =
    [ ("$type", `String "blob")
    ; ("ref", `Assoc [("$link", `String cid)])
    ; ("mimeType", `String "text/plain")
    ; ("size", `Int 1) ]
  in
  let without key fields = List.remove_assoc key fields in
  let raw json = Json.from_string json in
  let field value = `Assoc [("a", value)] in
  let%lwt () =
    Lwt_list.iter_s
      (fun (why, value) ->
        let%lwt () =
          Lwt_list.iter_s
            (fun name ->
              refuse db name
                (at space "com.example.post/a" [("record", value)])
                invalid ~why )
            ["createRecord"; "putRecord"]
        in
        refuse db "applyWrites"
          (in_repo space
             (apply [write "create" "com.example.post/a" [("value", value)]]) )
          invalid ~why )
      [ ("null", `Null)
      ; ("array", `List [])
      ; ("string", `String "a")
      ; ("bytes", raw {|{"$bytes": "AAAA"}|})
      ; ("link", `Assoc [("$link", `String cid)])
      ; ("blob", `Assoc blob)
      ; ("another type", raw {|{"$type": "com.example.like"}|})
      ; ("empty type", raw {|{"$type": ""}|})
      ; ("null type", raw {|{"$type": null}|})
      ; ("number type", raw {|{"$type": 1}|})
      ; ("nested type", field (raw {|{"$type": 1}|}))
      ; ("nested empty type", field (raw {|[{"$type": ""}]|}))
      ; ("float", field (`Float 1.5))
      ; ("nested float", field (raw {|[{"b": [0.1]}]|}))
      ; ("large integer", field (raw "9007199254740992"))
      ; ("larger integer", field (raw "-99999999999999999999999"))
      ; ("invalid utf-8", field (`String "\xff"))
      ; ("invalid utf-8 in a key", `Assoc [("\xff", `Int 1)])
      ; ("__proto__", field (raw {|{"__proto__": {}}|}))
      ; ("long key", `Assoc [(String.make 8193 'a', `Int 1)])
      ; ("bad base64", field (raw {|{"$bytes": "A"}|}))
      ; ("bytes with more", field (raw {|{"$bytes": "AAAA", "b": 1}|}))
      ; ("bytes that aren't text", field (raw {|{"$bytes": 1}|}))
      ; ("bad link", field (raw {|{"$link": "a"}|}))
      ; ( "link with more"
        , field (`Assoc [("$link", `String cid); ("b", `Int 1)]) )
      ; ("empty link", field (raw {|{"$link": "bafkqaaa"}|}))
      ; ( "old blob"
        , field (`Assoc [("cid", `String cid); ("mimeType", `String "a/b")]) )
      ; ("blob without ref", field (`Assoc (without "ref" blob)))
      ; ("blob without size", field (`Assoc (without "size" blob)))
      ; ("blob without mimeType", field (`Assoc (without "mimeType" blob)))
      ; ("blob with more", field (`Assoc (("b", `Int 1) :: blob)))
      ; ( "blob with negative size"
        , field (`Assoc (("size", `Int (-1)) :: without "size" blob)) )
      ; ( "blob with bad mimeType"
        , field (`Assoc (("mimeType", `String "a") :: without "mimeType" blob))
        )
      ; ("deep", field (nest 257 (`Int 1)))
      ; ("very deep", field (nest 100_000 (`Int 1)))
      ; ("too many items", field (`List (List.init 131_073 (fun _ -> `Int 1))))
      ; ( "too large"
        , field
            (`List (List.init 5 (fun _ -> `String (String.make 220_000 'a'))))
        ) ]
  in
  let%lwt () =
    Lwt_list.iter_s
      (fun value ->
        let%lwt response =
          request ~auth:me db "putRecord"
            ~body:
              (Printf.sprintf
                 {|{"space": "%s", "repo": "%s", "collection": "com.example.post", "rkey": "a", "record": {"a": %s}}|}
                 space did value )
        in
        check int value 400 (Dream.status_to_int (Dream.status response)) ;
        Lwt.return_unit )
      ["1e400"; "NaN"; "Infinity"; "-Infinity"; {|"\ud83d"|}; "\"\xff\""; "{"]
  in
  let%lwt () =
    refuse db "putRecord"
      (at space "com.example.post/a" [("record", field (`Assoc blob))])
      (400, "BlobNotFound")
  in
  let%lwt () = check_paths db space [] in
  Lwt_list.iteri_s
    (fun i value ->
      let path = Printf.sprintf "com.example.post/%d" i in
      let%lwt written = put db space path ~value in
      let%lwt found = succeed db "getRecord" (at space path []) in
      check string "same cid" (text "cid" written) (text "cid" found) ;
      check bool "same value" true
        (Json.equal
           (Json.sort
              (`Assoc
                 ( ("$type", `String "com.example.post")
                 :: without "$type" (Json.Util.to_assoc value) ) ) )
           (Json.sort (member "value" found)) ) ;
      Lwt.return_unit )
    [ `Assoc []
    ; raw {|{"$type": "com.example.post"}|}
    ; raw {|{"a": null, "b": [null, {}], "": "empty"}|}
    ; raw {|{"a": {"$type": "com.example.whatever", "b": true}}|}
    ; raw {|{"a": 9007199254740991, "b": -9007199254740991, "c": 0}|}
    ; raw {|{"a": {"$bytes": "AAECAw"}, "b": {"$bytes": ""}}|}
    ; field (`Assoc [("$link", `String cid)])
    ; field (`String "\xf0\x9f\x91\x8b \000")
    ; field (nest 256 (`Int 1))
    ; field (`List (List.init 131_072 (fun _ -> `Int 1)))
    ; `Assoc [(String.make 8192 'a', `Int 1)]
    ; field (`Assoc [("cid", `String "a"); ("mimeType", `String "a/b")]) ]

let test_validation db =
  let nsid = "com.example.validated" in
  `Assoc
    [ ("lexicon", `Int 1)
    ; ("id", `String nsid)
    ; ( "defs"
      , `Assoc
          [ ( "main"
            , Json.from_string
                {|{"type": "record", "key": "literal:self", "record": {
                    "type": "object", "required": ["text"],
                    "properties": {"text": {"type": "string", "maxLength": 5}}
                  }}|}
            ) ] ) ]
  |> Hermes_cli.Parser.parse_lexicon_doc
  |> Ttl_cache.String_cache.set Lexicon_resolver.schema_cache nsid ;
  let validate = ("validate", `Bool true) in
  let good = nsid ^ "/self" in
  let%lwt () =
    Lwt_list.iter_s
      (fun (path, value) ->
        let%lwt () =
          Lwt_list.iter_s
            (fun name ->
              refuse db name
                (at foreign path [validate; ("record", value)])
                invalid )
            ["createRecord"; "putRecord"]
        in
        refuse db "applyWrites"
          (in_repo foreign
             (validate :: apply [write "create" path [("value", value)]]) )
          invalid )
      [ (good, record "too long")
      ; (good, `Assoc [])
      ; (nsid ^ "/other", record "hi") ]
  in
  let%lwt body =
    succeed db "createRecord"
      (at foreign good [validate; ("record", record "hi")])
  in
  check string "checked" "valid" (text "validationStatus" body) ;
  let%lwt body =
    succeed db "putRecord" (at foreign good [validate; ("record", record "hi")])
  in
  check string "checked" "valid" (text "validationStatus" body) ;
  let%lwt body =
    succeed db "applyWrites"
      (in_repo foreign (validate :: apply [delete_ good; create_ good]))
  in
  check string "checked" "valid"
    (text "validationStatus"
       (List.nth Json.Util.(to_list (member "results" body)) 1) ) ;
  Lwt.return_unit

let all_pages ?(fields = []) db name ~items =
  let rec go pages cursor =
    let fields =
      match cursor with
      | Some cursor ->
          ("cursor", `String cursor) :: fields
      | None ->
          fields
    in
    let%lwt page = succeed db name fields in
    let pages = Json.Util.(to_list (member items page)) :: pages in
    match member "cursor" page with
    | `String cursor ->
        go pages (Some cursor)
    | `Null ->
        check bool "the cursor is left out" false
          (List.mem "cursor" (Json.Util.keys page)) ;
        Lwt.return (List.rev pages)
    | _ ->
        fail "invalid cursor"
  in
  let%lwt pages = go [] None in
  let%lwt from_empty_cursor = go [] (Some "") in
  check int "an empty cursor starts at the first page" (List.length pages)
    (List.length from_empty_cursor) ;
  Lwt.return pages

let test_pages db =
  let space = foreign in
  let%lwt () =
    succeed db "applyWrites"
      (in_repo space
         (apply
            ( List.init 7 (fun i ->
                  create_ (Printf.sprintf "com.example.b/%d" i) )
            @ [create_ "com.example.a/9"; create_ "com.example.b.c/9"] ) ) )
    >|= ignore
  in
  let all =
    ["com.example.b/6"; "com.example.b/5"; "com.example.b/4"; "com.example.b/3"]
    @ ["com.example.b/2"; "com.example.b/1"; "com.example.b/0"]
    @ ["com.example.b.c/9"; "com.example.a/9"]
  in
  let pages ?(fields = []) () =
    all_pages db "listRecords" ~items:"records" ~fields:(in_repo space fields)
  in
  let get_paths pages =
    paths (`Assoc [("records", `List (List.concat pages))])
  in
  let%lwt () = check_paths db space all in
  let%lwt () =
    Lwt_list.iter_s
      (fun (limit, sizes) ->
        let%lwt pages = pages ~fields:[("limit", `Int limit)] () in
        check (list string) "all of them" all (get_paths pages) ;
        check (list int) "sizes" sizes (List.map List.length pages) ;
        Lwt.return_unit )
      [ (1, [1; 1; 1; 1; 1; 1; 1; 1; 1; 0])
      ; (4, [4; 4; 1])
      ; (9, [9; 0])
      ; (1000, [9]) ]
  in
  let%lwt () =
    let%lwt pages =
      pages
        ~fields:[("limit", `Int 3); ("collection", `String "com.example.b")]
        ()
    in
    check (list string) "only one collection"
      (List.filteri (fun i _ -> i < 7) all)
      (get_paths pages) ;
    Lwt.return_unit
  in
  let%lwt () =
    let%lwt pages = pages ~fields:[("excludeValues", `Bool true)] () in
    check (list string) "the same" all (get_paths pages) ;
    List.iter
      (fun record ->
        check (list string) "no value"
          ["cid"; "collection"; "rkey"]
          (List.sort compare (Json.Util.keys record)) )
      (List.concat pages) ;
    Lwt.return_unit
  in
  let%lwt () =
    check_paths db space
      ["com.example.b/0"; "com.example.b.c/9"; "com.example.a/9"]
      ~fields:[("cursor", `String "com.example.b/1")]
  in
  let%lwt () =
    check_paths db space []
      ~fields:
        [ ("cursor", `String "com.example.a/9")
        ; ("collection", `String "com.example.b") ]
  in
  (* pages stay a reasonable size, and there's always something on them *)
  let large = String.make 900_000 'a' in
  let%lwt () =
    Lwt_list.iter_s
      (fun i ->
        put db space (Printf.sprintf "com.example.z/%d" i) ~value:(record large)
        >|= ignore )
      [0; 1; 2; 3; 4]
  in
  let large =
    List.init 5 (fun i -> Printf.sprintf "com.example.z/%d" (4 - i))
  in
  let%lwt pages_ = pages () in
  check (list string) "all of them" (large @ all) (get_paths pages_) ;
  check (list int) "sizes" [2; 2; 10] (List.map List.length pages_) ;
  let%lwt pages_ = pages ~fields:[("limit", `Int 1)] () in
  check (list string) "all of them" (large @ all) (get_paths pages_) ;
  let%lwt pages_ = pages ~fields:[("excludeValues", `Bool true)] () in
  check (list int) "sizes" [14] (List.map List.length pages_) ;
  Lwt.return_unit

let test_list_spaces db =
  let names = List.init 5 (fun i -> Printf.sprintf "space-%d" i) in
  let%lwt own = Lwt_list.map_s (create_space db) names in
  let%lwt () = put db foreign "com.example.post/a" >|= ignore in
  let%lwt () = put db (List.hd own) "com.example.post/a" >|= ignore in
  let list_spaces fields = all_pages db "listSpaces" ~items:"spaces" ~fields in
  let names pages = List.map (text "space") (List.concat pages) in
  let%lwt () =
    Lwt_list.iter_s
      (fun (limit, sizes) ->
        let%lwt pages = list_spaces [("limit", `Int limit)] in
        check (list string) "all of them" (own @ [foreign]) (names pages) ;
        check (list int) "sizes" sizes (List.map List.length pages) ;
        Lwt.return_unit )
      [(1, [1; 1; 1; 1; 1; 1; 0]); (4, [4; 2]); (100, [6])]
  in
  let%lwt () =
    list_spaces [("spaceDid", `String did); ("limit", `Int 2)]
    >|= names
    >|= check (list string) "own" own
  in
  let%lwt () =
    list_spaces [("spaceDid", `String "did:web:forum.example.com")]
    >|= names
    >|= check (list string) "someone else's" [foreign]
  in
  let%lwt () =
    list_spaces [("spaceType", `String "com.example.nothing")]
    >|= names
    >|= check (list string) "another type" []
  in
  let%lwt pages = list_spaces [] in
  let views = List.concat pages in
  check (list string) "nothing that isn't known" ["space"]
    (Json.Util.keys (List.nth views 1)) ;
  let view = List.hd views in
  let%lwt store = User_store.connect did in
  let%lwt repo =
    Store.read store (fun conn ->
        Store.get_repo conn
          (Option.get (Util.Space_uri.parse_space (List.hd own))) )
  in
  let ({rev; hash} : Store.repo) = Option.get repo in
  check string "rev" rev (text "repoRev" view) ;
  check string "hash"
    (Json.to_string (Dag_cbor.to_yojson (`Bytes (Lthash.digest hash))))
    (Json.to_string (member "data" view)) ;
  Lwt.return_unit

let test_blobs db =
  let%lwt store = User_store.connect did in
  let upload text =
    let data = Bytes.of_string text in
    let cid = Cid.create Raw data in
    let%lwt _ = User_store.put_blob store cid "text/html" data in
    Lwt.return (Cid.to_string cid)
  in
  let file cid =
    `Assoc
      [ ("$type", `String "blob")
      ; ("ref", `Assoc [("$link", `String cid)])
      ; ("mimeType", `String "text/html")
      ; ("size", `Int 5) ]
  in
  let%lwt cids =
    Lwt_list.map_s upload ["<b>1</b>"; "<b>2</b>"; "<b>3</b>"]
    >|= List.sort compare
  in
  let%lwt unused = upload "not used" in
  let value files = `Assoc [("files", `List (List.map file files))] in
  let%lwt () =
    put db foreign "com.example.post/a" ~value:(value cids) >|= ignore
  in
  let%lwt own = create_space db "own" in
  let get space cid = in_repo space [("cid", `String cid)] in
  let%lwt response =
    request ~auth:me db "getBlob"
      ~query:[("space", foreign); ("repo", did); ("cid", List.hd cids)]
  in
  let%lwt body = Dream.body response in
  check string "the file" (List.hd cids)
    (Cid.to_string (Cid.create Raw (Bytes.of_string body))) ;
  List.iter
    (fun (name, value) ->
      check (option string) name (Some value) (Dream.header response name) )
    [ ("Cache-Control", "private")
    ; ("X-Content-Type-Options", "nosniff")
    ; ("Content-Security-Policy", "default-src 'none'; sandbox")
    ; ( "Content-Disposition"
      , Printf.sprintf {|attachment; filename="%s"|} (List.hd cids) ) ] ;
  let not_found = (400, "BlobNotFound") in
  let%lwt () = refuse db "getBlob" (get foreign unused) not_found in
  let%lwt () = refuse db "getBlob" (get own (List.hd cids)) not_found in
  let%lwt () =
    refuse db "getBlob"
      (get foreign (Cid.to_string (Cid.create Raw (Bytes.of_string "never"))))
      not_found
  in
  let%lwt is_public =
    User_store.get_public_blob_metadata store (Cid.as_cid (List.hd cids))
  in
  check bool "nobody else can get it" true (is_public = None) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (limit, sizes) ->
        let%lwt pages =
          all_pages db "listBlobs" ~items:"cids"
            ~fields:(in_repo foreign [("limit", `Int limit)])
        in
        check (list string) "all of them" cids
          (List.map Json.Util.to_string (List.concat pages)) ;
        check (list int) "sizes" sizes (List.map List.length pages) ;
        Lwt.return_unit )
      [(1, [1; 1; 1; 0]); (2, [2; 1]); (1000, [3])]
  in
  (* once nothing uses it, it's gone *)
  let%lwt () =
    put db foreign "com.example.post/a" ~value:(value (List.tl cids)) >|= ignore
  in
  let%lwt () = refuse db "getBlob" (get foreign (List.hd cids)) not_found in
  refuse db "putRecord"
    (at own "com.example.post/a" [("record", value [List.hd cids])])
    not_found

(* anything can happen between checking who sent a request and writing *)
let test_account_changes db =
  let%lwt space = create_space db "own" in
  let requests =
    [ ("createSpace", [("spaceType", `String space_type); ("policy", personal)])
    ; ("updateSpace", [("space", `String space); ("policy", personal)])
    ; ("deleteSpace", [("space", `String space)])
    ; ("createRecord", at space "com.example.post/a" [("record", record "a")])
    ; ("putRecord", at space "com.example.post/a" [("record", record "a")])
    ; ("deleteRecord", at space "com.example.post/a" [])
    ; ("applyWrites", in_repo space (apply [create_ "com.example.post/a"]))
    ; ("clearRecords", in_repo space []) ]
  in
  let%lwt store = User_store.connect did in
  let during change expected =
    let%lwt pending =
      User_store.with_write_lock store (fun () ->
          let pending =
            List.map
              (fun (name, fields) -> (name, call db name fields))
              requests
          in
          (* long enough for all of them to wait for the lock *)
          let%lwt () = Lwt_unix.sleep 0.3 in
          let%lwt () = change () in
          Lwt.return pending )
    in
    Lwt_list.iter_s
      (fun (name, result) ->
        let%lwt status, body = result in
        check (pair int string) name (400, expected) (status, text "error" body) ;
        Lwt.return_unit )
      pending
  in
  let%lwt () =
    during (fun () -> Data_store.deactivate_actor did db) "RepoDeactivated"
  in
  let%lwt () = Data_store.activate_actor did db in
  let%lwt () = check_paths db space [] in
  let%lwt () = succeed db "getSpace" [("space", `String space)] >|= ignore in
  during (fun () -> Data_store.delete_actor did db) "RepoNotFound"

(* what putRecord does isn't decided by what it finds first *)
let test_put_race db =
  let%lwt space = create_space db "own" in
  let path = "com.example.post/a" in
  let app action =
    App
      (Printf.sprintf "space:%s?authority=%s&collection=*&action=%s" space_type
         did action )
  in
  let%lwt store = User_store.connect did in
  let parsed = Option.get (Util.Space_uri.parse_space space) in
  let during ~auth (write : Store.write) =
    let%lwt result =
      User_store.with_write_lock store (fun () ->
          let result =
            call db "putRecord" (at space path [("record", record "new")]) ~auth
          in
          (* long enough for it to look and wait for the lock *)
          let%lwt () = Lwt_unix.sleep 0.2 in
          let%lwt _ =
            Store.read store (fun conn ->
                Store.apply_writes
                  {store; conn; changed_blobs= []; released_blobs= []}
                  parsed [write] )
          in
          Lwt.return result )
    in
    result
  in
  let collection = "com.example.post" and rkey = "a" in
  let create : Store.write =
    Create {collection; rkey; value= Mist.Lex.String_map.empty}
  in
  let delete : Store.write = Delete {collection; rkey} in
  let check_result what expected (status, body) =
    check (pair int string) what expected
      (status, if status = 200 then "" else text "error" body)
  in
  let%lwt () =
    during create ~auth:me >|= check_result "created meanwhile" (200, "")
  in
  let%lwt () = get_text db space path >|= check string "text" "new" in
  let%lwt () =
    during delete ~auth:me >|= check_result "deleted meanwhile" (200, "")
  in
  let%lwt () = get_text db space path >|= check string "text" "new" in
  let%lwt () =
    during delete ~auth:(app "update")
    >|= check_result "would create" insufficient_scope
  in
  let%lwt () = check_paths db space [] in
  let%lwt () =
    during create ~auth:(app "create")
    >|= check_result "would update" insufficient_scope
  in
  let%lwt found = succeed db "getRecord" (at space path []) in
  check bool "not changed" true (member "text" (member "value" found) = `Null) ;
  (* an app that can do neither doesn't find out if there's a record *)
  let fields path = at space path [("record", record "new")] in
  let%lwt existing = call db "putRecord" (fields path) ~auth:(app "delete") in
  let%lwt missing =
    call db "putRecord" (fields "com.example.post/b") ~auth:(app "delete")
  in
  check_result "neither" insufficient_scope missing ;
  check bool "the same answer" true (existing = missing) ;
  Lwt.return_unit

let get_kem_request db =
  Kem_backfill.get ~did db
  >|= Option.map (fun ({state; _} : Kem_backfill.Types.publication) -> state)

(* accounts from before spaces get their second key when they first use one *)
let test_key_publication db =
  let is_requested expected why =
    (* it's done in the background *)
    let%lwt () = Lwt_unix.sleep 0.1 in
    let%lwt state = get_kem_request db in
    check bool why expected (state = Some Queued) ;
    Kem_backfill.withdraw ~did db >|= ignore
  in
  let%lwt () =
    refuse db "createSpace"
      [("spaceType", `String "forum"); ("policy", personal)]
      invalid
  in
  let%lwt () =
    refuse db "getSpace" [("space", `String (uri "a"))] (400, "SpaceNotFound")
  in
  let%lwt () = succeed db "listSpaces" [] >|= ignore in
  let%lwt () = check_paths db foreign [] in
  let%lwt () =
    succeed db "deleteRecord" (at foreign "com.example.post/a" []) >|= ignore
  in
  let%lwt () =
    succeed db "applyWrites" (in_repo foreign (apply [])) >|= ignore
  in
  let%lwt () = is_requested false "nothing was written" in
  let%lwt () = create_space db "own" >|= ignore in
  let%lwt () = is_requested true "for a new space" in
  let%lwt () = put db foreign "com.example.post/a" >|= ignore in
  let%lwt () = is_requested true "for a record" in
  let%lwt () =
    succeed db "createRecord"
      (at foreign "com.example.post/b" [("record", record "a")])
    >|= ignore
  in
  let%lwt () = is_requested true "for a new record" in
  let%lwt () =
    succeed db "applyWrites"
      (in_repo foreign (apply [create_ "com.example.post/c"]))
    >|= ignore
  in
  let%lwt () = is_requested true "for a batch" in
  (* the write has nothing to do with it *)
  let%lwt () =
    Util.Sqlite.use_pool db (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        C.exec
          Caqti_request.Infix.(
            Caqti_type.(unit ->. unit) "DROP TABLE kem_publication" )
          () )
  in
  let%lwt () = put db foreign "com.example.post/d" >|= ignore in
  Lwt_unix.sleep 0.1

let test_rate_limits db =
  let%lwt space = create_space db "own" in
  let remaining () =
    List.map
      (fun limiter ->
        match Rate_limiter.consume limiter ~key:did ~points:0 with
        | Ok {remaining_points; _} ->
            remaining_points
        | _ ->
            -1 )
      limiters
  in
  let costs points name fields =
    let before = remaining () in
    let%lwt _ = call db name fields in
    check (list int) (name ^ " costs")
      (List.map (fun n -> n - points) before)
      (remaining ()) ;
    Lwt.return_unit
  in
  let path = "com.example.post/a" in
  let value = [("record", record "a")] in
  let%lwt () = costs 3 "createRecord" (at space path value) in
  let%lwt () = costs 2 "putRecord" (at space path value) in
  let%lwt () = costs 1 "deleteRecord" (at space path []) in
  let%lwt () = costs 1 "clearRecords" (in_repo space []) in
  let%lwt () =
    costs 6 "applyWrites"
      (in_repo space (apply [create_ path; update_ path; delete_ path]))
  in
  let%lwt () =
    costs 3 "createSpace"
      [("spaceType", `String space_type); ("policy", personal)]
  in
  let%lwt () =
    costs 2 "updateSpace" [("space", `String space); ("policy", personal)]
  in
  let%lwt () = costs 0 "listSpaces" [] in
  let%lwt () = costs 0 "listRecords" (in_repo space []) in
  let limiter = List.hd limiters in
  let left = List.hd (remaining ()) in
  ignore (Rate_limiter.consume limiter ~key:did ~points:(left - 5)) ;
  let%lwt () =
    Lwt_list.iter_s
      (fun (name, fields, expected) ->
        let%lwt status, body = call db name fields in
        check int name expected status ;
        if status = 429 then
          check string name "RateLimitExceeded" (text "error" body) ;
        Lwt.return_unit )
      [ ( "applyWrites"
        , in_repo space (apply [create_ path; create_ "com.example.post/b"])
        , 429 )
      ; ("applyWrites", in_repo space (apply [create_ path]), 200)
      ; ("createRecord", at space "com.example.post/b" value, 429)
      ; ("putRecord", at space path value, 200)
      ; ("deleteRecord", at space path [], 429)
      ; ("clearRecords", in_repo space [], 429)
      ; ("deleteSpace", [("space", `String space)], 429)
      ; ("listRecords", in_repo space [], 200) ]
  in
  (* everyone has their own *)
  succeed db "createSpace"
    [("spaceType", `String space_type); ("policy", personal)]
    ~auth:(Session other_did)
  >|= ignore

(* until an update of the account's data has finished, its files would be public *)
let test_large_requests db =
  let space = foreign in
  let path = "com.example.post/a" in
  let large = record (String.make 500_000 'a') in
  let%lwt () = put db space path ~value:large >|= ignore in
  let%lwt () = put db space path ~value:large >|= ignore in
  let%lwt () =
    succeed db "createRecord"
      (at space "com.example.post/b" [("record", large)])
    >|= ignore
  in
  let%lwt () =
    succeed db "applyWrites"
      (in_repo space
         (apply
            (List.init 5 (fun i ->
                 write "create"
                   (Printf.sprintf "com.example.many/%d" i)
                   [("value", large)] ) ) ) )
    >|= ignore
  in
  let%lwt () =
    check_paths db space
      ["com.example.post/b"; path]
      ~fields:[("collection", `String "com.example.post")]
  in
  Lwt_list.iter_s
    (fun (name, fields) ->
      refuse db name
        (("more", `String (String.make 200_000 'a')) :: fields)
        (413, "PayloadTooLarge") )
    [ ("createSpace", [("spaceType", `String space_type); ("policy", personal)])
    ; ("updateSpace", [("space", `String space); ("policy", personal)])
    ; ("deleteSpace", [("space", `String space)])
    ; ("deleteRecord", at space path [])
    ; ("clearRecords", in_repo space []) ]

(* only those who can read a space should see what's in it *)
let test_logs db =
  let logged = Buffer.create 1000 in
  let report _src _level ~over k msgf =
    msgf (fun ?header:_ ?tags:_ fmt ->
        Format.kasprintf
          (fun message ->
            Buffer.add_string logged (message ^ "\n") ;
            over () ;
            k () )
          fmt )
  in
  let reporter = Logs.reporter () and level = Logs.level () in
  let count text =
    List.length (Re.all (Re.compile (Re.str text)) (Buffer.contents logged))
  in
  Lwt.finalize
    (fun () ->
      Logs.set_reporter {report} ;
      Logs.set_level ~all:true (Some Debug) ;
      let secret = record "only for members" in
      let path = "com.example.post/a" in
      let%lwt space = create_space db "own" in
      let%lwt () = put db space path ~value:secret >|= ignore in
      let%lwt () =
        succeed db "applyWrites"
          (in_repo space (apply [write "update" path [("value", secret)]]))
        >|= ignore
      in
      let%lwt () =
        refuse db "createRecord"
          (at space path [("record", secret)])
          (400, "RecordAlreadyExists")
      in
      check bool "something is logged" true (count "already exists" > 0) ;
      check int "but not what's in records" 0 (count "only for members") ;
      Lwt.return_unit )
    (fun () ->
      Logs.set_reporter reporter ;
      Logs.set_level ~all:true level ;
      Lwt.return_unit )

let test_not_ready db =
  let%lwt space = create_space db "own" in
  let%lwt () = put db space "com.example.post/a" >|= ignore in
  let%lwt {db= user_db; _} = User_store.connect did in
  let execute sql =
    Util.Sqlite.use_pool user_db (fun conn ->
        let module C = (val conn : Caqti_lwt.CONNECTION) in
        C.exec
          Caqti_request.Infix.(Caqti_type.(unit ->. unit) ~oneshot:true sql)
          () )
  in
  let%lwt () =
    execute "DELETE FROM schema_migrations WHERE name = 'backfill_blob_refs'"
  in
  let not_ready = (500, "NotReady") in
  let value = [("record", record "a")] in
  let%lwt () =
    refuse db "createRecord" (at space "com.example.post/b" value) not_ready
  in
  let%lwt () =
    refuse db "putRecord" (at space "com.example.post/a" value) not_ready
  in
  let%lwt () =
    refuse db "applyWrites"
      (in_repo space (apply [create_ "com.example.post/b"]))
      not_ready
  in
  let%lwt () = check_paths db space ["com.example.post/a"] in
  let%lwt () =
    succeed db "deleteRecord" (at space "com.example.post/a" []) >|= ignore
  in
  check_paths db space []

(* many at once end up the same as one after the other *)
let test_concurrent_writes db =
  let%lwt space = create_space db "own" in
  let creates =
    List.init 30 (fun i ->
        call db "createRecord"
          (at space
             (Printf.sprintf "com.example.post/%d" (i mod 10))
             [("record", record (string_of_int i))] ) )
  in
  let puts =
    List.init 20 (fun i ->
        call db "putRecord"
          (at space
             (Printf.sprintf "com.example.like/%d" (i mod 5))
             [("record", record (string_of_int i))] ) )
  in
  let same_space =
    List.init 5 (fun _ ->
        call db "createSpace"
          [ ("spaceType", `String space_type)
          ; ("skey", `String "contested")
          ; ("policy", personal) ] )
  in
  let count status results =
    List.length (List.filter (fun (s, _) -> s = status) results)
  in
  let%lwt creates = Lwt.all creates in
  let%lwt puts = Lwt.all puts in
  let%lwt same_space = Lwt.all same_space in
  check int "one of each is created" 10 (count 200 creates) ;
  check int "the others aren't" 20 (count 400 creates) ;
  check int "all of them are put" 20 (count 200 puts) ;
  check int "one is created" 1 (count 200 same_space) ;
  let%lwt store = User_store.connect did in
  let parsed = Option.get (Util.Space_uri.parse_space space) in
  let%lwt repo, records =
    Store.read store (fun conn ->
        let%lwt repo = Store.get_repo conn parsed in
        let%lwt records = Store.list_records conn parsed ~limit:1000 in
        Lwt.return (Option.get repo, records) )
  in
  let hash = Lthash.create () in
  List.iter
    (fun ({path; cid; _} : Store.record) ->
      Lthash.add hash (path ^ "/" ^ Cid.to_string cid) )
    records ;
  check int "records" 15 (List.length records) ;
  check bool "the hash matches" true (Lthash.equal hash repo.hash) ;
  Lwt.return_unit

let () =
  let test name f = test_case name `Quick (with_db f) in
  run "spaces"
    [ ( "spaces"
      , [ test "create, update and delete" test_manage
        ; test "policies" test_policies
        ; test "listing" test_list_spaces
        ; test "revs" test_space_rev ] )
    ; ( "records"
      , [ test "one at a time" test_records
        ; test "batches" test_apply_writes
        ; test "clearing" test_clear
        ; test "values" test_record_values
        ; test "validation" test_validation
        ; test "pages" test_pages
        ; test "blobs" test_blobs
        ; test "many at once" test_concurrent_writes ] )
    ; ( "access"
      , [ test "authentication" test_authentication
        ; test "only the account's own repo" test_own_repo_only
        ; test "scopes" test_scopes
        ; test "scopes for spaces" test_manage_scopes
        ; test "declared collections" test_declared_collections
        ; test_case "looking up declarations" `Quick test_declaration_lookups ]
      )
    ; ( "requests"
      , [ test "invalid input" test_invalid_input
        ; test "account changes meanwhile" test_account_changes
        ; test "record changes meanwhile" test_put_race
        ; test "key publication" test_key_publication
        ; test "rate limits" test_rate_limits
        ; test "large requests" test_large_requests
        ; test "logs" test_logs
        ; test "account that isn't ready" test_not_ready ] ) ]
