open Alcotest

let client_id = "https://parfait.example.com/oauth-client-metadata.json"

let accepts ?(application_type = "web") uri =
  match
    Pegasus.Oauth.Client.validate_redirect_uri ~client_id ~application_type uri
  with
  | () ->
      true
  | exception Pegasus.Oauth.Client.Invalid _ ->
      false

let test_web_redirects () =
  check bool "https" true (accepts "https://parfait.example.com/callback") ;
  check bool "http loopback" true (accepts "http://127.0.0.1:8080/callback") ;
  check bool "https localhost" false (accepts "https://localhost/callback") ;
  check bool "plain http" false (accepts "http://parfait.example.com/callback") ;
  check bool "private-use scheme on a web client" false
    (accepts "com.example.parfait:/callback")

let test_native_redirects () =
  let native = accepts ~application_type:"native" in
  check bool "client_id's hostname reversed" true
    (native "com.example.parfait:/oauth/callback") ;
  check bool "any case" true (native "COM.Example.Parfait:/oauth/callback") ;
  check bool "https" true (native "https://parfait.example.com/callback") ;
  check bool "http loopback" true (native "http://[::1]/callback") ;
  check bool "another domain's scheme" false (native "com.other.app:/callback") ;
  check bool "parent domain's scheme" false (native "com.example:/callback") ;
  check bool "scheme without a dot" false (native "parfait:/callback") ;
  check bool "two slashes" false (native "com.example.parfait://callback") ;
  check bool "three slashes" false (native "com.example.parfait:///callback")

let allows ~registered requested =
  Pegasus.Oauth.Client.allows_redirect_uri ~registered requested

let test_loopback_ports () =
  check bool "same uri" true
    (allows ~registered:"https://parfait.example.com/callback"
       "https://parfait.example.com/callback" ) ;
  check bool "any port for 127.0.0.1" true
    (allows ~registered:"http://127.0.0.1/callback"
       "http://127.0.0.1:54321/callback" ) ;
  check bool "any port for [::1]" true
    (allows ~registered:"http://[::1]/" "http://[::1]:54321/") ;
  check bool "registered port has to match" false
    (allows ~registered:"http://127.0.0.1:8080/callback"
       "http://127.0.0.1:54321/callback" ) ;
  check bool "path has to match" false
    (allows ~registered:"http://127.0.0.1/callback"
       "http://127.0.0.1:54321/other" ) ;
  check bool "host has to match" false
    (allows ~registered:"http://127.0.0.1/callback"
       "http://[::1]:54321/callback" ) ;
  check bool "not for https" false
    (allows ~registered:"https://parfait.example.com/callback"
       "https://parfait.example.com:8443/callback" )

let localhost = Pegasus.Oauth.Client.localhost_client_metadata

let accepts_localhost client_id =
  match localhost client_id with
  | _ ->
      true
  | exception Pegasus.Oauth.Client.Invalid _ ->
      false

(* what atproto clients such as indigo's send, with each part of the query encoded *)
let test_localhost_client () =
  let client_id =
    "http://localhost?redirect_uri=http%3A%2F%2F127.0.0.1%3A54321%2Fcallback&scope=atproto+repo%3Aorg.tangled.repo.declaration+rpc%3Aorg.tangled.repo.createRepo%3Faud%3D%2A"
  in
  let metadata = localhost client_id in
  check (option string) "client_id" (Some client_id) metadata.client_id ;
  check (list string) "redirect_uris"
    ["http://127.0.0.1:54321/callback"]
    metadata.redirect_uris ;
  check (option string) "scope"
    (Some
       "atproto repo:org.tangled.repo.declaration \
        rpc:org.tangled.repo.createRepo?aud=*" )
    metadata.scope ;
  check string "application_type" "native" metadata.application_type ;
  check string "token_endpoint_auth_method" "none"
    metadata.token_endpoint_auth_method ;
  check (list string) "grant_types"
    ["authorization_code"; "refresh_token"]
    metadata.grant_types ;
  check (option bool) "dpop_bound_access_tokens" (Some true)
    metadata.dpop_bound_access_tokens

let test_localhost_defaults () =
  List.iter
    (fun client_id ->
      let metadata = localhost client_id in
      check (list string)
        (client_id ^ " redirect_uris")
        ["http://127.0.0.1/"; "http://[::1]/"]
        metadata.redirect_uris ;
      check (option string) (client_id ^ " scope") (Some "atproto")
        metadata.scope )
    ["http://localhost"; "http://localhost/"] ;
  check (list string) "more than one redirect_uri"
    ["http://127.0.0.1:1/"; "http://[::1]:2/"]
    (localhost
       "http://localhost/?redirect_uri=http://127.0.0.1:1/&redirect_uri=http://[::1]:2/" )
      .redirect_uris

let test_localhost_refusals () =
  let refuses reason client_id =
    check bool reason false (accepts_localhost client_id)
  in
  refuses "port" "http://localhost:8080" ;
  refuses "path" "http://localhost/callback" ;
  refuses "another host" "http://localhost.example.com" ;
  refuses "fragment" "http://localhost#x" ;
  refuses "other parameters" "http://localhost?client_name=parfait" ;
  refuses "two scopes" "http://localhost?scope=atproto&scope=atproto" ;
  refuses "scope without atproto" "http://localhost?scope=transition:generic" ;
  refuses "redirect to localhost"
    "http://localhost?redirect_uri=http%3A%2F%2Flocalhost%3A1%2F" ;
  refuses "redirect over https"
    "http://localhost?redirect_uri=https%3A%2F%2F127.0.0.1%2F" ;
  refuses "redirect to another host"
    "http://localhost?redirect_uri=http%3A%2F%2Fparfait.example.com%2F"

let test_localhost_not_fetched () =
  let metadata =
    Lwt_main.run
      (Pegasus.Oauth.Client.fetch_client_metadata
         "http://localhost?redirect_uri=http%3A%2F%2F127.0.0.1%3A1%2Fcallback" )
  in
  check (list string) "redirect_uris"
    ["http://127.0.0.1:1/callback"]
    metadata.redirect_uris

let () =
  run "oauth client"
    [ ( "redirect uris"
      , [ ("web", `Quick, test_web_redirects)
        ; ("native", `Quick, test_native_redirects)
        ; ("loopback ports", `Quick, test_loopback_ports) ] )
    ; ( "localhost clients"
      , [ ("metadata from the query", `Quick, test_localhost_client)
        ; ("defaults", `Quick, test_localhost_defaults)
        ; ("refusals", `Quick, test_localhost_refusals)
        ; ("not fetched", `Quick, test_localhost_not_fetched) ] ) ]
