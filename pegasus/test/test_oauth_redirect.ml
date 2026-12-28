open Alcotest

let params =
  [ ("iss", "https://pegasuspds.com")
  ; ("state", "state with spaces")
  ; ("code", "cod-123") ]

let test_fragment_response () =
  let actual =
    Pegasus.Api.Oauth_.Authorize.oauth_redirect_url
      "https://bsky.app/auth/web/callback" (Some "fragment") params
  in
  check string "fragment parameters remain independently parseable"
    "https://bsky.app/auth/web/callback#iss=https%3A%2F%2Fpegasuspds.com&state=state%20with%20spaces&code=cod-123"
    actual

let test_fragment_replaces_registered_fragment () =
  let actual =
    Pegasus.Api.Oauth_.Authorize.oauth_redirect_url
      "https://client.example/callback#registered-fragment" (Some "fragment")
      params
  in
  check string "OAuth response replaces the registered fragment"
    "https://client.example/callback#iss=https%3A%2F%2Fpegasuspds.com&state=state%20with%20spaces&code=cod-123"
    actual

let test_query_response () =
  let actual =
    Pegasus.Api.Oauth_.Authorize.oauth_redirect_url
      "https://client.example/callback?existing=1#registered-fragment" None
      params
  in
  check string "query response preserves query and registered fragment"
    "https://client.example/callback?existing=1&iss=https%3A%2F%2Fpegasuspds.com&state=state%20with%20spaces&code=cod-123#registered-fragment"
    actual

let test_private_use_scheme_response () =
  let actual =
    Pegasus.Api.Oauth_.Authorize.oauth_redirect_url
      "com.example.parfait:/oauth/callback" None params
  in
  check string "a native app's scheme keeps its single slash"
    "com.example.parfait:/oauth/callback?iss=https%3A%2F%2Fpegasuspds.com&state=state%20with%20spaces&code=cod-123"
    actual

let callback = "https://client.example/oauth/return?code=cod-123"

let hop =
  Pegasus.Api.Oauth_.Authorize.redirect_hop
    [ ("request_uri", "urn:ietf:params:oauth:request_uri:req-1")
    ; ("code", "cod-123") ]

let respond ?accept () =
  let headers = match accept with Some a -> [("Accept", a)] | None -> [] in
  Lwt_main.run
    (Pegasus.Api.Oauth_.Authorize.consent_response
       (Dream.request ~method_:`POST ~headers "")
       ~hop callback )

let test_hop_is_same_origin () =
  let uri = Uri.of_string hop in
  check (option string) "no host" None (Uri.host uri) ;
  check string "redirect endpoint" "/oauth/authorize/redirect" (Uri.path uri) ;
  check (option string) "carries request_uri"
    (Some "urn:ietf:params:oauth:request_uri:req-1")
    (Uri.get_query_param uri "request_uri") ;
  check (option string) "carries code" (Some "cod-123")
    (Uri.get_query_param uri "code")

let test_form_post_gets_303 () =
  let res = respond ~accept:"text/html,application/xhtml+xml,*/*;q=0.8" () in
  check int "plain form post is redirected" 303
    (Dream.status_to_int (Dream.status res)) ;
  check (option string) "to the callback" (Some callback)
    (Dream.header res "Location")

let test_no_accept_gets_303 () =
  let res = respond () in
  check int "no Accept header is redirected" 303
    (Dream.status_to_int (Dream.status res))

let test_fetch_gets_json () =
  let res = respond ~accept:"application/json" () in
  check int "fetch caller gets 200" 200 (Dream.status_to_int (Dream.status res)) ;
  check (option string) "no Location header" None (Dream.header res "Location") ;
  check (option string) "not cached" (Some "no-store")
    (Dream.header res "Cache-Control") ;
  let body = Lwt_main.run (Dream.body res) in
  check string "the same-origin hop is in the body, not the client url"
    (Yojson.Safe.to_string (`Assoc [("redirect", `String hop)]))
    body

let test_json_among_others () =
  let res = respond ~accept:"text/plain, application/json;q=0.9" () in
  check int "application/json anywhere in Accept" 200
    (Dream.status_to_int (Dream.status res))

let test_script_json () =
  let json : Yojson.Basic.t =
    `Assoc [("name", `String "a </script><!-- \"b\"")]
  in
  let embedded = Pegasus.Util.Html.script_json json in
  check bool "has no markup" false (String.contains embedded '<') ;
  check bool "decodes to the same value" true
    (Yojson.Basic.equal json (Yojson.Basic.from_string embedded))

let () =
  run "oauth redirect"
    [ ( "response modes"
      , [ ("fragment", `Quick, test_fragment_response)
        ; ( "fragment replaces registered fragment"
          , `Quick
          , test_fragment_replaces_registered_fragment )
        ; ("query", `Quick, test_query_response)
        ; ( "query to a private-use scheme"
          , `Quick
          , test_private_use_scheme_response ) ] )
    ; ( "consent response"
      , [ ("form post gets a 303", `Quick, test_form_post_gets_303)
        ; ("no Accept gets a 303", `Quick, test_no_accept_gets_303)
        ; ("fetch gets JSON", `Quick, test_fetch_gets_json)
        ; ("hop is same-origin", `Quick, test_hop_is_same_origin)
        ; ("JSON among other types", `Quick, test_json_among_others) ] )
    ; ("page props", [("safe in a script", `Quick, test_script_json)]) ]
