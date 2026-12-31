open Alcotest
open Pegasus
open Oauth
module Page = Frontend.OauthAuthorizePage

let did = "did:plc:owner"

let set ?title ?detail permissions =
  let optional key = Option.fold ~none:[] ~some:(fun v -> [(key, `String v)]) in
  `Assoc
    [ ( "defs"
      , `Assoc
          [ ( "main"
            , `Assoc
                ( optional "title" title @ optional "detail" detail
                @ [ ("type", `String "permission-set")
                  ; ( "permissions"
                    , `List (List.map Yojson.Safe.from_string permissions) ) ]
                ) ) ] ) ]
  |> Lexicon_resolver.parse_permission_set |> Result.get_ok

let repo_entry =
  {|{"resource": "repo", "collection": ["com.example.app.data"]}|}

let resolve ?(sets = []) scope =
  let resolve_set nsid =
    match List.assoc_opt nsid sets with
    | Some set ->
        Lwt.return_ok set
    | None ->
        Lwt.return_error "not found"
  in
  Lwt_main.run (Consent.resolve_request ~resolve_set scope)

let resolve_exn ?sets scope =
  match resolve ?sets scope with
  | Ok request ->
      request
  | Error problem ->
      fail (Consent.problem_to_string problem)

let test_request () =
  let sets = [("com.example.app.auth", set ~title:"Data" [repo_entry])] in
  let request =
    resolve_exn ~sets
      "atproto bogus:thing include:com.example.app.auth space:com.example.x \
       include:com.example.app.auth repo:com.example.y"
  in
  check string "grants what was asked for, and nothing we don't understand"
    "atproto repo:com.example.app.data repo:com.example.y space:com.example.x"
    (Consent.granted_scope request) ;
  check int "one block per set" 1 (List.length request.permission_sets) ;
  let is_problem expected scope =
    match resolve ~sets scope with
    | Error problem ->
        problem = expected
    | Ok _ ->
        false
  in
  check bool "a set that can't be loaded" true
    (is_problem Unavailable
       "atproto include:com.example.app.auth include:com.example.app.gone" ) ;
  let many n f = List.init n f |> String.concat " " in
  check bool "too many sets" true
    (is_problem Too_many
       (many 21 (Printf.sprintf "include:com.example.app.auth%d")) ) ;
  check bool "too many scopes" true
    (is_problem Too_many (many 501 (Printf.sprintf "repo:com.example.x%d"))) ;
  let one_scope n name =
    Printf.sprintf "%s?%s" name
      ( List.init n (Printf.sprintf "collection=com.example.x%d")
      |> String.concat "&" )
  in
  check bool "too much in one scope" true
    (is_problem Too_many (one_scope 501 "repo")) ;
  check bool "too much in one scope for spaces" true
    (is_problem Too_many (one_scope 501 "space:com.example.x")) ;
  check bool "a lot in one scope" false
    (is_problem Too_many (one_scope 500 "repo")) ;
  check bool "too many kinds of space" true
    (is_problem Too_many (many 51 (Printf.sprintf "space:com.example.x%d"))) ;
  check bool "many scopes" false
    (is_problem Too_many (many 500 (Printf.sprintf "repo:com.example.x%d")))

let test_set_text () =
  let shown ?title ?detail () =
    let sets = [("com.example.app.auth", set ?title ?detail [repo_entry])] in
    let request = resolve_exn ~sets "include:com.example.app.auth" in
    let set = List.hd (Consent.describe_permission_sets request) in
    (set.title, set.detail)
  in
  let text = pair (option string) (option string) in
  check text "plain"
    (Some "Data", Some "All your data")
    (shown ~title:"Data" ~detail:"All your data" ()) ;
  check text "blank" (None, None)
    (shown ~title:" \u{200b}\u{3164} " ~detail:"\u{202e}\u{2066}" ()) ;
  check text "characters that could disguise it"
    (Some "Data evil", Some "one two")
    (shown ~title:"\u{202e}Da\u{0000}ta \u{2066}evil\u{2069}"
       ~detail:"one\n\n\n\ttwo" () ) ;
  let title, _ = shown ~title:(String.make 5000 'x') () in
  check (option string) "long" (Some (String.make 64 'x' ^ "…")) title ;
  let marks n = String.concat "\u{200d}" (List.init n (fun _ -> "\u{0335}")) in
  let tibetan = "\u{0f67}\u{0fb2}\u{0f71}\u{0f72}\u{0f83}\u{0f7f}" in
  let title, _ = shown ~title:tibetan () in
  check (option string) "tibetan" (Some tibetan) title ;
  let title, _ = shown ~title:("e\u{0302}\u{0323}" ^ "a" ^ marks 50) () in
  check (option string) "stacked marks"
    (Some "e\u{0302}\u{0323}a\u{0335}\u{0335}\u{0335}") title

let permissions scope =
  List.concat_map Consent.describe_scope (Scopes.of_string scope)

let test_describe_scope () =
  let shows name expected scope =
    check bool name true (permissions scope = expected)
  in
  let repo ?collection ?(create = true) ?(update = true) ?(delete = true) () =
    Page.Repo {collection; create; update; delete}
  in
  shows "email" [Email {manage= true}] "account:email?action=manage" ;
  shows "email, transitional" [Email {manage= false}] "transition:email" ;
  shows "identity" [Identity {full= true}] "identity:*" ;
  shows "any collection" [repo ()] "repo:*" ;
  shows "partial"
    [repo ~collection:"com.example.x" ~update:false ~delete:false ()]
    "repo:com.example.x?action=create" ;
  shows "every collection"
    [ repo ~collection:"app.bsky.feed.post" ()
    ; repo ~collection:"com.example.x" () ]
    "repo?collection=app.bsky.feed.post&collection=com.example.x" ;
  shows "method"
    [ Rpc
        { call= Some "app.bsky.feed.getTimeline"
        ; service= Some "did:web:example.com#x" } ]
    "rpc:app.bsky.feed.getTimeline?aud=did:web:example.com%23x" ;
  shows "any method"
    [Rpc {call= None; service= Some "did:web:example.com#x"}]
    "rpc:*?aud=did:web:example.com%23x" ;
  shows "uploads"
    [Upload "video/*"; Upload "image/png"]
    "blob?accept=video/*&accept=image/png" ;
  shows "everything other than chat"
    [Bluesky; repo (); Rpc {call= None; service= None}; Upload "*/*"]
    "transition:generic" ;
  (* whatever is asked for has to be visible *)
  List.iter
    (fun scope ->
      check bool (scope ^ " is shown") true (permissions scope <> []) )
    [ "transition:generic"
    ; "transition:chat.bsky"
    ; "account:email"
    ; "account:repo"
    ; "account:repo?action=manage"
    ; "account:status"
    ; "account:status?action=manage"
    ; "identity:handle"
    ; "repo:chat.bsky.actor.declaration"
    ; "rpc:chat.bsky.convo.getLog?aud=*"
    ; "blob:*/*" ]

let test_describe_bluesky () =
  let shows name expected scope =
    check (list string) name expected
      (Page.Bluesky_permissions.describe (permissions scope))
  in
  let appview = "?aud=did:web:api.bsky.app%23bsky_appview" in
  shows "one collection" ["Create your posts"]
    "repo:app.bsky.feed.post?action=create" ;
  shows "collections"
    [ "Create, update, and delete your profile, posts, likes, and other \
       Bluesky data" ]
    "repo:app.bsky.feed.like repo:app.bsky.feed.post repo:app.bsky.graph.list \
     repo:app.bsky.actor.profile repo:com.example.x" ;
  shows "less known data"
    ["Create, update, and delete your Bluesky data"]
    "repo:app.bsky.graph.list" ;
  shows "preferences"
    ["See your preferences, like muted words and saved feeds"]
    ("rpc:app.bsky.actor.getPreferences" ^ appview) ;
  shows "methods"
    [ "Change your preferences, like muted words and saved feeds"
    ; "Use Bluesky on your behalf" ]
    ( "rpc:app.bsky.actor.putPreferences" ^ appview
    ^ " rpc:app.bsky.feed.getTimeline" ^ appview ) ;
  shows "any method"
    [ "See and change your preferences, like muted words and saved feeds"
    ; "Use Bluesky on your behalf" ]
    ("rpc:*" ^ appview) ;
  shows "someone else's service" []
    "rpc:app.bsky.feed.getTimeline?aud=did:web:api.bsky.app.example.com%23x" ;
  shows "any service, which includes bluesky's"
    [ "See your preferences, like muted words and saved feeds"
    ; "Use Bluesky on your behalf" ]
    "rpc:app.bsky.actor.getPreferences?aud=* \
     rpc:app.bsky.feed.getTimeline?aud=*" ;
  shows "preferences, from a service that doesn't have any"
    ["Use Bluesky on your behalf"]
    "rpc:app.bsky.actor.getPreferences?aud=did:web:api.bsky.app" ;
  shows "a service that doesn't have preferences"
    ["Use Bluesky on your behalf"]
    "rpc:*?aud=did:web:api.bsky.app%23atproto_labeler" ;
  shows "other methods" [] "rpc:com.example.x?aud=* transition:generic"

let test_describe_chat () =
  let shows name expected scope =
    let permissions = permissions scope in
    let chat = List.exists Page.Bluesky_permissions.is_chat_rpc permissions in
    check (option string) name expected
      ( if chat then Some (Page.Bluesky_permissions.describe_chat permissions)
        else None )
  in
  let chat = "?aud=did:web:api.bsky.chat%23bsky_chat" in
  let all =
    Some
      "Use Bluesky chat on your behalf, including reading and sending messages"
  in
  let sending = Some "Send messages" in
  shows "any method" all ("rpc:*" ^ chat) ;
  shows "sending" sending ("rpc:chat.bsky.convo.sendMessage" ^ chat) ;
  shows "any service" sending "rpc:chat.bsky.convo.sendMessage?aud=*" ;
  shows "letter case" sending
    "rpc:Chat.bsky.convo.sendMessage?aud=did:web:API.bsky.chat" ;
  shows "reading" (Some "Read your messages")
    "rpc?lxm=chat.bsky.convo.getLog&lxm=chat.bsky.convo.listConvos&aud=*" ;
  shows "nothing" None ("transition:generic rpc:com.example.x" ^ chat) ;
  shows "someone else's service" None
    "rpc:chat.bsky.convo.sendMessage?aud=did:web:example.com%23x"

(* the text of the page, without the data it's made from *)
let page_text scope =
  let actor : Page.actor = {did; handle= "alice.test"; avatar_data_uri= None} in
  let request, _ =
    Lwt_main.run
      (Consent.describe_request ~did ~name_account:Lwt.return (resolve scope))
  in
  let html =
    Lwt_main.run
      (let%lwt response =
         Util.Html.render_page ~title:""
           (module Page)
           ~props:
             { client_url= ("app.test", "")
             ; client_name= None
             ; logo_uri= None
             ; current_user= actor
             ; logged_in_users= [actor]
             ; request
             ; code= ""
             ; request_uri= ""
             ; csrf_token= "" }
       in
       Dream.body response )
  in
  let html =
    Str.global_replace (Str.regexp "<script[^>]*>[^<]*</script>") "" html
  in
  Str.global_replace (Str.regexp "<[^>]*>") "" html

let test_nothing_is_hidden () =
  (* already allowed by the other one, so it isn't listed *)
  check bool "only looks at the text" false
    (Util.str_contains ~affix:"com.example.method"
       (page_text "transition:generic rpc:com.example.method?aud=*") ) ;
  let calls =
    [ "app.bsky.actor.getPreferences"
    ; "app.bsky.actor.putPreferences"
    ; "app.bsky.feed.getTimeline"
    ; "chat.bsky.convo.sendMessage"
    ; "com.example.method" ]
  in
  let services =
    [ "*"
    ; "did:web:api.bsky.app"
    ; "did:web:api.bsky.app%23bsky_appview"
    ; "did:web:API.bsky.app%23Bsky_appview"
    ; "did:web:api.bsky.app%23atproto_labeler"
    ; "did:web:api.bsky.chat"
    ; "did:web:api.bsky.chat%23bsky_chat"
    ; "did:web:example.com%23x"
    ; "did:plc:abc%23x" ]
  in
  let others = [""; " repo:*"; " repo:com.example.x"; " transition:email"] in
  let shows scope text =
    let page = page_text scope in
    check bool
      (scope ^ " shows " ^ text)
      true
      (Util.str_contains ~affix:text page)
  in
  List.iter
    (fun service ->
      List.iter
        (fun other ->
          List.iter
            (fun call ->
              shows (Printf.sprintf "rpc:%s?aud=%s%s" call service other) call )
            calls ;
          if service <> "*" then
            shows (Printf.sprintf "rpc:*?aud=%s%s" service other) "Any method" )
        others ;
      if service <> "*" then
        List.iter
          (fun transition ->
            let scope = Printf.sprintf "rpc:*?aud=%s %s" service transition in
            shows scope "Any method" ;
            shows
              (Printf.sprintf
                 "rpc:chat.bsky.convo.sendMessage?aud=%s transition:generic"
                 service )
              "chat.bsky.convo.sendMessage" )
          ["transition:generic"; "transition:chat.bsky"] )
    services ;
  List.iter
    (fun collection ->
      List.iter
        (fun service ->
          shows
            (Printf.sprintf "repo:%s?action=create rpc:*?aud=%s" collection
               service )
            collection )
        (List.tl services) )
    ["app.bsky.feed.post"; "app.bsky.graph.list"; "com.example.x"]

let test_describe_uploads () =
  let shows ?(listed = []) expected types =
    check
      (pair string (list string))
      expected (expected, listed)
      (Page.describe_uploads types)
  in
  shows "Upload any files" ["*/*"; "image/*"] ;
  shows "Upload images and videos" ["image/*"; "video/*"] ;
  shows "Upload files of these types: image/*, text/plain"
    ["image/*"; "text/plain"] ;
  let many = "image/*" :: List.init 20 (Printf.sprintf "text/x%d") in
  shows ~listed:many "Upload images and files of 20 other types" many

let forum : Hermes_cli.Lexicon_types.space_spec =
  { key= "any"
  ; title= Some "Forum"
  ; title_lang= None
  ; collections= ["com.atmoboards.reply"; "com.atmoboards.thread"]
  ; description= None }

let spaces ?(types = [("com.atmoboards.forum", forum)]) scope =
  Lwt_main.run
    (Consent.describe_space_permissions ~did
       ~name_account:(fun did ->
         Lwt.return (if did = "did:plc:a" then "@a.test" else did) )
       ~load_space_type:(fun nsid -> Lwt.return (List.assoc_opt nsid types))
       (Scopes.of_string scope) )

let test_describe_space () =
  let shows name ?warning expected scope =
    let spaces = spaces scope in
    check
      (list (pair string (list string)))
      name expected
      (List.map
         (fun (space : Page.space_display) ->
           ( space.name
           , List.map
               (fun ({text; collections; note= _} : Page.space_access) ->
                 String.concat " | " (text :: collections) )
               space.access ) )
         spaces ) ;
    check (list string) (name ^ ", warnings") (Option.to_list warning)
      (List.filter_map
         (fun (space : Page.space_display) -> space.warning)
         spaces )
  in
  shows "defaults"
    [ ( "Forum"
      , [ "See everything in every space of this kind that you own, including \
           what other members post"
        ; "Create, update, and delete your records in every space of this kind \
           that you own, in these collections: | com.atmoboards.reply | \
           com.atmoboards.thread" ] ) ]
    "space:com.atmoboards.forum" ;
  shows "a type that can't be loaded"
    [ ( "com.example.bookmarks"
      , [ "See everything in every space of this kind that you're in, \
           including what other members post"
        ; "Create your records in every space of this kind that you're in or \
           that lets anyone post" ] ) ]
    "space:com.example.bookmarks?authority=*&action=read&action=create" ;
  (* managing someone else's space is always refused, so it isn't listed *)
  shows "one space"
    [ ( "Forum"
      , [ "See what you've posted in the space of this kind named \"main\" \
           owned by @a.test, but not what other members post" ] ) ]
    "space:com.atmoboards.forum?authority=did:plc:a&skey=main&action=read_self&manage=update&manage=delete" ;
  shows "managing someone else's space, with the default actions"
    [ ( "Forum"
      , [ "See everything in the space of this kind named \"main\" owned by \
           @a.test, including what other members post"
        ; "Create, update, and delete your records in the space of this kind \
           named \"main\" owned by @a.test, in these collections: | \
           com.atmoboards.reply | com.atmoboards.thread" ] ) ]
    "space:com.atmoboards.forum?authority=did:plc:a&skey=main&manage=update&manage=delete" ;
  shows "the user's own did, and one space of theirs"
    [ ( "Forum"
      , [ "See everything in the space of this kind named \"main\" that you \
           own, including what other members post" ] ) ]
    ("space:com.atmoboards.forum?skey=main&action=read&authority=" ^ did) ;
  shows "separate scopes for the same spaces"
    [ ( "Forum"
      , [ "See everything in every space of this kind that you're in, \
           including what other members post"
        ; "Create and delete your records in every space of this kind that \
           you're in or that lets anyone post, in these collections: | \
           com.example.x" ] ) ]
    "space:com.atmoboards.forum?authority=*&action=read \
     space:com.atmoboards.forum?authority=*&action=read_self \
     space:com.atmoboards.forum?authority=*&action=create&collection=com.example.x \
     space:com.atmoboards.forum?authority=*&action=delete&collection=com.example.x" ;
  shows "everything"
    [ ( "spaces of any kind"
      , [ "See everything in every space that you're in, including what other \
           members post"
        ; "Create, update, and delete your records in every space that you're \
           in or that lets anyone post, in any collection"
        ; "Create new spaces"
        ; "Change the settings and members of every space that you own"
        ; "Permanently delete every space that you own, with everything in it"
        ] ) ]
    ~warning:
      "Only authorize this app if you fully trust it. It will have this access \
       to every kind of space, including kinds that don't exist yet. It will \
       be able to see what other members post in all of them. Spaces that it \
       deletes can't be recovered."
    "space:*?authority=*&collection=*&manage=create&manage=update&manage=delete" ;
  shows "managing, with two scopes"
    [ ( "Forum"
      , [ "See what you've posted in every space of this kind that you own, \
           and who is in them, but not what other members post"
        ; "Permanently delete every space of this kind that you own, with \
           everything in it"
        ; "See what you've posted in every space of this kind that you're in, \
           and who is in the ones you own, but not what other members post" ] )
    ]
    ~warning:
      "Only authorize this app if you fully trust it. Spaces that it deletes \
       can't be recovered."
    "space:com.atmoboards.forum?authority=*&action=read_self&manage=delete \
     space:com.atmoboards.forum?action=read_self&manage=delete" ;
  shows "only adding"
    [ ( "spaces of any kind"
      , ["Create your records in every space that you own, in any collection"]
      ) ]
    ~warning:
      "Only authorize this app if you fully trust it. It will have this access \
       to every kind of space, including kinds that don't exist yet."
    "space:*?collection=*&action=create" ;
  shows "any type grants no writes by default" []
    "space:*?authority=*&action=create"

let test_space_names () =
  let show title =
    let types = [("com.atmoboards.forum", {forum with title})] in
    let space = List.hd (spaces ~types "space:com.atmoboards.forum") in
    (space.name, space.space_type, space.named_by)
  in
  let names = triple string (option string) (option string) in
  check names "says who chose the name"
    ("Forum", Some "com.atmoboards.forum", Some "atmoboards.com")
    (show (Some "Forum")) ;
  check names "no name" ("com.atmoboards.forum", None, None) (show None) ;
  check names "blank name"
    ("com.atmoboards.forum", None, None)
    (show (Some "\u{200b} \u{202e}"))

let test_space_limits () =
  let forum n =
    {forum with collections= List.init n (Printf.sprintf "com.atmoboards.x%d")}
  in
  let describe n scope =
    let load_space_type _ = Lwt.return_some (forum n) in
    Consent.describe_request ~did ~name_account:Lwt.return ~load_space_type
      (resolve scope)
    |> Lwt_main.run
  in
  let one = "space:com.atmoboards.forum?skey=a" in
  ( match describe 101 one with
  | Asks_for {spaces= [{access= [_; {collections; note; _}]; _}]; _}, Some _ ->
      check (list string) "not listed" [] collections ;
      check (option string) "counted"
        (Some
           "This covers 101 collections, which are too many to list. \
            atmoboards.com can change them, and the app's access will change \
            with them." )
        note
  | _ ->
      fail "expected one space" ) ;
  let many =
    List.init 11 (Printf.sprintf "space:com.atmoboards.forum?skey=a%d")
    |> String.concat " "
  in
  ( match describe 100 many with
  | Refused reason, None ->
      check string "refused" (Consent.problem_to_string Too_many) reason
  | _ ->
      fail "expected it to be refused" ) ;
  match describe 50 many with
  | Asks_for _, Some scope ->
      check int "granted" 11 (List.length (Scopes.of_string scope))
  | _ ->
      fail "expected it to be shown"

let () =
  run "consent"
    [ ( "request"
      , [ ("resolve", `Quick, test_request)
        ; ("permission set text", `Quick, test_set_text) ] )
    ; ( "scopes"
      , [ ("describe", `Quick, test_describe_scope)
        ; ("bluesky", `Quick, test_describe_bluesky)
        ; ("chat", `Quick, test_describe_chat)
        ; ("nothing is hidden", `Quick, test_nothing_is_hidden)
        ; ("uploads", `Quick, test_describe_uploads) ] )
    ; ( "spaces"
      , [ ("describe", `Quick, test_describe_space)
        ; ("names", `Quick, test_space_names)
        ; ("limits", `Quick, test_space_limits) ] ) ]
