(* the last step of moving a repo in a space here, apart from its blobs. for one of the
   account's own spaces, importSpaceMeta comes first *)
let handler =
  (* everything that's in the repo is replaced, whatever that is *)
  let ops : Oauth.Scopes.space_operation list =
    [ ReadSpace
    ; WriteRecord (Create, "*")
    ; WriteRecord (Update, "*")
    ; WriteRecord (Delete, "*") ]
  in
  Common.handler ~allow_deactivated:true (fun ctx ->
      let did = Auth.get_authed_did_exn ctx.auth in
      Common.import_archive ctx ~ops ~error:"InvalidRepoFile" (fun archive ->
          let%lwt _, save =
            Space.Import.check_repo archive
              ~check_commit:(fun {repo; _} space ->
                if repo <> did then
                  Errors.invalid_request ~name:"RepoMismatch"
                    "this is the repo of another account" ;
                List.iter (Common.assert_scope ctx space) ops )
          in
          Lwt.return (fun archive tx -> save archive tx |> Lwt.map ignore) ) )
