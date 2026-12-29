module Archive = Space.Archive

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
          let%lwt commit, records = Archive.read archive in
          if commit.repo <> did then
            Errors.invalid_request ~name:"RepoMismatch"
              "this is the repo of another account" ;
          let space = Common.parse_space commit.space in
          List.iter (Common.assert_scope ctx space) ops ;
          let%lwt () = Common.read_all records in
          (* the other server's clock could've been wrong *)
          let previous =
            if Space.Clock.is_in_future commit.rev then None
            else Some commit.rev
          in
          Lwt.return (fun archive tx ->
              let%lwt _, records = Archive.read archive in
              (* only the server writes these. the ones that belong in the repo are there
                 since importSpaceMeta *)
              let keep = Space.Policy.published_collections in
              let is_kept ({path; _} : Space.Store.imported_record) =
                List.exists
                  (fun collection ->
                    String.starts_with ~prefix:(collection ^ "/") path )
                  keep
              in
              Lwt_seq.filter (fun record -> not (is_kept record)) records
              |> Space.Store.import_records tx space ~keep ~previous
              |> Lwt.map ignore ) ) )
