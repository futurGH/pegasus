module Meta_archive = Space.Meta_archive

(* the first step of moving a space here. it's the account's own, and could be here
   already, for example from an earlier try *)
let handler =
  let ops : Oauth.Scopes.space_operation list =
    [ManageSpace Create; ManageSpace Update]
  in
  Common.handler ~allow_deactivated:true (fun ctx ->
      let did = Auth.get_authed_did_exn ctx.auth in
      Common.import_archive ctx ~authority:did ~ops ~error:"InvalidSpaceMeta"
        (fun archive ->
          let%lwt space, pairs = Meta_archive.read archive in
          List.iter
            (fun op -> ignore (Common.assert_authority ctx space op : string))
            ops ;
          let%lwt policy, entries = Meta_archive.read_contents pairs in
          let member_count = ref 0 and latest_rev = ref None in
          let%lwt () =
            Lwt_seq.map
              (function
                | Meta_archive.Member _ ->
                    incr member_count
                | Writer {space_rev; _} ->
                    latest_rev := max !latest_rev (Some space_rev) )
              entries
            |> Common.read_all
          in
          let limit = !Space.Settings.max_published_members in
          if Space.Policy.publishes_members policy && !member_count > limit then
            Errors.invalid_request
              (Printf.sprintf
                 "this server can't publish a list of more than %d members. \
                  turn off publishMembers before you move this space"
                 limit ) ;
          Lwt.return (fun archive tx ->
              let entries () =
                let%lwt _, pairs = Meta_archive.read archive in
                let%lwt _, entries = Meta_archive.read_contents pairs in
                entries ()
              in
              let%lwt {writes; _} =
                Space.Settings.import tx space policy ~latest_rev:!latest_rev
                  ~members:
                    (Lwt_seq.filter_map
                       (function
                         | Meta_archive.Member (did, access) ->
                             Some (did, access)
                         | Writer _ ->
                             None )
                       entries )
                  ~writers:
                    (Lwt_seq.filter_map
                       (function
                         | Meta_archive.Writer writer ->
                             Some writer
                         | Member _ ->
                             None )
                       entries )
              in
              Space.Store.apply_writes tx space writes |> Lwt.map ignore ) ) )
