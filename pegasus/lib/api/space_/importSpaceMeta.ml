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
          Space.Import.check_meta archive ~check_space:(fun space ->
              List.iter
                (fun op ->
                  ignore (Common.assert_authority ctx space op : string) )
                ops )
          |> Lwt.map snd ) )
