open Lexicons.Com.Atproto.Space.ClearRecords.Main

let handler =
  Common.handler ~rate_limits:(Common.rate_limits 1) (fun ctx ->
      let%lwt {space; repo} = Xrpc.parse_body ctx.req input_of_yojson in
      let space = Common.parse_space space in
      let did = Common.assert_own_repo ctx repo in
      (* or an app that isn't allowed anything could find out if there are records *)
      Common.assert_scope ctx space DeleteSomeRecords ;
      (* the server's own records about the space aren't the account's to delete *)
      let keep =
        if space.authority = did then Space.Policy.published_collections else []
      in
      let list_deletes conn : Common.write list Lwt.t =
        let%lwt collections = Space.Store.list_collections conn space in
        List.filter (fun name -> not (List.mem name keep)) collections
        |> List.map (fun name : Common.write -> (Delete, name))
        |> Lwt.return
      in
      let%lwt store = User_store.connect did in
      (* an app needs to be allowed to delete all of them. that has to be found out
         before the transaction, so it starts over if there's another one by then *)
      let rec clear () =
        let%lwt expected = Space.Store.read store list_deletes in
        let%lwt declared = Common.get_declared ctx space expected in
        (* doesn't say which one, since not every app can see what's in the repo *)
        if not (List.for_all (Common.allows_write ctx space ~declared) expected)
        then
          Errors.auth_required ~name:"InsufficientScope"
            "scope doesn't allow delete on all collections in this repo" ;
        let%lwt is_done =
          Common.transact ctx ~did (fun tx ->
              let%lwt deletes = list_deletes tx.conn in
              if List.for_all (fun write -> List.mem write expected) deletes
              then
                let%lwt _ = Space.Store.clear_records tx space ~keep in
                Lwt.return_true
              else Lwt.return_false )
        in
        if is_done then Lwt.return_unit else clear ()
      in
      let%lwt () = clear () in
      Common.respond (output_to_yojson ()) )
