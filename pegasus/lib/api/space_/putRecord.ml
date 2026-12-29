open Lexicons.Com.Atproto.Space.PutRecord.Main

let handler =
  Common.handler ~rate_limits:(Common.rate_limits 2) (fun ctx ->
      Xrpc.allow_large_json ctx.req ;
      let%lwt {space; repo; collection; rkey; validate; record} =
        Xrpc.parse_body ctx.req input_of_yojson
      in
      let space = Common.parse_space space in
      let did = Common.assert_own_repo ctx repo in
      Writes.check_collection collection ;
      Common.check_rkey rkey ;
      let create : Common.write = (Create, collection) in
      let update : Common.write = (Update, collection) in
      (* what this turns out to be. an app only needs to be allowed to do that, but one
         that can do neither gets the same answer for both *)
      let find_write conn =
        Space.Store.get_record_cid conn space ~collection ~rkey
        |> Lwt.map (fun cid -> if Option.is_none cid then create else update)
      in
      let assert_allowed write =
        let%lwt declared = Common.get_declared ctx space [write] in
        if not (Common.allows_write ctx space ~declared create) then
          Common.assert_write ctx space ~declared update ;
        Common.assert_write ctx space ~declared write ;
        Lwt.return_unit
      in
      let%lwt store = User_store.connect did in
      let%lwt expected = Space.Store.read store find_write in
      let%lwt () = assert_allowed expected in
      let%lwt {record; validation_status} =
        Writes.prepare_value
          ~budget:(Record_validator.new_budget ())
          ~collection ~rkey ~validate record
      in
      (* the record can be created or deleted by someone else meanwhile, and whether
         the other write is allowed can't be found out in a transaction *)
      let rec put expected =
        let%lwt result =
          Common.transact ctx ~did (fun tx ->
              let%lwt write = find_write tx.conn in
              if write <> expected then Lwt.return_error write
              else
                let write : Space.Store.write =
                  if write = create then Create {collection; rkey; value= record}
                  else Update {collection; rkey; value= record}
                in
                Space.Store.apply_writes tx space [write] |> Lwt.map Result.ok )
        in
        match result with
        | Ok commit ->
            Lwt.return commit
        | Error write ->
            let%lwt () = assert_allowed write in
            put write
      in
      let%lwt commit = put expected in
      Common.request_kem_key ctx ~did ;
      Common.respond
        (output_to_yojson
           { uri= Writes.record_uri space ~did ~collection ~rkey
           ; cid= Writes.only_cid commit
           ; validation_status } ) )
