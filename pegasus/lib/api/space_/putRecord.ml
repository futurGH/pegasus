open Lexicons.Com.Atproto.Space.PutRecord.Main

let handler =
  Common.handler ~rate_limits:(Common.rate_limits 2) (fun ctx ->
      let%lwt {space; repo; collection; rkey; validate; record} =
        Xrpc.parse_body ctx.req input_of_yojson
      in
      let space = Common.parse_space space in
      let did = Common.assert_own_repo ctx repo in
      Writes.check_collection collection ;
      Common.check_rkey rkey ;
      let create : Common.write = (Create, collection) in
      let update : Common.write = (Update, collection) in
      let%lwt declared = Common.get_declared ctx space [create; update] in
      (* which one it is isn't known yet, but nothing below matters to an app that
         can't do either *)
      if not (Common.allows_write ctx space ~declared create) then
        Common.assert_write ctx space ~declared update ;
      let%lwt {record; validation_status} =
        Writes.prepare_value ~collection ~rkey ~validate record
      in
      let%lwt commit =
        Common.transact ctx ~did (fun tx ->
            let%lwt existing =
              Space.Store.get_record_cid tx.conn space ~collection ~rkey
            in
            let write, (store_write : Space.Store.write) =
              match existing with
              | Some _ ->
                  (update, Update {collection; rkey; value= record})
              | None ->
                  (create, Create {collection; rkey; value= record})
            in
            Common.assert_write ctx space ~declared write ;
            Space.Store.apply_writes tx space [store_write] )
      in
      Common.request_kem_key ctx ~did ;
      Common.respond
        (output_to_yojson
           { uri= Writes.record_uri space ~did ~collection ~rkey
           ; cid= Writes.only_cid commit
           ; validation_status } ) )
