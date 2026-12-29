open Lexicons.Com.Atproto.Space.CreateRecord.Main

let handler =
  Common.handler ~rate_limits:(Common.rate_limits 3) (fun ctx ->
      Xrpc.allow_large_json ctx.req ;
      let%lwt {space; repo; collection; rkey; validate; record} =
        Xrpc.parse_body ctx.req input_of_yojson
      in
      let space = Common.parse_space space in
      let did = Common.assert_own_repo ctx repo in
      Writes.check_collection collection ;
      Option.iter Common.check_rkey rkey ;
      let%lwt () = Common.assert_writes ctx space [(Create, collection)] in
      let rkey = Option.value rkey ~default:(Mist.Tid.now ()) in
      let%lwt {record; validation_status} =
        Writes.prepare_value
          ~budget:(Record_validator.new_budget ())
          ~collection ~rkey ~validate record
      in
      let%lwt commit =
        Common.transact ctx ~did (fun tx ->
            Space.Store.apply_writes tx space
              [Create {collection; rkey; value= record}] )
      in
      Common.request_kem_key ctx ~did ;
      Common.respond
        (output_to_yojson
           { uri= Writes.record_uri space ~did ~collection ~rkey
           ; cid= Writes.only_cid commit
           ; validation_status } ) )
