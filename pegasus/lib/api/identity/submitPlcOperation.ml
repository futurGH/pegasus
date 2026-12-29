open Lexicons.Com.Atproto.Identity.SubmitPlcOperation.Main

(* what's published can't change between the check and the submission *)
let submit ?endpoint ~did (op : Plc.signed_operation_op) db =
  Plc.with_update_lock did
  @@ fun () ->
  match%lwt Data_store.get_actor_by_identifier did db with
  | None ->
      Errors.internal_error ~msg:"actor not found" ()
  | Some actor -> (
      (* what's published only matters if the operation leaves out a key we
         hold *)
      let%lwt published_methods =
        if
          actor.kem_key = None
          || List.mem_assoc Plc.kem_method op.verification_methods
        then Lwt.return []
        else
          match%lwt Plc.get_data ?endpoint did with
          | Ok {verification_methods; _} ->
              Lwt.return verification_methods
          | Error e ->
              Errors.internal_error
                ~msg:("failed to get current did data: " ^ e)
                ()
      in
      match
        Result.bind
          (Plc.validate_operation ~handle:actor.handle
             ~signing_key:actor.signing_key (Operation op) ) (fun () ->
            Plc.validate_kem_key ~kem_key:actor.kem_key ~published_methods
              (Operation op) )
      with
      | Ok () -> (
        match%lwt Plc.submit_operation ?endpoint did (Operation op) with
        | Ok () ->
            Lwt.return_unit
        | Error (status, msg) ->
            Errors.internal_error
              ~msg:
                ( "failed to submit plc operation: " ^ Int.to_string status
                ^ " " ^ msg )
              () )
      | Error e ->
          Errors.invalid_request e )

let handler =
  Xrpc.handler ~auth:Authorization ~allow_deactivated:true
    (fun {req; auth; db; _} ->
      let did = Auth.get_authed_did_exn auth in
      Auth.assert_identity_scope auth ~attr:Oauth.Scopes.Any ;
      if not (String.starts_with ~prefix:"did:plc:" did) then
        Errors.invalid_request "this method is only for did:plc identities" ;
      let%lwt {operation= op} = Xrpc.parse_body req input_of_yojson in
      let op =
        try Result.get_ok @@ Plc.signed_operation_op_of_yojson op
        with _ -> Errors.invalid_request "invalid request body"
      in
      let%lwt () = submit ~did op db in
      let%lwt _ = Sequencer.sequence_identity db ~did () in
      let%lwt _ = Id_resolver.Did.resolve did in
      Dream.empty `OK )
