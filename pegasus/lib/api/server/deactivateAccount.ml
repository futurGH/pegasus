open Lexicons.Com.Atproto.Server.DeactivateAccount.Main

let deactivate_account ~did db =
  (* so that a commit can't be announced after this *)
  let%lwt () =
    User_store.with_account_lock did (fun () ->
        Data_store.deactivate_actor did db )
  in
  Moved_accounts.forget did ;
  Sequencer.sequence_account db ~did ~active:false ~status:`Deactivated ()

let handler =
  Xrpc.handler ~auth:Authorization (fun {req; auth; db; _} ->
      Auth.assert_account_scope auth ~attr:Oauth.Scopes.Status
        ~action:Oauth.Scopes.Manage ;
      let did = Auth.get_authed_did_exn auth in
      (* TODO: handle delete_after *)
      let%lwt _req = Xrpc.parse_body req input_of_yojson in
      let%lwt _ = deactivate_account ~did db in
      Dream.empty `OK )
