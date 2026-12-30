open Lexicons.Com.Atproto.Server.DeleteAccount.Main

let rec rm_rf path =
  if Sys.is_directory path then (
    Sys.readdir path
    |> Array.iter (fun name -> rm_rf (Filename.concat path name)) ;
    Sys.rmdir path )
  else Sys.remove path

(* everything that's here of an account, inside of its lock. [also] is done in the same
   step, and can add it again *)
let delete_data ?(also = fun _ -> Lwt.return_ok ()) ~did db =
  Moved_accounts.forget did ;
  User_store.with_closed did
  @@ fun () ->
  Util.Sqlite.use_pool db
  @@ fun conn ->
  Util.Sqlite.commit_to_disk conn
  @@ fun conn ->
  Util.Sqlite.transact conn (fun () ->
      let open Util.Syntax in
      let$! () = Data_store.Queries.delete_reserved_keys_by_did ~did conn in
      let$! () = Data_store.Queries.delete_actor ~did conn in
      let user_blobs_dir = Util.Constants.user_blobs_location did in
      User_store.delete_files did ;
      ( if Sys.file_exists user_blobs_dir then
          try rm_rf user_blobs_dir with _ -> () ) ;
      also conn )

let delete_account ~did db =
  let%lwt () =
    try%lwt
      (* a write that's being saved finishes first *)
      User_store.with_account_lock did (fun () -> delete_data ~did db)
    with e ->
      Errors.(
        log_exn e ;
        internal_error ~msg:"failed to delete account" () )
  in
  Sequencer.sequence_account db ~did ~active:false ~status:`Deleted ()

let handler =
  Xrpc.handler (fun {req; db; _} ->
      let%lwt {did; password; token} = Xrpc.parse_body req input_of_yojson in
      match%lwt Data_store.get_actor_by_identifier did db with
      | None ->
          Errors.invalid_request "account not found"
      | Some actor -> (
          let password_hash = actor.password_hash |> Bcrypt.hash_of_string in
          if not (Bcrypt.verify password password_hash) then
            Errors.auth_required "invalid did or password" ;
          match%lwt
            Auth_code.check ~purpose:Delete_account ~code:token ~did db
          with
          | Ok () ->
              let%lwt _ = delete_account ~did db in
              Dream.empty `OK
          | Error Invalid ->
              Errors.invalid_request ~name:"InvalidToken" "token is invalid"
          | Error Expired ->
              Errors.invalid_request ~name:"ExpiredToken" "token is expired" ) )
