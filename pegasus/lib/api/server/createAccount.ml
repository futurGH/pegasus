open Lexicons.Com.Atproto.Server.CreateAccount.Main

type create_account_error =
  | InviteCodeRequired
  | InvalidInviteCode
  | InvalidHandle of string
  | InvalidEmail
  | InvalidDid
  | EmailAlreadyExists
  | HandleAlreadyExists
  | DidAlreadyExists
  | PlcError of string
  | InviteUseFailure

type create_account_result = {did: string; handle: string}

(* the invite code can be used again if [f] fails *)
let returning_invite ?invite_code db f =
  try%lwt f ()
  with exn ->
    let backtrace = Printexc.get_raw_backtrace () in
    let%lwt () =
      match invite_code with
      | Some code -> (
        try%lwt Data_store.return_invite ~code db
        with e -> Lwt.return (Errors.log_exn e) )
      | None ->
          Lwt.return_unit
    in
    Printexc.raise_with_backtrace exn backtrace

(* an empty one, unless the account has one already *)
let create_repo did =
  Util.mkfile_p (Util.Constants.user_db_filepath did) ~perm:0o644 ;
  let%lwt repo = Repository.load ~create:true did in
  let%lwt () =
    if repo.commit = None then
      Repository.put_initial_commit repo |> Lwt.map ignore
    else Lwt.return_unit
  in
  Lwt.return repo

(* for an account that was just added, which isn't active until it has a repo. if
   this fails, the account is removed, and the person can try again *)
let set_up_new_account ~did db =
  let had_db = Sys.file_exists (Util.Constants.user_db_filepath did) in
  let remove () =
    User_store.with_account_lock did
    @@ fun () ->
    match%lwt Data_store.get_actor_by_identifier did db with
    | Some {deactivated_at= Some since; _} when since = Data_store.being_created
      ->
        (* the account goes last, because someone can create it again after that *)
        User_store.with_closed did (fun () ->
            if not had_db then User_store.delete_files did ;
            Data_store.delete_actor did db )
    | _ ->
        (* it was activated in the meantime *)
        Lwt.return_unit
  in
  try%lwt
    let%lwt repo = create_repo did in
    let%lwt () =
      User_store.with_account_lock did (fun () ->
          Data_store.activate_actor did db )
    in
    Lwt.return repo
  with exn ->
    let backtrace = Printexc.get_raw_backtrace () in
    let%lwt () = try%lwt remove () with e -> Lwt.return (Errors.log_exn e) in
    Printexc.raise_with_backtrace exn backtrace

(* tells relays about a new account *)
let sequence_new_account ~did ~handle repo db =
  let%lwt _ = Sequencer.sequence_identity db ~did ~handle () in
  let%lwt _ = Sequencer.sequence_account db ~did ~active:true () in
  let%lwt {commit= commit_cid, commit; _} =
    Repository.apply_writes repo [] None
  in
  let commit_block =
    commit |> User_store.Types.signed_commit_to_yojson |> Dag_cbor.encode_yojson
  in
  let block_stream = Lwt_seq.of_list [(commit_cid, commit_block)] in
  let%lwt blocks =
    Car.blocks_to_stream commit_cid block_stream |> Car.collect_stream
  in
  Sequencer.sequence_sync db ~did ~rev:commit.rev ~blocks () |> Lwt.map ignore

(* [add] fails if another request has added an account with the same handle, email
   address or did since they were checked *)
let adding_actor ~did ~handle ~email db add =
  try%lwt Lwt.map Result.ok (add ()) with
  | Data_store.Invite_unavailable ->
      Lwt.return_error InviteUseFailure
  | exn -> (
      let backtrace = Printexc.get_raw_backtrace () in
      match%lwt
        Lwt.all
          [ Data_store.get_actor_by_email email db
          ; Data_store.get_actor_by_handle handle db
          ; Data_store.get_actor_by_identifier did db ]
      with
      | [Some _; _; _] ->
          Lwt.return_error EmailAlreadyExists
      | [_; Some _; _] ->
          Lwt.return_error HandleAlreadyExists
      | [_; _; Some _] ->
          Lwt.return_error DidAlreadyExists
      | _ ->
          Printexc.raise_with_backtrace exn backtrace )

let create_account ~email ~handle ~password ?invite_code ?did ?recovery_key db =
  (* validate invite code if required *)
  let%lwt invite_valid =
    match invite_code with
    | None when Env.invite_required = true ->
        Lwt.return_error InviteCodeRequired
    | Some code when Env.invite_required = true -> (
        let%lwt invite = Data_store.get_invite ~code db in
        match invite with
        | Some i when i.remaining > 0 ->
            Lwt.return_ok ()
        | _ ->
            Lwt.return_error InvalidInviteCode )
    | _ ->
        Lwt.return_ok ()
  in
  match invite_valid with
  | Error e ->
      Lwt.return_error e
  | Ok () -> (
    (* validate handle *)
    match Identity_util.validate_handle handle with
    | Error (InvalidFormat e) | Error (TooLong e) | Error (TooShort e) ->
        Lwt.return_error (InvalidHandle ("handle " ^ e))
    | Ok handle -> (
      match Identity_util.validate_email email with
      | None ->
          Lwt.return_error InvalidEmail
      | Some email -> (
        (* check for existing accounts *)
        match%lwt
          Lwt.all
            [ Data_store.get_actor_by_email email db
            ; Data_store.get_actor_by_handle handle db ]
        with
        | [Some _; _] ->
            Lwt.return_error EmailAlreadyExists
        | [_; Some _] ->
            Lwt.return_error HandleAlreadyExists
        | _ -> (
            (* create or validate DID *)
            let%lwt did_result =
              match did with
              | Some did when not (User_store.is_supported_did did) ->
                  Lwt.return_error InvalidDid
              | Some did -> (
                match%lwt Data_store.get_actor_by_identifier did db with
                | Some _ ->
                    Lwt.return_error DidAlreadyExists
                | None ->
                    Lwt.return_ok (did, None) )
              | None -> (
                  let signing_key, signing_did_key =
                    Data_store.generate_key Signing
                  in
                  let kem_key, kem_did_key = Data_store.generate_key Kem in
                  let rotation_did_keys =
                    match recovery_key with Some rk -> [rk] | None -> []
                  in
                  match%lwt
                    Plc.submit_genesis Env.rotation_key signing_did_key
                      ~kem_did_key ~rotation_did_keys handle
                  with
                  | Ok did ->
                      Lwt.return_ok (did, Some (signing_key, kem_key))
                  | Error e ->
                      Lwt.return_error (PlcError e) )
            in
            match did_result with
            | Error e ->
                Lwt.return_error e
            | Ok (did, published_keys) -> (
                let add_actor () =
                  match published_keys with
                  | Some (signing_key, kem_key) ->
                      Data_store.create_actor
                        ~deactivated_at:Data_store.being_created ?invite_code
                        ~did ~handle ~email ~password ~signing_key ~kem_key db
                  | None ->
                      Data_store.create_migrating_actor
                        ~deactivated_at:Data_store.being_created ?invite_code
                        ~did ~handle ~email ~password db
                      |> Lwt.map ignore
                in
                match%lwt adding_actor ~did ~handle ~email db add_actor with
                | Error e ->
                    Lwt.return_error e
                | Ok () ->
                    let%lwt repo =
                      returning_invite ?invite_code db (fun () ->
                          set_up_new_account ~did db )
                    in
                    let%lwt () = sequence_new_account ~did ~handle repo db in
                    Lwt.return_ok {did; handle} ) ) ) ) )

let handler =
  Xrpc.handler (fun ctx ->
      let%lwt input = Xrpc.parse_body ctx.req input_of_yojson in
      let%lwt () =
        match (input.did, Auth.Verifiers.parse_bearer ctx.req) with
        | None, _ ->
            Lwt.return_unit
        | Some did, Ok token ->
            Auth.verify_did_ownership ~nsid ~did token
        | Some did, Error _ ->
            Errors.auth_required
              ("missing auth to create account with did " ^ did)
      in
      match%lwt
        create_account ~email:(Option.get input.email) ~handle:input.handle
          ~password:(Option.get input.password)
          ?invite_code:input.invite_code ?did:input.did
          ?recovery_key:input.recovery_key ctx.db
      with
      | Error InviteCodeRequired ->
          Errors.invalid_request ~name:"InvalidInviteCode"
            "no invite code provided"
      | Error InvalidInviteCode ->
          Errors.invalid_request ~name:"InvalidInviteCode" "invalid invite code"
      | Error (InvalidHandle e) ->
          Errors.invalid_request ~name:"InvalidHandle" e
      | Error InvalidEmail ->
          Errors.invalid_request "invalid email address"
      | Error InvalidDid ->
          Errors.invalid_request "invalid did"
      | Error EmailAlreadyExists ->
          Errors.invalid_request "an account with that email already exists"
      | Error HandleAlreadyExists ->
          Errors.invalid_request "an account with that handle already exists"
      | Error DidAlreadyExists ->
          Errors.invalid_request "an account with that did already exists"
      | Error (PlcError e) ->
          failwith e
      | Error InviteUseFailure ->
          failwith "failed to use invite code"
      | Ok {did; handle} ->
          let access_jwt, refresh_jwt = Jwt.generate_jwt did in
          Dream.json @@ Yojson.Safe.to_string
          @@ output_to_yojson
               {access_jwt; refresh_jwt; did; handle; did_doc= None} )
