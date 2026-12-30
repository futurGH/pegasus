open Lexicons.Com.Atproto.Server.ResetPassword.Main

type reset_password_error = InvalidToken | ExpiredToken

let reset_password ~token ~password db =
  let purpose = Auth_code.Reset_password in
  match%lwt Auth_code.find_account ~purpose ~code:token db with
  | None ->
      Lwt.return_error InvalidToken
  | Some did -> (
    match%lwt Auth_code.check ~purpose ~code:token ~did db with
    | Ok () ->
        let%lwt () = Data_store.update_password ~did ~password db in
        Lwt.return_ok did
    | Error _ ->
        Lwt.return_error ExpiredToken )

let handler =
  Xrpc.handler
    ~rate_limits:
      [ Route
          { duration_ms= 5 * Util.Time.minute
          ; points= 50
          ; calc_key= None
          ; calc_points= None } ]
    (fun {req; db; _} ->
      let%lwt {token; password} = Xrpc.parse_body req input_of_yojson in
      if password = "" then Errors.invalid_request "password can't be empty" ;
      match%lwt reset_password ~token ~password db with
      | Ok _ ->
          Dream.empty `OK
      | Error InvalidToken ->
          Errors.invalid_request ~name:"InvalidToken" "invalid or expired token"
      | Error ExpiredToken ->
          Errors.invalid_request ~name:"ExpiredToken" "token expired or invalid" )
