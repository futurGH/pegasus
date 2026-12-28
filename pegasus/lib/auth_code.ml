(* codes emailed to a user to confirm an action. there's one per account and
   purpose *)

type purpose =
  | Confirm_email
  | Update_email
  | Reset_password
  | Sign_plc_operation
  | Delete_account

type error = Invalid | Expired

let name = function
  | Confirm_email ->
      "confirm_email"
  | Update_email ->
      "update_email"
  | Reset_password ->
      "reset_password"
  | Sign_plc_operation ->
      "sign_plc_operation"
  | Delete_account ->
      "delete_account"

(* people type these, or copy them with the space next to them *)
let normalize code = String.uppercase_ascii (String.trim code)

(* returns the code to send to the user *)
let create ~purpose ~did ~ttl_ms db =
  let code = Util.make_code () in
  let expires_at = Util.Time.now_ms () + ttl_ms in
  let%lwt () =
    Data_store.set_email_code ~did ~purpose:(name purpose) ~code ~expires_at db
  in
  Lwt.return code

let is_current ({expires_at; _} : Data_store.Types.email_code) =
  Util.Time.now_ms () < expires_at

let check ~purpose ~code ~did db =
  match%lwt Data_store.get_email_code ~did ~purpose:(name purpose) db with
  | Some email_code when email_code.code = normalize code ->
      if is_current email_code then Lwt.return_ok ()
      else Lwt.return_error Expired
  | _ ->
      Lwt.return_error Invalid

(* for when only the code is known; none if there's no such code, not even an
   expired one *)
let find_account ~purpose ~code db =
  Data_store.get_did_by_email_code ~purpose:(name purpose)
    ~code:(normalize code) db

(* whether there's a code waiting to be used *)
let is_pending ~purpose ~did db =
  match%lwt Data_store.get_email_code ~did ~purpose:(name purpose) db with
  | Some email_code ->
      Lwt.return (is_current email_code)
  | None ->
      Lwt.return_false

let clear ~purpose ~did db =
  Data_store.delete_email_code ~did ~purpose:(name purpose) db
