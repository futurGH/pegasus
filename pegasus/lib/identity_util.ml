type validate_handle_error =
  | InvalidFormat of string
  | TooShort of string
  | TooLong of string

let own_suffix = "." ^ String.lowercase_ascii Env.hostname

(* returns the handle the way it's saved *)
let validate_handle handle =
  let handle = Util.trim handle |> String.lowercase_ascii in
  if not (String.ends_with ~suffix:own_suffix handle) then
    if not (String.contains handle '.') then
      Error (InvalidFormat ("must end with " ^ own_suffix))
    else if not (Record_validator.is_handle handle) then
      Error (InvalidFormat "must be a domain name, like example.com")
    else Ok handle
  else
    let front =
      String.sub handle 0 (String.length handle - String.length own_suffix)
    in
    if String.contains front '.' then
      Error (InvalidFormat "can't contain periods")
    else
      match String.length front with
      | l when l < 3 ->
          Error (TooShort "must be at least 3 characters")
      | l when l > 18 ->
          Error (TooLong "must be at most 18 characters")
      | _ when not (Record_validator.is_handle handle) ->
          Error
            (InvalidFormat
               "can only contain letters, numbers and hyphens, and can't start \
                or end with a hyphen" )
      | _ ->
          Ok handle

(* a domain that email can be sent to. unlike in a handle, letters can be from any
   script *)
let is_email_domain domain =
  let is_label label =
    let len = String.length label in
    len > 0 && len <= 63
    && label.[0] <> '-'
    && label.[len - 1] <> '-'
    && String.for_all
         (function
           | 'a' .. 'z' | 'A' .. 'Z' | '0' .. '9' | '-' | '\128' .. '\255' ->
               true
           | _ ->
               false )
         label
  in
  let labels = String.split_on_char '.' domain in
  List.length labels > 1
  && List.for_all is_label labels
  (* or it's an ip address *)
  && not
       (String.for_all
          (function '0' .. '9' | '.' -> true | _ -> false)
          domain )

(* returns the address the way it's saved, or none if email can't be sent to it *)
let validate_email email =
  let email = Util.trim email |> String.lowercase_ascii in
  let is_plain =
    match Util.utf_8_chars email with
    | Some chars ->
        List.for_all
          (fun (_, char) ->
            not
              ( Util.is_invisible char
              || List.mem char (List.map Uchar.of_char ['('; ')'; '<'; '>']) ) )
          chars
    | None ->
        false
  in
  match (Emile.of_string email, String.split_on_char '@' email) with
  | Ok {name= None; domain= `Domain _, []; _}, [_; domain]
    when String.length email <= 254 && is_plain && is_email_domain domain ->
      Some email
  | _ ->
      None

let normalize_endpoint s =
  let uri = Uri.of_string s in
  let scheme = Uri.scheme uri |> Option.map String.lowercase_ascii in
  let host = Uri.host uri |> Option.map String.lowercase_ascii in
  let port =
    match (scheme, Uri.port uri) with
    | Some "https", Some 443 | Some "http", Some 80 ->
        None
    | _, port ->
        port
  in
  Uri.make ?scheme ?host ?port ~path:"" () |> Uri.to_string

let is_this_pds endpoint =
  normalize_endpoint endpoint = normalize_endpoint Env.host_endpoint

(* what a DID document says about an account on this PDS *)
type location =
  | Here
  | Here_with_other_key of string option
      (** nobody can verify its posts then. this is the published key *)
  | Elsewhere of string option  (** the endpoint of its PDS, if it has one *)

let find_location (doc : Id_resolver.Did.document)
    ~(actor : Data_store.Types.actor) =
  match Id_resolver.Did.Document.get_service doc "#atproto_pds" with
  | Some endpoint when is_this_pds endpoint ->
      let key = Id_resolver.Did.Document.get_verification_key doc "#atproto" in
      if
        Option.map (( ^ ) "did:key:") key
        = Some (Plc.did_key_of_multikey actor.signing_key)
      then Here
      else Here_with_other_key key
  | endpoint ->
      Elsewhere endpoint

type update_handle_error =
  | InvalidFormat of string
  | HandleTaken
  | TooShort of string
  | TooLong of string
  | CannotSign  (** the directory wouldn't accept an update from this PDS *)
  | InternalServerError of string

let update_handle_error_to_string = function
  | InvalidFormat m | TooShort m | TooLong m ->
      "handle " ^ m
  | HandleTaken ->
      "handle already taken"
  | CannotSign ->
      Plc.cannot_sign_next
  | InternalServerError msg ->
      msg

(* for people, on the account and admin pages *)
let cannot_change_handle =
  "The handle can't be changed here: " ^ Plc.cannot_sign_next ^ "."

(* [handle] is what validate_handle returned *)
let change_handle ?plc_endpoint ~did ~handle db =
  let is_taken () =
    Data_store.get_actor_by_handle handle db
    |> Lwt.map (function
      | Some (owner : Data_store.Types.actor) ->
          owner.did <> did
      | None ->
          false )
  in
  let update_actor () =
    match%lwt Data_store.update_actor_handle ~did ~handle db with
    | () ->
        Lwt.return_ok ()
    | exception exn ->
        (* someone else can have taken it while the directory was answering *)
        if%lwt is_taken () then Lwt.return_error HandleTaken else Lwt.fail exn
  in
  (* the first name is the one that counts. others stay, unless they're from here:
     those can only be left from a change that the directory didn't get *)
  let rename ~prev_handle also_known_as =
    ("at://" ^ handle)
    :: List.filter
         (fun name ->
           let name = String.lowercase_ascii name in
           name <> "at://" ^ handle
           && name <> "at://" ^ String.lowercase_ascii prev_handle
           && not
                ( String.starts_with ~prefix:"at://" name
                && String.ends_with ~suffix:own_suffix name ) )
         also_known_as
  in
  (* [renamed] is whether the handle was changed here already *)
  let rec update_plc ?(tries = 3) ?(renamed = false) ~prev_handle () =
    match%lwt Plc.get_latest_operation ?endpoint:plc_endpoint did with
    | Error e ->
        Lwt.return_error (InternalServerError ("failed to fetch did doc: " ^ e))
    | Ok {operation; _}
      when (renamed || prev_handle = handle)
           && operation.also_known_as
              = rename ~prev_handle operation.also_known_as ->
        Lwt.return_ok ()
    | Ok {operation= {rotation_keys; _}; _}
      when not (Plc.can_sign_next ~rotation_keys) ->
        let%lwt () =
          if renamed then
            Data_store.update_actor_handle ~did ~handle:prev_handle db
          else Lwt.return_unit
        in
        Lwt.return_error CannotSign
    | Ok {cid; operation; _} -> (
      match%lwt update_actor () with
      | Error e ->
          Lwt.return_error e
      | Ok () -> (
          let signed =
            Plc.sign_operation Env.rotation_key
              (Operation
                 { type'= "plc_operation"
                 ; prev= Some cid
                 ; also_known_as= rename ~prev_handle operation.also_known_as
                 ; rotation_keys= operation.rotation_keys
                 ; verification_methods= operation.verification_methods
                 ; services= operation.services } )
          in
          match%lwt
            Plc.submit_operation ?endpoint:plc_endpoint ~if_latest:cid did
              signed
          with
          | Ok _ ->
              Lwt.return_ok ()
          (* there's another operation by now, which this one has to follow *)
          | Error ((409 | 412), _) when tries > 1 ->
              update_plc ~tries:(tries - 1) ~renamed:true ~prev_handle ()
          | Error (status, msg) ->
              Lwt.return_error
                (InternalServerError
                   (Printf.sprintf "failed to submit plc operation: %d %s"
                      status msg ) ) ) )
  in
  Plc.with_update_lock did
  @@ fun () ->
  if%lwt is_taken () then Lwt.return_error HandleTaken
  else
    let%lwt {handle= prev_handle; _} =
      Data_store.get_actor_by_identifier did db |> Lwt.map Option.get
    in
    let%lwt plc_result =
      if String.starts_with ~prefix:"did:plc:" did then
        update_plc ~prev_handle ()
      else update_actor ()
    in
    match plc_result with
    | Error e ->
        Lwt.return_error e
    | Ok () ->
        let () = Ttl_cache.String_cache.remove Id_resolver.Did.cache did in
        let%lwt _ = Sequencer.sequence_identity db ~did ~handle () in
        Lwt.return_ok ()

let update_handle ?plc_endpoint ~did ~handle db =
  match validate_handle handle with
  | Error (InvalidFormat e) ->
      Lwt.return_error (InvalidFormat e)
  | Error (TooShort e) ->
      Lwt.return_error (TooShort e)
  | Error (TooLong e) ->
      Lwt.return_error (TooLong e)
  | Ok handle ->
      change_handle ?plc_endpoint ~did ~handle db
