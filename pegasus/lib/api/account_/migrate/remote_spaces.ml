(* what a move asks the old PDS about the account's spaces. the reasons for what fails are
   what the person is told, as sentences about one space *)
open Lexicons
module Moving = Space.Moving

type error =
  | Wait_until of float  (** there were too many requests *)
  | Gone  (** there's no such space, or no repo in it *)
  | Failed of {reason: string; is_temporary: bool}

(** the account was used here, or its move was finished from another browser *)
exception Not_unfinished

(** what the old PDS sent can't be used, and why *)
exception Refused of string

exception Too_slow

exception Interrupted of exn

let failed ?(is_temporary = false) reason = Failed {reason; is_temporary}

let signed_out =
  "Your current PDS doesn't accept your sign-in anymore. Cancel the migration \
   and start it again, and it goes on from where it was."

let describe client (exn : exn) : error =
  let log_warning () =
    Log.warn (fun log ->
        log "migration: failed to copy a space: %s" (Printexc.to_string exn) )
  in
  match exn with
  | Hermes.Xrpc_error {status= 429; _} ->
      Wait_until (Remote.get_wait_until client)
  | Hermes.Xrpc_error
      {status= 400; error= "SpaceNotFound" | "SpaceDeleted" | "RepoNotFound"; _}
    ->
      Gone
  | Hermes.Xrpc_error {error= "ExpiredToken"; _} ->
      (* another request can have got a new one just before this one arrived there *)
      failed ~is_temporary:true signed_out
  | Hermes.Xrpc_error {status; error; _}
    when status = 401 || error = "InvalidToken" ->
      log_warning () ; failed signed_out
  | Hermes.Xrpc_error {status; error; message} when status >= 300 -> (
      log_warning () ;
      let is_temporary = status >= 500 && status <> 501 in
      let said =
        (* the message is the whole response if that isn't an xrpc error *)
        if is_temporary || error = "UnknownError" then None
        else Option.bind message (Util.Syntax.display_text ~max_length:200)
      in
      match said with
      | Some said ->
          failed (Printf.sprintf "Your current PDS says: \"%s\"" said)
      | None ->
          failed ~is_temporary
            (Printf.sprintf "Your current PDS answered with an error (%d)."
               status ) )
  | Hermes.Xrpc_error _ | Interrupted _ | Lwt_unix.Timeout ->
      log_warning () ;
      failed ~is_temporary:true "We couldn't reach your current PDS."
  | Refused reason ->
      failed reason
  | Too_slow ->
      failed "Your current PDS is sending it too slowly."
  | Star.Parse_error _ ->
      log_warning () ;
      (* the connection can have been cut *)
      failed ~is_temporary:true
        "Your current PDS didn't send a complete copy that this PDS \
         understands."
  | Errors.InvalidRequestError ("UnsupportedPolicy", _) ->
      failed "This PDS doesn't support its rules for who can use it."
  | Errors.InvalidRequestError (_, reason) ->
      log_warning () ;
      failed (Printf.sprintf "This PDS can't take it: %s." reason)
  | Errors.InternalServerError ("NotReady", _) ->
      failed
        "This PDS isn't done yet with preparing the data that your account has \
         here for spaces. Try again in a few minutes."
  | Rate_limiter.Rate_limit_exceeded _ ->
      failed ~is_temporary:true "This PDS is busy. Try again in a few minutes."
  | exn ->
      Log.err (fun log ->
          log "migration: failed to save a space: %s" (Printexc.to_string exn) ) ;
      failed "Something went wrong on this PDS while saving it."

(* tries again if it could work the next time. once [is_late], that's only for what isn't
   the fault of the old PDS *)
let rec with_attempts ?(left = 3) ~(is_late : unit -> bool)
    (f : unit -> ('a, error) Lwt_result.t) : ('a, error) Lwt_result.t =
  match%lwt f () with
  | Error (Failed {is_temporary= true; reason})
    when left > 1 && ((not (is_late ())) || reason = signed_out) ->
      let%lwt () = Lwt_unix.sleep (0.25 *. float_of_int (4 - left)) in
      with_attempts ~left:(left - 1) ~is_late f
  | result ->
      Lwt.return result

(* what a server answers that doesn't have a method, or doesn't have spaces. one that has
   them would understand the request, so nothing else can be wrong with it *)
let is_unknown_method ~status ~error =
  List.mem status [404; 405; 501]
  || status = 400
     && List.mem error
          ["InvalidRequest"; "MethodNotImplemented"; "XRPCNotSupported"]

(* a list that's longer isn't believed *)
let max_spaces = ref 20_000

(* in seconds, for all of the list *)
let max_listing_duration = ref 60.

type listing =
  | No_spaces  (** the old PDS doesn't have any for anyone *)
  | Spaces of Moving.listed list  (** without duplicates *)

let encode data = Base64.encode_string ~pad:false (Bytes.to_string data)

(* what doesn't make sense is kept as something that no copy is ever equal to, so that
   it's looked at *)
let parse_listed
    ({space; repo_rev; data; space_rev} :
      Com.Atproto.Space.ListSpaces.space_view ) : Moving.listed =
  let parse_rev rev = if Mist.Tid.is_valid rev then rev else "?" in
  let is_printable = String.for_all (fun c -> c > ' ' && c <= '~') in
  { uri=
      ( if String.length space <= 1024 && is_printable space then space
        else "?" ^ Digestif.SHA256.(digest_string space |> to_hex) )
  ; repo=
      ( match (repo_rev, data) with
      | None, None ->
          No_repo
      | _ ->
          Repo
            { rev= parse_rev (Option.value repo_rev ~default:"?")
            ; data= Option.map encode data } )
  ; space_rev= Option.map parse_rev space_rev }

(* every space that belongs to the account, or that it has a repo in *)
let list_spaces ?(max_duration = !max_listing_duration) ~is_late client :
    (listing, error) Lwt_result.t =
  let not_understood () =
    failed "Your current PDS sent something that we don't understand."
  in
  let get_page cursor () =
    match%lwt
      Com.Atproto.Space.ListSpaces.Main.call ~limit:100 ?cursor client
    with
    | page ->
        Lwt.return_ok (Some page)
    | exception Hermes.Xrpc_error {status; error; _}
      when cursor = None && is_unknown_method ~status ~error ->
        Lwt.return_ok None
    | exception (Hermes.Xrpc_error {status; _} as exn)
      when status = 0 || status >= 300 ->
        Lwt.return_error (describe client exn)
    | exception exn ->
        Log.warn (fun log ->
            log "migration: failed to list spaces: %s" (Printexc.to_string exn) ) ;
        Lwt.return_error (not_understood ())
  in
  let cursors = Hashtbl.create 16 and found = Hashtbl.create 16 in
  let rec go ?(empty_pages = 0) cursor =
    match%lwt with_attempts ~is_late (get_page cursor) with
    | Error e ->
        Lwt.return_error e
    | Ok None ->
        Lwt.return_ok No_spaces
    | Ok (Some {spaces; cursor= next}) -> (
        let count = Hashtbl.length found in
        List.iter
          (fun space ->
            let listed = parse_listed space in
            Hashtbl.replace found listed.uri listed )
          spaces ;
        match next with
        | None | Some "" ->
            Lwt.return_ok
              (Spaces
                 (Hashtbl.fold (fun _ listed acc -> listed :: acc) found []) )
        | Some _ when Hashtbl.length found > !max_spaces ->
            Lwt.return_error
              (failed
                 (Printf.sprintf
                    "It would be more than %d, which is more than we can move."
                    !max_spaces ) )
        | Some next when Hashtbl.mem cursors next || empty_pages >= 10 ->
            Lwt.return_error (not_understood ())
        | Some next ->
            Hashtbl.replace cursors next () ;
            (* pages with nothing new in them could go on forever *)
            let empty_pages =
              if Hashtbl.length found = count then empty_pages + 1 else 0
            in
            go ~empty_pages (Some next) )
  in
  try%lwt Lwt_unix.with_timeout max_duration (fun () -> go None)
  with Lwt_unix.Timeout ->
    Lwt.return_error (failed "Your current PDS took too long to answer.")

(* in seconds, for the start of an answer *)
let max_delay = ref 30.

(* gives an archive to [f] as it arrives, which can raise Not_unfinished. nothing is left
   of the download after that, even if something was already wrong with the start of it *)
let fetch_archive client ~nsid ~params (f : Star.stream -> 'a Lwt.t) :
    ('a, error) Lwt_result.t =
  let close = ref (fun () -> Lwt.return_unit) in
  let get ~headers uri =
    let%lwt exchange = Util.Http.start ~public_only:true ~headers `GET uri in
    close := exchange.close ;
    Lwt.return (exchange.response, exchange.body)
  in
  let max_size = !Space_.Common.max_archive_size in
  let too_large = Refused "It's too large for this PDS." in
  let rec without_interruption (archive : Star.stream) : Star.stream =
   fun () ->
    match%lwt archive () with
    | Nil ->
        Lwt.return Lwt_seq.Nil
    | Cons (chunk, rest) ->
        Lwt.return (Lwt_seq.Cons (chunk, without_interruption rest))
    | exception ((Refused _ | Too_slow) as exn) ->
        Lwt.reraise exn
    | exception exn ->
        Lwt.fail (Interrupted exn)
  in
  Lwt.finalize
    (fun () ->
      try%lwt
        let%lwt body, _ =
          Lwt_unix.with_timeout !max_delay (fun () ->
              Hermes.query_stream ~get client nsid
                (`Assoc
                   (List.map
                      (fun (name, value) -> (name, `String value))
                      params ) ) )
        in
        Remote.read_limited ~max_size ~too_large ~too_slow:Too_slow body
        |> without_interruption |> f |> Lwt.map Result.ok
      with
      | Not_unfinished ->
          Lwt.fail Not_unfinished
      | exn ->
          Lwt.return_error (describe client exn) )
    (fun () -> !close ())

(* whether a space was there, and its owner has deleted it. servers tell everyone, so that
   apps can find out *)
let was_deleted client uri : bool Lwt.t =
  let credential_key =
    let _, public_key = Kleidos.P256.generate_keypair () in
    Kleidos.P256.pubkey_to_did_key public_key
  in
  match%lwt
    Com.Atproto.Space.AuthorizeSpaceSync.Main.call ~space:uri ~credential_key
      client
  with
  | _ ->
      Lwt.return_false
  | exception Hermes.Xrpc_error {error= "SpaceDeleted"; _} ->
      Lwt.return_true
  | exception _ ->
      Lwt.return_false
