(* the headers that prove to a reader that a commit or record is genuine, see
   space/mac.ml *)

module Mac = Space.Mac

(* what the reader asked for, and the secret that it shares with the account *)
type mac = {request: Mac.request; secret: bytes}

(* none if it didn't ask for any *)
type t = mac option

(* everyone but the account itself has to ask for one. this has to come after the
   check that they can read the repo *)
let prepare (ctx : Xrpc.context) profile ~repo : t Lwt.t =
  let headers = Dream.headers ctx.req in
  let valid = function
    | Ok value ->
        value
    | Error reason ->
        Errors.invalid_request ~name:"InvalidSpaceMac" reason
  in
  let request =
    match ctx.auth with
    | SpaceCredential _ ->
        Some (valid (Mac.require_request profile ~headers))
    | _ ->
        valid (Mac.parse_request profile ~headers)
  in
  match request with
  | None ->
      Lwt.return_none
  | Some request -> (
    match%lwt Data_store.get_actor_by_identifier repo ctx.db with
    | Some {kem_key= Some key; _} ->
        let privkey, _ = Kleidos.parse_multikey_str key in
        let secret =
          valid (Kleidos.Kem.decapsulate ~privkey ~key_share:request.key_share)
        in
        Lwt.return_some {request; secret}
    | _ ->
        Common.request_kem_key ctx ~did:repo ;
        Errors.internal_error ~name:"NotReady"
          ~msg:
            "this account doesn't have the key yet that proves its data is \
             genuine. try again later"
          () )

(* a cache must not give a response with one reader's mac to another, also not one
   without any. apps in browsers can only read the headers that are listed *)
let headers profile (mac : t) create =
  match mac with
  | None ->
      [("Vary", "Accept-Signature")]
  | Some {request; secret} ->
      ( "Access-Control-Expose-Headers"
      , Mac.covered_header profile ^ ", Signature-Input, Signature" )
      :: create ~secret request

let record_headers mac ~uri ~cid =
  headers Record mac (Mac.record_headers ~uri ~cid)

let commit_headers mac commit =
  headers Commit mac (fun ~secret request ->
      Mac.commit_headers ~secret request commit )

let commit_of_repo space ~repo ({rev; hash} : Space.Store.repo) : Mac.commit =
  { ver= 1
  ; repo
  ; space= Util.Space_uri.space_to_string space
  ; rev
  ; data= Lthash.digest hash }

let view_commit ({ver; repo; space; rev; data} : Mac.commit) :
    Lexicons.Com.Atproto.Space.Defs.commit =
  {ver; repo; space; rev; data}
