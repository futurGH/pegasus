(* records referenced by users or apps, from the repo's pds *)

open Lexicons.Com.Atproto.Repo.GetRecord.Main

(* the value of a record, for our own use. if the repo is on this server, it's read
   directly, since our own hostname might resolve to a private address here. fails if it's
   longer than [max_size] bytes as json *)
let fetch_up_to ~max_size ~pds ~did ~collection ~rkey =
  if pds = Env.host_endpoint then
    let%lwt {db; _} = Repository.load ~ensure_active:true did in
    match%lwt
      User_store.get_small_record db (collection ^ "/" ^ rkey) ~max_size
    with
    | Some data ->
        let json = Cbor_json.create data in
        let out = Buffer.create 4096 in
        Cbor_json.write json out ~max_length:(max_size + 1) ;
        if Buffer.length out > max_size then failwith "record is too large" ;
        Lwt.return (Json_input.of_existing_string (Buffer.contents out))
    | None ->
        failwith "record not found, or it's too large"
  else
    let module Xrpc = Util.Http.Make_public_xrpc (struct
      let max_size = max_size
    end) in
    let%lwt {value; _} =
      Xrpc.query
        (Hermes.make_client ~service:pds ())
        nsid
        (params_to_yojson {repo= did; collection; rkey; cid= None})
        output_of_yojson
    in
    Lwt.return value

(* how much is read before the response starts. it's only parsed if that's all of it *)
let max_parsed = 128 * 1024

(* the start of a response, and whether that's all of it *)
let read_start ({body; _} : Util.Http.exchange) : (string * bool) Lwt.t =
  let chunks = Cohttp_lwt.Body.to_stream body in
  let buffer = Buffer.create 4096 in
  let rec read () =
    if Buffer.length buffer > max_parsed then
      Lwt.return (Buffer.contents buffer, false)
    else
      match%lwt Lwt_stream.get chunks with
      | Some chunk ->
          Buffer.add_string buffer chunk ;
          read ()
      | None ->
          Lwt.return (Buffer.contents buffer, true)
  in
  read ()

(* a response that started with [first]. reading it fails if it isn't a record, and before
   the end of it, or nobody could tell. parsing something of this size would take a while,
   but it could be anything that starts like a record *)
let check_large ({body; _} as exchange : Util.Http.exchange) ~uri ~first :
    Util.Http.exchange =
  let scanner =
    Json_scanner.create
      [ {name= "uri"; is_required= true; starts_with= "\""}
      ; {name= "cid"; is_required= false; starts_with= "\"n"}
      ; {name= "value"; is_required= true; starts_with= ""} ]
  in
  Json_scanner.scan scanner first ;
  let chunks = Cohttp_lwt.Body.to_stream body in
  let checked = ref (Some first) in
  let next () =
    match !checked with
    | None ->
        Lwt.return_none
    | Some _ as chunk -> (
        let%lwt following = Lwt_stream.get chunks in
        match
          Option.fold following
            ~none:(fun () -> Json_scanner.finish scanner)
            ~some:(fun chunk () -> Json_scanner.scan scanner chunk)
            ()
        with
        | () ->
            checked := following ;
            Lwt.return chunk
        | exception Json_scanner.Invalid reason ->
            Log.info (fun log ->
                log
                  "stopped sending the response from %s, it isn't a record: %s"
                  (Uri.to_string uri) reason ) ;
            Lwt.fail Util.Http.Incomplete_response )
  in
  {exchange with body= Cohttp_lwt.Body.of_stream (Lwt_stream.from next)}

(* answers with what another server has. fails if it doesn't have the record *)
let respond ~pds ~did ~collection ~rkey : Dream.response Lwt.t =
  let max_size = Util.Http.max_record_size in
  let uri =
    Uri.with_query'
      (Uri.with_path (Uri.of_string pds) ("/xrpc/" ^ nsid))
      [("repo", did); ("collection", collection); ("rkey", rkey)]
  in
  let headers = Http.Header.of_list [("Accept", "application/json")] in
  let with_timeout f = Lwt_unix.with_timeout 30. f in
  let%lwt ({response; close; _} as exchange) =
    with_timeout (fun () ->
        Util.Http.start ~public_only:true ~max_size ~headers `GET uri )
  in
  try%lwt
    let status = Http.Status.to_int (Http.Response.status response) in
    if status < 200 || status > 299 then
      failwith ("unexpected status " ^ string_of_int status) ;
    let content_length =
      match Cohttp.Response.encoding response with
      | Fixed length when Int64.compare length (Int64.of_int max_size) > 0 ->
          failwith "record is too large"
      | Fixed length ->
          [("Content-Length", Int64.to_string length)]
      | _ ->
          []
    in
    match%lwt with_timeout (fun () -> read_start exchange) with
    | json, true -> (
      match output_of_yojson (Json_input.of_existing_string json) with
      | Ok record ->
          output_to_yojson record |> Yojson.Safe.to_string |> Dream.json
      | Error e ->
          failwith e )
    | first, false ->
        Util.Http.pass_on
          (check_large exchange ~uri ~first)
          ~headers:
            ( ("Content-Type", Dream.application_json)
            :: ("X-Content-Type-Options", "nosniff")
            :: content_length )
  with exn ->
    let%lwt () = close () in
    Lwt.reraise exn
