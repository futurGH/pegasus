(* the value of a record from the repo's pds, for records referenced by users or apps. if that's
   this server, it's read directly, since our own hostname might resolve to a private address here.
   fails if it's longer than [max_size] bytes as json *)
let fetch_up_to ~max_size ~pds ~did ~collection ~rkey =
  if pds = Env.host_endpoint then
    let%lwt repo = Repository.load ~ensure_active:true did in
    match%lwt Repository.get_record repo (collection ^ "/" ^ rkey) with
    | Some {value; _} ->
        let value = Repository.Lex.repo_record_to_yojson value in
        if String.length (Yojson.Safe.to_string value) > max_size then
          failwith "record is too large" ;
        Lwt.return value
    | None ->
        failwith "record not found"
  else
    let open Lexicons.Com.Atproto.Repo.GetRecord.Main in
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

let fetch = fetch_up_to ~max_size:Util.Http.max_record_size
