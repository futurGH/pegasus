(* the value of a record from the repo's pds, for records referenced by users or apps. if that's
   this server, it's read directly, since our own hostname might resolve to a private address here *)
let fetch ~pds ~did ~collection ~rkey =
  if pds = Env.host_endpoint then
    let%lwt repo = Repository.load ~ensure_active:true did in
    match%lwt Repository.get_record repo (collection ^ "/" ^ rkey) with
    | Some {value; _} ->
        Lwt.return (Repository.Lex.repo_record_to_yojson value)
    | None ->
        failwith "record not found"
  else
    let open Lexicons.Com.Atproto.Repo.GetRecord.Main in
    let%lwt {value; _} =
      Util.Http.Public_xrpc.query
        (Hermes.make_client ~service:pds ())
        nsid
        (params_to_yojson {repo= did; collection; rkey; cid= None})
        output_of_yojson
    in
    Lwt.return value
