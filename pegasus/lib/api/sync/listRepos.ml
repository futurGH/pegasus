open Lexicons.Com.Atproto.Sync.ListRepos
open Main

(* none if the account has no repo that can be read *)
let get_repo (a : Data_store.Types.actor) : repo option Lwt.t =
  try%lwt
    let%lwt user_db = User_store.connect a.did in
    match%lwt User_store.get_commit user_db with
    | Some (head, {rev; _}) ->
        let active, status =
          match a.deactivated_at with
          | Some _ ->
              (Some false, Some "deactivated")
          | None ->
              (Some true, None)
        in
        Lwt.return_some
          {did= a.did; head= Cid.to_string head; rev; active; status}
    | None ->
        Log.warn (fun log -> log "%s has no commit" a.did) ;
        Lwt.return_none
  with exn ->
    Log.warn (fun log ->
        log "failed to read the repo of %s: %s" a.did (Printexc.to_string exn) ) ;
    Lwt.return_none

let handler =
  Xrpc.handler (fun ctx ->
      let {cursor; limit} = Xrpc.parse_query ctx.req params_of_yojson in
      let limit =
        match limit with
        | Some limit when limit > 0 && limit <= 1000 ->
            limit
        | _ ->
            1000
      in
      let%lwt actors = Data_store.list_actors ?cursor ~limit ctx.db in
      let%lwt repos = Lwt_list.filter_map_p get_repo actors in
      let cursor =
        if List.length actors = limit then
          Option.map (fun (a : Data_store.Types.actor) -> a.did)
          @@ Mist.Util.last actors
        else None
      in
      Dream.json @@ Yojson.Safe.to_string @@ output_to_yojson {cursor; repos} )
