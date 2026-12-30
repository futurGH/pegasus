let format_size bytes =
  if bytes < 1024 then Printf.sprintf "%d B" bytes
  else if bytes < 1024 * 1024 then
    Printf.sprintf "%.1f KB" (float_of_int bytes /. 1024.0)
  else if bytes < 1024 * 1024 * 1024 then
    Printf.sprintf "%.1f MB" (float_of_int bytes /. 1024.0 /. 1024.0)
  else
    Printf.sprintf "%.1f GB" (float_of_int bytes /. 1024.0 /. 1024.0 /. 1024.0)

let format_date timestamp_ms =
  let ts = float_of_int timestamp_ms /. 1000.0 in
  let dt = Timedesc.of_timestamp_float_s_exn ts in
  Format.asprintf "%a"
    (Timedesc.pp
       ~format:"{year}-{mon:0X}-{day:0X}, {12hour:0X}:{min:0X} {am/pm:XX}" () )
    dt

let get_blob_size ~did ~cid ~storage : int Lwt.t =
  match%lwt Blob_store.size ~did ~cid ~storage with
  | Ok size ->
      Lwt.return (Option.value size ~default:0)
  | Error e ->
      Log.err (fun log ->
          log "failed to get the size of blob %s of %s: %s" (Cid.to_string cid)
            did
            (Blob_store.error_to_string e) ) ;
      Lwt.return 0

(* s3 has to be asked for each size *)
let size_pool = Lwt_pool.create 10 (fun () -> Lwt.return_unit)

let blob_to_view
    ( did
    , handle
    , created_at
    , ({cid; mimetype; storage} : User_store.Types.blob)
    , usage ) : Frontend.AdminBlobsPage.blob Lwt.t =
  let%lwt size =
    Lwt_pool.use size_pool (fun () -> get_blob_size ~did ~cid ~storage)
  in
  Lwt.return
    { Frontend.AdminBlobsPage.did
    ; handle
    ; user_created_at= format_date created_at
    ; cid= Cid.to_string cid
    ; mimetype
    ; storage= Blob_store.storage_to_string storage
    ; size= format_size size
    ; is_public= usage.User_store.is_public
    ; is_in_space= usage.is_in_space }

let list_all_blobs ~limit ~cursor db =
  let%lwt actors = Data_store.list_actors ~limit:1000 db in
  let%lwt all_blobs =
    Lwt_list.fold_left_s
      (fun acc (actor : Data_store.Types.actor) ->
        try%lwt
          let%lwt user_db = User_store.connect actor.did in
          let%lwt blobs = User_store.list_blobs user_db ~limit:100 ~cursor:"" in
          let%lwt blob_metadata =
            Lwt_list.map_s
              (fun cid ->
                let%lwt usage = User_store.get_blob_usage user_db cid in
                Lwt.return
                  (Option.map
                     (fun blob ->
                       (actor.did, actor.handle, actor.created_at, blob, usage) )
                     usage.blob ) )
              blobs
          in
          let filtered_blobs = List.filter_map (fun x -> x) blob_metadata in
          Lwt.return (acc @ filtered_blobs)
        with exn ->
          Log.warn (fun log ->
              log "couldn't list the blobs of %s: %s" actor.did
                (Printexc.to_string exn) ) ;
          Lwt.return acc )
      [] actors
  in
  let sorted_blobs =
    List.sort
      (fun (did1, _, _, (blob1 : User_store.Types.blob), _)
           (did2, _, _, (blob2 : User_store.Types.blob), _) ->
        let did_cmp = String.compare did1 did2 in
        if did_cmp <> 0 then did_cmp else Cid.compare blob1.cid blob2.cid )
      all_blobs
  in
  let cursor_of (did, _, _, ({cid; _} : User_store.Types.blob), _) =
    did ^ ":" ^ Cid.to_string cid
  in
  let filtered =
    if cursor = "" then sorted_blobs
    else List.filter (fun blob -> cursor_of blob > cursor) sorted_blobs
  in
  (* take limit + 1 for pagination *)
  let page =
    if List.length filtered > limit then
      List.filteri (fun i _ -> i < limit) filtered
    else filtered
  in
  let has_more = List.length filtered > limit in
  let next_cursor =
    if has_more then Option.map cursor_of (Mist.Util.last page) else None
  in
  let%lwt blobs = Lwt_list.map_p blob_to_view page in
  Lwt.return (blobs, next_cursor)

let get_handler =
  Xrpc.handler (fun ctx ->
      match%lwt Session.is_admin_authenticated ctx.req with
      | false ->
          Dream.redirect ctx.req "/admin/login"
      | true ->
          let cursor =
            Dream.query ctx.req "cursor" |> Option.value ~default:""
          in
          let limit = 50 in
          let%lwt blobs, next_cursor = list_all_blobs ~limit ~cursor ctx.db in
          let csrf_token = Dream.csrf_token ctx.req in
          Util.Html.render_page ~title:"Admin / Blobs"
            (module Frontend.AdminBlobsPage)
            ~props:
              { blobs
              ; csrf_token
              ; cursor
              ; next_cursor
              ; error= None
              ; success= None } )

let view_handler =
  Xrpc.handler (fun ctx ->
      match%lwt Session.is_admin_authenticated ctx.req with
      | false ->
          Dream.redirect ctx.req "/admin/login"
      | true -> (
          let did = Dream.query ctx.req "did" |> Option.value ~default:"" in
          let cid_str = Dream.query ctx.req "cid" |> Option.value ~default:"" in
          let download = Dream.query ctx.req "download" |> Option.is_some in
          match Cid.of_string cid_str with
          | Ok cid -> (
            try%lwt
              let%lwt user_db = User_store.connect did in
              let%lwt {is_public; _} = User_store.get_blob_usage user_db cid in
              match%lwt User_store.open_blob user_db cid with
              | Some blob ->
                  let content_disposition =
                    if download then
                      "attachment; filename=\"" ^ Cid.to_string cid ^ "\""
                    else "inline"
                  in
                  Util.Http.send_contents blob.contents
                    ~what:(User_store.describe_blob user_db cid)
                    ~headers:
                      [ ("Content-Type", Blob_store.content_type blob.mimetype)
                      ; ("Content-Disposition", content_disposition)
                      ; ("X-Content-Type-Options", "nosniff")
                        (* allow-same-origin only lets videos load with the
                           session cookie. scripts are still blocked *)
                      ; ( "Content-Security-Policy"
                        , "default-src 'none'; img-src 'self'; media-src \
                           'self'; style-src 'unsafe-inline'; sandbox \
                           allow-same-origin" )
                      ; ( "Cache-Control"
                        , if is_public then "private, max-age=31536000"
                          else "no-store" ) ]
              | None ->
                  Dream.respond ~status:`Not_Found "Blob not found"
            with e ->
              Dream.respond ~status:`Internal_Server_Error
                ("Error: " ^ Printexc.to_string e) )
          | Error _ ->
              Dream.respond ~status:`Bad_Request "Invalid CID" ) )

let post_handler =
  Xrpc.handler (fun ctx ->
      match%lwt Session.is_admin_authenticated ctx.req with
      | false ->
          Dream.redirect ctx.req "/admin/login"
      | true -> (
          let csrf_token = Dream.csrf_token ctx.req in
          let render_page ?error ?success () =
            let cursor =
              Dream.query ctx.req "cursor" |> Option.value ~default:""
            in
            let limit = 50 in
            let%lwt blobs, next_cursor = list_all_blobs ~limit ~cursor ctx.db in
            Util.Html.render_page ~title:"Admin / Blobs"
              (module Frontend.AdminBlobsPage)
              ~props:{blobs; csrf_token; cursor; next_cursor; error; success}
          in
          match%lwt Dream.form ctx.req with
          | `Ok fields -> (
              let action = List.assoc_opt "action" fields in
              let did =
                List.assoc_opt "did" fields |> Option.value ~default:""
              in
              let cid_str =
                List.assoc_opt "cid" fields |> Option.value ~default:""
              in
              match action with
              | Some "delete_blob" -> (
                match Cid.of_string cid_str with
                | Ok cid -> (
                  try%lwt
                    let%lwt user_db = User_store.connect did in
                    let%lwt () = User_store.delete_blob user_db cid in
                    render_page ~success:"Blob deleted successfully." ()
                  with e ->
                    render_page
                      ~error:("Failed to delete blob: " ^ Printexc.to_string e)
                      () )
                | Error _ ->
                    render_page ~error:"Invalid blob CID." () )
              | _ ->
                  render_page ~error:"Invalid action." () )
          | _ ->
              render_page ~error:"Invalid form submission." () ) )
