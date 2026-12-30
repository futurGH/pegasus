(* where a blob's file is *)
type storage =
  | Local
  | S3  (** at its public path, where a cdn can serve it from *)
  | S3_private of string
      (** at a key that can't be guessed, because a cdn could be serving the whole
          bucket *)

(* the values of a blob's storage and s3_key columns *)
let storage_to_row = function
  | Local ->
      ("local", None)
  | S3 ->
      ("s3", None)
  | S3_private key ->
      ("s3", Some key)

let storage_of_row = function
  (* versions from before s3_key don't clear it when they write a row *)
  | "local", _ ->
      Local
  | "s3", None ->
      S3
  | "s3", Some key ->
      S3_private key
  | s, _ ->
      failwith ("unknown storage type: " ^ s)

let storage_to_string storage = fst (storage_to_row storage)

(* blobs uploaded without a type have an empty one *)
let content_type mimetype =
  if String.trim mimetype = "" then "application/octet-stream" else mimetype

let s3_public_key ~did ~cid =
  Printf.sprintf "blobs/%s/%s" did (Cid.to_string cid)

type error =
  | Not_allowed of string
      (** s3 also says this for files that don't exist, if the credentials can't list
          files *)
  | Refused of string  (** nothing will happen to the file anymore *)
  | No_answer of string
      (** it could have happened already, or still happen a while from now *)

let error_to_string = function Not_allowed e | Refused e | No_answer e -> e

(* what we need from s3 *)
type s3 =
  { put:
         key:string
      -> sha256:string
      -> Util.Contents.t
      -> (unit, error) Lwt_result.t
        (** closes the contents *)
  ; get: key:string -> (Util.Contents.t option, error) Lwt_result.t
        (** none if there's no such file *)
  ; size: key:string -> (int option, error) Lwt_result.t
  ; delete: key:string -> (unit, error) Lwt_result.t
        (** fine if there's no such file *)
  ; exists: key:string -> (bool, error) Lwt_result.t
  ; list: prefix:string -> (string list, error) Lwt_result.t
        (** the keys of at most 1000 files *) }

(* User_store.write_file relies on this being much shorter than an hour *)
let s3_transfer_timeout = 600.

(* for everything that doesn't send or get a file *)
let s3_request_timeout = 60.

let connect_s3
    ({credentials_obj= credentials; endpoint_obj= endpoint; bucket; _} :
      Env.s3_config ) : s3 =
  let module S3 = Util.S3_client in
  let check_answer ?missing (answer : (_, S3.error) Lwt_result.t) =
    match%lwt answer with
    | Ok result ->
        Lwt.return_ok result
    | Error e -> (
      match (e, missing) with
      | Not_found, Some result ->
          Lwt.return_ok result
      | Forbidden, _ ->
          Lwt.return_error (Not_allowed (S3.error_to_string e))
      | _ when S3.is_refusal e ->
          Lwt.return_error (Refused (S3.error_to_string e))
      | _ ->
          Lwt.return_error (No_answer (S3.error_to_string e)) )
  in
  let request ?missing timeout f =
    check_answer ?missing (S3.with_timeout timeout f)
  in
  { put=
      (fun ~key ~sha256 contents ->
        S3.put_contents ~credentials ~endpoint ~bucket ~key ~sha256 contents
          ~timeout:s3_transfer_timeout
        |> check_answer )
  ; get=
      (fun ~key ->
        S3.get_contents ~credentials ~endpoint ~bucket ~key
          ~timeout:s3_transfer_timeout ~max_size:Env.blob_upload_limit
          ~temp_dir:Util.Constants.data_dir ()
        |> Lwt_result.map Option.some |> check_answer ~missing:None )
  ; size=
      (fun ~key ->
        S3.get_size ~credentials ~endpoint ~bucket ~key ()
        |> Lwt_result.map Option.some |> check_answer ~missing:None )
  ; delete=
      (fun ~key ->
        request s3_request_timeout ~missing:()
          (S3.delete ~credentials ~endpoint ~bucket ~key) )
  ; exists=
      (fun ~key ->
        request s3_request_timeout ~missing:false (fun () ->
            (* S3.head fails if it doesn't know a file's storage class *)
            let range = S3.{first= Some 0; last= Some 0} in
            match%lwt S3.get ~credentials ~endpoint ~range ~bucket ~key () with
            (* 416 is for empty files *)
            | Ok _ | Error (Unknown (416, _)) ->
                Lwt.return_ok true
            | Error e ->
                Lwt.return_error e ) )
  ; list=
      (fun ~prefix ->
        (* the other requests don't encode keys, so s3 decodes the %3A in did:webs
           with a port *)
        let prefix = Uri.pct_decode prefix in
        request s3_request_timeout
          (S3.list_keys ~credentials ~endpoint ~bucket ~prefix)
        |> Lwt_result.map (List.filter (String.starts_with ~prefix)) ) }

type config =
  { s3: s3 option
        (** files that are already in s3 can be used even if new ones don't go
            there *)
  ; upload_to_s3: bool
  ; cdn_url: string option }

(* replaced by the tests *)
let config =
  ref
    ( match Env.s3_config with
    | Some ({blobs_enabled; cdn_url; _} as s3_config) ->
        { s3= Some (connect_s3 s3_config)
        ; upload_to_s3= blobs_enabled
        ; cdn_url= (if blobs_enabled then cdn_url else None) }
    | None ->
        {s3= None; upload_to_s3= false; cdn_url= None} )

let has_s3 () = Option.is_some !config.s3

let has_cdn () = Option.is_some !config.cdn_url

let uploads_to_s3 () = !config.upload_to_s3

let cdn_redirect_url ~did ~cid : string option =
  Option.map (fun url -> url ^ "/" ^ s3_public_key ~did ~cid) !config.cdn_url

(* private files are also in blobs/, so that credentials which only allow that are
   still enough. the cid is there for list_private *)
let s3_private_prefix ~did ~cid =
  Printf.sprintf "blobs/private/%s/%s/" did (Cid.to_string cid)

let new_private_storage ~did ~cid : storage =
  if !config.upload_to_s3 then
    S3_private (s3_private_prefix ~did ~cid ^ Util.random_token ())
  else Local

let public_storage () : storage = if !config.upload_to_s3 then S3 else Local

let with_s3 f =
  match !config.s3 with
  | Some s3 ->
      f s3
  | None ->
      Lwt.return_error (Not_allowed "S3 isn't configured")

let local_path ~did ~cid =
  Filename.concat (Util.Constants.user_blobs_location did) cid

let temp_prefix = ".blob-"

(* for contents that are on their way to where they belong. ones that stay on this server are
   written to the folder where they'll be, so that they don't have to be copied *)
let with_new_file ~did (f : Util.Temp_file.t -> 'a Lwt.t) : 'a Lwt.t =
  let stays_here = not (uploads_to_s3 ()) in
  let file =
    Util.Temp_file.create ~prefix:temp_prefix ~has_name:stays_here
      ~is_hashed:true
      ( if stays_here then Util.Constants.user_blobs_location did
        else Util.Constants.data_dir )
  in
  Lwt.finalize (fun () -> f file) (fun () -> Util.Temp_file.close file)

let delete_local ~did ~cid : unit =
  let file = local_path ~did ~cid:(Cid.to_string cid) in
  if Sys.file_exists file then Sys.remove file

let catch_local f : ('a, error) Lwt_result.t =
  match%lwt f () with
  | result ->
      Lwt.return_ok result
  | exception exn ->
      Lwt.return_error (Refused (Printexc.to_string exn))

let run_local f = catch_local (Lwt_preemptive.detach f)

(* unfinished ones, from when the server stopped while it was writing them *)
let delete_old_temp_files ~did : (unit, error) Lwt_result.t =
  catch_local (fun () ->
      Util.Temp_file.delete_old_ones ~prefix:temp_prefix
        (Util.Constants.user_blobs_location did) )

(* for a local file, with none if it doesn't exist *)
let if_exists f : ('a option, error) Lwt_result.t =
  match%lwt f () with
  | result ->
      Lwt.return_ok (Some result)
  | exception Unix.Unix_error (ENOENT, _, _) ->
      Lwt.return_ok None
  | exception exn ->
      Lwt.return_error (Refused (Printexc.to_string exn))

(* none if there's no file. it's open and its first part has been read already, so it's
   clear that it can be read *)
let fetch ~did ~cid ~storage : (Util.Contents.t option, error) Lwt_result.t =
  let get_s3 key =
    match%lwt with_s3 (fun s3 -> s3.get ~key) with
    | Ok (Some contents) -> (
      match%lwt
        Lwt_unix.with_timeout s3_transfer_timeout (fun () ->
            Util.Contents.start_reading contents )
      with
      | contents ->
          Lwt.return_ok (Some contents)
      | exception exn ->
          Lwt.return_error (No_answer (Printexc.to_string exn)) )
    | answer ->
        Lwt.return answer
  in
  match storage with
  | Local ->
      if_exists (fun () ->
          let%lwt contents =
            Util.Contents.of_path (local_path ~did ~cid:(Cid.to_string cid))
          in
          Util.Contents.start_reading contents )
  | S3 ->
      get_s3 (s3_public_key ~did ~cid)
  | S3_private key ->
      get_s3 key

(* where the contents of a file come from *)
type source =
  | New_file of Util.Temp_file.t
  | Local_file  (** the one that the same blob has on this server *)

let put ~did ~(cid : Cid.t) ~storage source : (unit, error) Lwt_result.t =
  let path = local_path ~did ~cid:(Cid.to_string cid) in
  let put_s3 key =
    with_s3
    @@ fun s3 ->
    let open Lwt_result.Syntax in
    let* contents =
      match source with
      | New_file file ->
          Lwt.return_ok (Util.Temp_file.contents file)
      | Local_file ->
          catch_local (fun () -> Util.Contents.of_path path)
    in
    s3.put ~key ~sha256:(Bytes.to_string cid.digest.contents) contents
  in
  match (storage, source) with
  | Local, New_file file ->
      catch_local (fun () -> Util.Temp_file.save file path)
  | Local, Local_file ->
      (* it could have been put there by hand a moment ago *)
      catch_local (fun () ->
          let%lwt () = Util.Temp_file.sync path in
          Util.Temp_file.sync (Filename.dirname path) )
  | S3, _ ->
      put_s3 (s3_public_key ~did ~cid)
  | S3_private key, _ ->
      put_s3 key

(* none if there's no file *)
let size ~did ~cid ~storage : (int option, error) Lwt_result.t =
  let s3_size key = with_s3 (fun s3 -> s3.size ~key) in
  match storage with
  | Local ->
      if_exists (fun () ->
          let%lwt {st_size; _} =
            Lwt_unix.stat (local_path ~did ~cid:(Cid.to_string cid))
          in
          Lwt.return st_size )
  | S3 ->
      s3_size (s3_public_key ~did ~cid)
  | S3_private key ->
      s3_size key

(* fine if there's no file *)
let delete ~did ~cid ~storage : (unit, error) Lwt_result.t =
  let delete_s3 key = with_s3 (fun s3 -> s3.delete ~key) in
  match storage with
  | Local ->
      run_local (fun () -> delete_local ~did ~cid)
  | S3 ->
      delete_s3 (s3_public_key ~did ~cid)
  | S3_private key ->
      delete_s3 key

let exists ~did ~cid ~storage : (bool, error) Lwt_result.t =
  let exists_in_s3 key = with_s3 (fun s3 -> s3.exists ~key) in
  match storage with
  | Local ->
      run_local (fun () ->
          Sys.file_exists (local_path ~did ~cid:(Cid.to_string cid)) )
  | S3 ->
      exists_in_s3 (s3_public_key ~did ~cid)
  | S3_private key ->
      exists_in_s3 key

(* all private files of a blob, including ones that nothing knows about *)
let list_private ~did ~cid : (storage list, error) Lwt_result.t =
  let explain e = "couldn't list its files: " ^ e in
  with_s3 (fun s3 -> s3.list ~prefix:(s3_private_prefix ~did ~cid))
  |> Lwt_result.map (List.map (fun key -> S3_private key))
  |> Lwt_result.map_error (function
    | Not_allowed e ->
        Not_allowed (explain e)
    | Refused e ->
        Refused (explain e)
    | No_answer e ->
        No_answer (explain e) )
