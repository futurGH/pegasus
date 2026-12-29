(* what the endpoints that write records share *)

open Common

type value = {record: Mist.Lex.repo_record; validation_status: string option}

(* the server keeps these in sync with the configuration of a space. apps trust them,
   so not even the space's authority can write them itself *)
let check_collection collection =
  check_collection collection ;
  if List.mem collection Space.Policy.published_collections then
    Errors.invalid_request
      ( "only this server writes " ^ collection
      ^ " records, from the settings of a space" )

let prepare_value ~budget ~collection ~rkey ~validate json : value Lwt.t =
  let record =
    match Space.Record.parse ~collection json with
    | Ok record ->
        record
    | Error e ->
        Errors.invalid_request ("invalid record: " ^ e)
  in
  let%lwt validation_status =
    match validate with
    | Some true -> (
      match%lwt
        Record_validator.validate_record_at ~budget ~rkey:(Some rkey)
          ~nsid:collection
          ~record:(Mist.Lex.repo_record_to_yojson record)
      with
      | Ok () ->
          Lwt.return_some "valid"
      | Error e ->
          Errors.invalid_request ("record validation failed: " ^ e) )
    | Some false ->
        Lwt.return_none
    | None ->
        Lwt.return_some "unknown"
  in
  Lwt.return {record; validation_status}

let record_uri ~did ~collection ~rkey space =
  Space_uri.record_to_string {space; author= did; collection; rkey}

(* the cid of the only record that was written *)
let only_cid : Store.commit option -> string = function
  | Some {cids= [Some cid]; _} ->
      Cid.to_string cid
  | _ ->
      failwith "expected a single record to be written"
