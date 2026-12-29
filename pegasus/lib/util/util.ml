module Constants = Constants
module Syntax = Syntax
module Space_uri = Space_uri
module Rapper = Rapper_
module Types = Types
module Sqlite = Sqlite_
module Time = Time
module Http = Http_
module Html = Html
module Mime_sniff = Mime_sniff
module Keyed_lock = Keyed_lock

(* returns all blob refs in a record. also includes blobs that are malformed, but
   say what they refer to, since imported records can have those *)
let find_blob_refs (record : Mist.Lex.repo_record) : Mist.Blob_ref.t list =
  let get = Mist.Lex.String_map.find_opt in
  let rec visit acc (value : Mist.Lex.value) =
    match value with
    | `BlobRef blob ->
        blob :: acc
    | `LexMap map ->
        let acc =
          match (get "$type" map, get "ref" map) with
          | Some (`String ("blob" as type')), Some (`Link ref) ->
              Mist.Blob_ref.(
                of_json_ref (Typed {type'; ref; mime_type= ""; size= 0L}) )
              :: acc
          | _ ->
              acc
        in
        Mist.Lex.String_map.fold (fun _ value acc -> visit acc value) map acc
    | `LexArray values ->
        Array.fold_left visit acc values
    | _ ->
        acc
  in
  Mist.Lex.String_map.fold (fun _ value acc -> visit acc value) record []
  |> List.sort_uniq (fun (r1 : Mist.Blob_ref.t) r2 -> Cid.compare r1.ref r2.ref)

(* how many bytes can still be written to the disk that [path] is on *)
external free_space : string -> int = "pegasus_free_space"

let mkfile_p path ~perm =
  Core_unix.mkdir_p (Filename.dirname path) ~perm:0o755 ;
  Core_unix.openfile ~mode:[O_CREAT; O_WRONLY] ~perm path |> Core_unix.close

let sig_matches_some_did_key ~did_keys ~signature ~msg =
  List.find_opt
    (fun key ->
      let raw, (module Curve) =
        Kleidos.parse_multikey_str (String.sub key 8 (String.length key - 8))
      in
      let valid =
        Curve.verify ~pubkey:(Curve.normalize_pubkey_to_raw raw) ~signature ~msg
      in
      valid )
    did_keys
  <> None

let request_ip req =
  Dream.header req "X-Forwarded-For"
  |> Option.value ~default:(Dream.client req)
  |> String.split_on_char ',' |> List.hd |> String.split_on_char ':' |> List.hd
  |> String.trim

let str_contains ~affix str =
  let re = Str.regexp_string affix in
  try
    ignore (Str.search_forward re str 0) ;
    true
  with Not_found -> false

(* 128 random bits, in hex *)
let random_token () =
  Mirage_crypto_rng_unix.getrandom 16
  |> String.to_seq
  |> Seq.map (fun c -> Printf.sprintf "%02x" (Char.code c))
  |> List.of_seq |> String.concat ""

let make_code () =
  let () = Mirage_crypto_rng_unix.use_default () in
  let token =
    Multibase.Base32.encode_string ~pad:false
    @@ Mirage_crypto_rng_unix.getrandom 8
  in
  String.sub token 0 5 ^ "-" ^ String.sub token 5 5

let send_email_or_log ~(recipients : Letters.recipient list) ~subject
    ~(body : Letters.body) =
  let log_email () =
    match body with
    | Plain text | Html text | Mixed (text, _, _) ->
        let to_addr =
          List.find_map
            (fun (r : Letters.recipient) ->
              match r with To addr -> Some addr | _ -> None )
            recipients
          |> Option.get
        in
        Log.info (fun log -> log "email to %s: %s" to_addr text)
  in
  match (Env.smtp_config, Env.smtp_sender) with
  | Some config, Some sender -> (
    match Letters.create_email ~from:sender ~recipients ~subject ~body () with
    | Error e ->
        failwith (Printf.sprintf "failed to construct email: %s" e)
    | Ok message -> (
      try%lwt Letters.send ~config ~sender ~recipients ~message
      with e ->
        Log.log_exn e ;
        Lwt.return (log_email ()) ) )
  | _ ->
      Lwt.return (log_email ())

let s3_error_to_string : Aws_s3_lwt.S3.error -> string = function
  | Redirect endpoint ->
      "redirect to " ^ endpoint.host
  | Throttled ->
      "throttled"
  | Unknown (code, msg) ->
      Printf.sprintf "unknown error %d: %s" code msg
  | Failed exn ->
      Printf.sprintf "failed: %s" (Printexc.to_string exn)
  | Forbidden ->
      "forbidden"
  | Not_found ->
      "not found"
