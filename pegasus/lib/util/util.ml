module Connection = Connection
module Constants = Constants
module Syntax = Syntax
module Space_uri = Space_uri
module Rapper = Rapper_
module Types = Types
module Sqlite = Sqlite_
module Time = Time
module Closable = Closable
module Contents = Contents
module Http = Http_
module Html = Html
module Mime_sniff = Mime_sniff
module Keyed_lock = Keyed_lock
module Turns = Turns
module Read_ahead = Read_ahead
module S3_client = S3_client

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

(* for work that keeps the processor busy. has to be called after every small part of it,
   and lets everything else go on if that hasn't happened for a few milliseconds *)
let make_pauses () : unit -> unit Lwt.t =
  let paused_at = ref (Unix.gettimeofday ()) in
  fun () ->
    (* the clock can also be set back *)
    if Float.abs (Unix.gettimeofday () -. !paused_at) < 0.005 then
      Lwt.return_unit
    else
      let%lwt () = Lwt.pause () in
      paused_at := Unix.gettimeofday () ;
      Lwt.return_unit

(* splits [items] into lists of up to [max_length], which end once their sizes add up to
   [max_size] *)
let in_batches ~max_length ~max_size ~size items : 'a list Lwt_seq.t =
  let rec take batch length total items () =
    if length >= max_length || total >= max_size then
      Lwt.return (Lwt_seq.Cons (List.rev batch, take [] 0 0 items))
    else
      match%lwt items () with
      | Lwt_seq.Cons (item, rest) ->
          take (item :: batch) (length + 1) (total + size item) rest ()
      | Nil when length = 0 ->
          Lwt.return Lwt_seq.Nil
      | Nil ->
          Lwt.return (Lwt_seq.Cons (List.rev batch, Lwt_seq.empty))
  in
  take [] 0 0 items

(* how many bytes can still be written to the disk that [path] is on, or max_int if it
   doesn't say *)
external free_space : string -> int = "pegasus_free_space"

(* doesn't touch a file that exists. closing a database that's in use would drop the
   locks that sqlite has on it *)
let mkfile_p path ~perm =
  if not (Sys.file_exists path) then (
    Core_unix.mkdir_p (Filename.dirname path) ~perm:0o755 ;
    Core_unix.openfile ~mode:[O_CREAT; O_WRONLY] ~perm path |> Core_unix.close )

(* spaces, and characters that can't be seen. they can come along when something is
   copied from a web page *)
let is_invisible char =
  match Uchar.to_int char with
  | 0xad | 0x61c | 0x1680 | 0x180e | 0x3000 | 0xfeff ->
      true
  | code ->
      code <= 0x20
      || (code >= 0x7f && code <= 0xa0)
      || (code >= 0x2000 && code <= 0x200f)
      || (code >= 0x2028 && code <= 0x202f)
      || (code >= 0x205f && code <= 0x206f)

(* the characters of [s] and where they start; none if it isn't valid utf-8 *)
let utf_8_chars s =
  let rec go acc i =
    if i >= String.length s then Some (List.rev acc)
    else
      let decoded = String.get_utf_8_uchar s i in
      if Uchar.utf_decode_is_valid decoded then
        go
          ((i, Uchar.utf_decode_uchar decoded) :: acc)
          (i + Uchar.utf_decode_length decoded)
      else None
  in
  go [] 0

(* like String.trim, but for all of those *)
let trim s =
  match utf_8_chars s with
  | None ->
      String.trim s
  | Some chars -> (
      let visible =
        List.filter (fun (_, char) -> not (is_invisible char)) chars
      in
      match visible with
      | [] ->
          ""
      | (first, _) :: _ ->
          let last, char = List.nth visible (List.length visible - 1) in
          String.sub s first (last + Uchar.utf_8_byte_length char - first) )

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

(* the address a request came from. some proxies include the port, like in
   "1.2.3.4:567" or "[2600::1]:567" *)
let request_ip req =
  let without_port s =
    match String.rindex_opt s ':' with Some i -> String.sub s 0 i | None -> s
  in
  let parse s =
    let s = String.trim s in
    let ip =
      match String.index_opt s ']' with
      | Some i when s.[0] = '[' ->
          Ipaddr.of_string (String.sub s 1 (i - 1))
      | _ -> (
        match Ipaddr.of_string s with
        | Ok ip ->
            Ok ip
        | Error _ ->
            Ipaddr.V4.of_string (without_port s)
            |> Result.map (fun ip -> Ipaddr.V4 ip) )
    in
    match ip with
    | Ok (V6 v6) ->
        (* ipv4 addresses can be written as ipv6 *)
        let v4 = Ipaddr.v4_of_v6 v6 in
        Some (Option.fold v4 ~none:(Ipaddr.V6 v6) ~some:(fun ip -> Ipaddr.V4 ip))
    | Ok ip ->
        Some ip
    | Error _ ->
        None
  in
  let is_proxy ip =
    List.exists (fun range -> Ipaddr.Prefix.mem ip range) Env.trusted_proxies
  in
  (* every proxy adds the address it got the request from at the end *)
  let rec first_sender ip = function
    | previous :: rest when is_proxy ip -> (
      match parse previous with Some ip -> first_sender ip rest | None -> ip )
    | _ ->
        ip
  in
  let forwarded =
    Dream.headers req "X-Forwarded-For"
    |> List.concat_map (String.split_on_char ',')
    |> List.rev
  in
  (* this always has a port, and no brackets *)
  let client = without_port (Dream.client req) in
  match parse client with
  | Some ip ->
      Ipaddr.to_string (first_sender ip forwarded)
  | None ->
      client

(* what the addresses that one person can use have in common. for ipv6 that's the
   first half, since most connections get at least that many. some get a lot more, up to
   what has the first 48 [bits] in common, but that can also be many people *)
let network_of_ip ?(bits = 64) ip =
  match Ipaddr.V6.of_string ip with
  | Ok ip ->
      Ipaddr.V6.Prefix.make bits ip
      |> Ipaddr.V6.Prefix.prefix |> Ipaddr.V6.Prefix.to_string
  | Error _ ->
      ip

(* what limits for a sender count by *)
let request_network ?bits req = network_of_ip ?bits (request_ip req)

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
