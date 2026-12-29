let unwrap m =
  match%lwt m with Ok x -> Lwt.return x | Error e -> raise (Caqti_error.Exn e)

(* unwraps an Lwt result, raising an exception if there's an error *)
let ( let$! ) m f =
  match%lwt m with Ok x -> f x | Error e -> raise (Caqti_error.Exn e)

(* unwraps an Lwt result, raising an exception if there's an error *)
let ( >$! ) m f =
  match%lwt m with
  | Ok x ->
      Lwt.return (f x)
  | Error e ->
      raise (Caqti_error.Exn e)

let compile_re s = Re.Pcre.re s |> Re.compile

(* any characters can follow the method, but the last can't be a separator *)
let did_re = compile_re {|^did:[a-z]+:[a-zA-Z0-9._:%-]*[a-zA-Z0-9._-]$|}

let is_did s = String.length s <= 2048 && Re.execp did_re s

let is_plc_did =
  let re = compile_re {|^did:plc:[a-z2-7]{24}$|} in
  Re.execp re

(* only for testing can it have a port, and it can never have a path *)
let is_web_did =
  let re = compile_re {|^did:web:(?:[^:%]+|localhost(?:%3A[0-9]+)?)$|} in
  fun s -> is_did s && Re.execp re s

(* the did of a service in someone's did document, and the service's id there *)
let parse_service_ref =
  let fragment_re =
    compile_re {|^(?:[a-zA-Z0-9._~!$&'()*+,;=:@/?-]|%[0-9a-fA-F]{2})+$|}
  in
  fun s ->
    match String.split_on_char '#' s with
    | [did; id]
      when (is_plc_did did || is_web_did did)
           && String.length id <= 512
           && Re.execp fragment_re id ->
        Some (did, id)
    | _ ->
        None

let nsid_label_re =
  compile_re {|^[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$|}

let nsid_name_re = compile_re {|^[a-zA-Z][a-zA-Z0-9]{0,62}$|}

let is_letter = function 'a' .. 'z' | 'A' .. 'Z' -> true | _ -> false

(* the authority's labels follow domain name rules, except that the first one
   can't start with a digit *)
let is_nsid s =
  String.length s <= 317
  &&
  match List.rev (String.split_on_char '.' s) with
  | name :: (_ :: _ :: _ as authority_rev) ->
      Re.execp nsid_name_re name
      && List.for_all (Re.execp nsid_label_re) authority_rev
      && is_letter s.[0]
  | _ ->
      false

let record_key_re = compile_re {|^[a-zA-Z0-9_~.:-]{1,512}$|}

let is_record_key s = s <> "." && s <> ".." && Re.execp record_key_re s

(* only what comes before the scheme's colon has a syntax that they all share *)
let is_uri =
  let re = compile_re {|^[a-zA-Z][a-zA-Z0-9+.-]*:(?://)?[!-.0-~][!-~]*$|} in
  fun s -> String.length s <= 8192 && Re.execp re s

(* where an app publishes something about itself, like its client id. this is also what
   goes into the log if that can't be reached *)
let is_public_url s =
  String.length s <= 2048
  && is_uri s
  &&
  let uri = Uri.of_string s in
  match (Uri.scheme uri, Uri.host uri) with
  | _, (None | Some "") ->
      false
  | Some "https", Some _ ->
      true
  | Some "http", Some _ ->
      Env.disable_ssrf_protection
  | _ ->
      false

let at_uri_regexp =
  Re.Pcre.re
    {|^at:\/\/([a-zA-Z0-9._:%-]+)(?:\/([a-zA-Z0-9-.]+)(?:\/([a-zA-Z0-9._~:@!$&%')(*+,;=-]+))?)?(?:#(\/[a-zA-Z0-9._~:@!$&%')(*+,;=\-[\]\/\\]*))?$|}
  |> Re.compile

type at_uri =
  {repo: string; collection: string; rkey: string; fragment: string option}

let parse_at_uri uri =
  match Re.exec_opt at_uri_regexp uri with
  | None ->
      None
  | Some m -> (
    try
      Some
        { repo= Re.Group.get m 1
        ; collection= Re.Group.get m 2
        ; rkey= Re.Group.get m 3
        ; fragment= Re.Group.get_opt m 4 }
    with _ -> None )

let make_at_uri ~repo ~collection ~rkey ~fragment =
  Printf.sprintf "at://%s/%s/%s%s" repo collection rkey
    (Option.value ~default:"" fragment)

let nsid_authority nsid =
  match String.rindex_opt nsid '.' with
  | None ->
      nsid
  | Some idx ->
      String.sub nsid 0 idx

(* the domain that controls an nsid *)
let nsid_domain nsid =
  nsid_authority nsid |> String.split_on_char '.' |> List.rev
  |> String.concat "."

(* prepare text written by someone we don't know to be shown next to our own.
   control characters, characters that change the direction of the text around
   them, invisible characters and marks stacked high enough to cover other lines
   are removed; none if nothing is left *)
let display_text ~max_length text =
  let is_space code =
    code = 0x20
    || (code >= 0x09 && code <= 0x0d)
    || code = 0x85 || code = 0xa0 || code = 0x1680
    || (code >= 0x2000 && code <= 0x200a)
    || code = 0x2028 || code = 0x2029 || code = 0x202f || code = 0x205f
    || code = 0x3000
  in
  let is_hidden code =
    code < 0x20
    || (code >= 0x7f && code <= 0x9f)
    || code = 0xad || code = 0x34f || code = 0x61c || code = 0x115f
    || code = 0x1160 || code = 0x17b4 || code = 0x17b5
    || (code >= 0x180b && code <= 0x180f)
    || (code >= 0x200b && code <= 0x200f)
    || (code >= 0x202a && code <= 0x202e)
    || (code >= 0x2060 && code <= 0x206f)
    || code = 0x2800 || code = 0x3164 || code = 0xfeff || code = 0xffa0
    || (code >= 0xfe00 && code <= 0xfe0f)
    || (code >= 0xfff0 && code <= 0xfffb)
    || (code >= 0x13430 && code <= 0x1343f)
    || (code >= 0x1bca0 && code <= 0x1bca3)
    || (code >= 0x1d173 && code <= 0x1d17a)
    || (code >= 0xe0000 && code <= 0xe0fff)
  in
  (* syllables can have many of these *)
  let is_tibetan_mark code =
    (code >= 0xf71 && code <= 0xf84 && code <> 0xf7f)
    || (code >= 0xf8d && code <= 0xfbc)
  in
  (* drawn above or below the character before them *)
  let is_mark code =
    (code >= 0x300 && code <= 0x36f)
    || (code >= 0x483 && code <= 0x489)
    || (code >= 0x591 && code <= 0x5c7)
    || (code >= 0x610 && code <= 0x61a)
    || (code >= 0x64b && code <= 0x65f)
    || code = 0x670
    || (code >= 0x6d6 && code <= 0x6ed)
    || code = 0xe31
    || (code >= 0xe34 && code <= 0xe3a)
    || (code >= 0xe47 && code <= 0xe4e)
    || code = 0xeb1
    || (code >= 0xeb4 && code <= 0xebc)
    || (code >= 0xec8 && code <= 0xece)
    || (code >= 0x730 && code <= 0x74a)
    || (code >= 0x8ca && code <= 0x8ff)
    || (code >= 0x1ab0 && code <= 0x1aff)
    || (code >= 0x1cd0 && code <= 0x1cf9)
    || (code >= 0x1dc0 && code <= 0x1dff)
    || (code >= 0x20d0 && code <= 0x20ff)
    || (code >= 0x2de0 && code <= 0x2dff)
    || (code >= 0x302a && code <= 0x302f)
    || code = 0x3099 || code = 0x309a
    || (code >= 0xa66f && code <= 0xa67d)
    || code = 0xa69e || code = 0xa69f
    || (code >= 0xa8e0 && code <= 0xa8f1)
    || (code >= 0xfe20 && code <= 0xfe2f)
    || (code >= 0x1e000 && code <= 0x1e02a)
    || is_tibetan_mark code
  in
  let buffer = Buffer.create (String.length text) in
  let rec add ~marks ~length ~space i =
    if i < String.length text then
      let decoded = String.get_utf_8_uchar text i in
      let char = Uchar.utf_decode_uchar decoded in
      let next = i + Uchar.utf_decode_length decoded in
      let code = Uchar.to_int char in
      if is_space code then add ~marks:0 ~length ~space:(length > 0) next
      else if
        is_hidden code
        || (is_mark code && marks >= if is_tibetan_mark code then 6 else 3)
      then add ~marks ~length ~space next
      else if length >= max_length then Buffer.add_string buffer "…"
      else (
        if space then Buffer.add_char buffer ' ' ;
        Buffer.add_utf_8_uchar buffer char ;
        add
          ~marks:(if is_mark code then marks + 1 else 0)
          ~length:(length + if space then 2 else 1)
          ~space:false next )
  in
  add ~marks:0 ~length:0 ~space:false 0 ;
  match Buffer.contents buffer with "" -> None | text -> Some text
