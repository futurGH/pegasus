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
