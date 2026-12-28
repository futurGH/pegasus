(* addresses of spaces and of the records in them

   at:space/{authority}/{space type}/{space key}
   at:space/{authority}/{space type}/{space key}/{author}/{collection}/{rkey}

   unlike in public at:// uris, both the authority and the author must be dids *)

type space = {authority: string; space_type: string; skey: string}

type record = {space: space; author: string; collection: string; rkey: string}

type t = Space of space | Record of record

let prefix = "at:space/"

let max_length = 8192

(* space keys have the same syntax as record keys *)
let is_space {authority; space_type; skey} =
  Syntax.is_did authority && Syntax.is_nsid space_type
  && Syntax.is_record_key skey

let is_record {space; author; collection; rkey} =
  is_space space && Syntax.is_did author && Syntax.is_nsid collection
  && Syntax.is_record_key rkey

(* there's only one way to write each address, so equal strings mean equal
   addresses. queries, fragments, and trailing slashes aren't accepted *)
let parse uri =
  if String.length uri > max_length || not (String.starts_with ~prefix uri) then
    None
  else
    let start = String.length prefix in
    match
      String.sub uri start (String.length uri - start)
      |> String.split_on_char '/'
    with
    | [authority; space_type; skey] ->
        let space = {authority; space_type; skey} in
        if is_space space then Some (Space space) else None
    | [authority; space_type; skey; author; collection; rkey] ->
        let record =
          {space= {authority; space_type; skey}; author; collection; rkey}
        in
        if is_record record then Some (Record record) else None
    | _ ->
        None

(* only accepts the address of a space itself, not of a record in one *)
let parse_space uri =
  match parse uri with Some (Space space) -> Some space | _ -> None

let parse_record uri =
  match parse uri with Some (Record record) -> Some record | _ -> None

let space_to_string {authority; space_type; skey} =
  prefix ^ String.concat "/" [authority; space_type; skey]

let record_to_string {space; author; collection; rkey} =
  String.concat "/" [space_to_string space; author; collection; rkey]

let to_string = function
  | Space space ->
      space_to_string space
  | Record record ->
      record_to_string record

let fragment_re = Syntax.compile_re {|^/[a-zA-Z0-9._~:@!$&')(*+,;=%[\]/-]*$|}

(* every percent sign has to start an escape, and what they decode to has to be
   valid text *)
let is_percent_encoded s =
  let is_hex = function
    | '0' .. '9' | 'a' .. 'f' | 'A' .. 'F' ->
        true
    | _ ->
        false
  in
  let well_formed part =
    String.length part >= 2 && is_hex part.[0] && is_hex part.[1]
  in
  List.for_all well_formed (List.tl (String.split_on_char '%' s))
  && String.is_valid_utf_8 (Uri.pct_decode s)

(* a json pointer *)
let is_fragment s = Re.execp fragment_re s && is_percent_encoded s

(* for addresses inside of records, which can have a fragment too *)
let parse_with_fragment parse uri =
  if String.length uri > max_length then None
  else
    match String.index_opt uri '#' with
    | None ->
        parse uri
    | Some i ->
        if is_fragment (String.sub uri (i + 1) (String.length uri - i - 1)) then
          parse (String.sub uri 0 i)
        else None

(* whether this is allowed where a record holds an at-uri *)
let is_valid uri = Option.is_some (parse_with_fragment parse uri)

(* the same for a space-ref, which can't be the address of a record in a space *)
let is_valid_space uri = Option.is_some (parse_with_fragment parse_space uri)
