(* reads json that comes from somewhere else: a request, or another server *)

(* how many levels of arrays and objects there can be in what's sent here. records
   can have 256, the same as in the reference implementation, and are at most three
   levels down in a request *)
let max_depth = 256 + 3

(* the same for what other servers send, and for data that already exists *)
let max_existing_depth = 5000

exception Too_deep of int

let () =
  Printexc.register_printer (function
    | Too_deep max ->
        Some (Printf.sprintf "nested more than %d levels deep" max)
    | _ ->
        None )

(* goes through the text without parsing it. [Yojson] also accepts comments, so what's
   in there doesn't count either *)
let is_deeper_than max s =
  let length = String.length s in
  let rec value i depth =
    if i >= length then false
    else
      match String.unsafe_get s i with
      | '[' | '{' ->
          depth >= max || value (i + 1) (depth + 1)
      | ']' | '}' ->
          value (i + 1) (depth - 1)
      | '"' ->
          string (i + 1) depth
      | '/' when i + 1 < length -> (
        match String.unsafe_get s (i + 1) with
        | '/' ->
            line_comment (i + 2) depth
        | '*' ->
            comment (i + 2) depth
        | _ ->
            value (i + 1) depth )
      | _ ->
          value (i + 1) depth
  and string i depth =
    if i >= length then false
    else
      match String.unsafe_get s i with
      | '"' ->
          value (i + 1) depth
      | '\\' ->
          string (i + 2) depth
      | _ ->
          string (i + 1) depth
  and line_comment i depth =
    if i >= length then false
    else if String.unsafe_get s i = '\n' then value (i + 1) depth
    else line_comment (i + 1) depth
  and comment i depth =
    if i + 1 >= length then false
    else if String.unsafe_get s i = '*' && String.unsafe_get s (i + 1) = '/'
    then value (i + 2) depth
    else comment (i + 1) depth
  in
  value 0 0

(* raises [Too_deep], or what [Yojson] raises *)
let of_string ?(max_depth = max_depth) s : Yojson.Safe.t =
  if is_deeper_than max_depth s then raise (Too_deep max_depth) ;
  Yojson.Safe.from_string s

let of_existing_string s = of_string ~max_depth:max_existing_depth s
