(* structured fields for http: https://www.rfc-editor.org/rfc/rfc9651

   only dictionaries can be parsed at the top level, since those are the only
   ones that http message signatures use *)

module String_map = Map.Make (String)

exception Parse_error of string

type bare_item =
  | Integer of int
  | Decimal of int  (** in thousandths, which is as precise as they get *)
  | String of string
  | Token of string
  | Bytes of string
  | Boolean of bool
  | Date of int
  | Display_string of string

(* in the order they first appeared in, without duplicates *)
type params = (string * bare_item) list

type item = bare_item * params

type inner_list = item list * params

type member = Item of item | Inner_list of inner_list

type dictionary = (string * member) list

let fail msg = raise (Parse_error msg)

let max_integer = 999_999_999_999_999

(* far more than any signature needs. these are parsed before anyone has been
   authenticated, so there has to be a limit *)
let max_length = 8192

(* given the newest first, the last value for each key wins but goes where the
   first one was *)
let in_order newest_first =
  let oldest_first = List.rev newest_first in
  let last_values =
    List.fold_left
      (fun values (key, value) -> String_map.add key value values)
      String_map.empty oldest_first
  in
  let _, ordered =
    List.fold_left
      (fun (remaining, ordered) (key, _) ->
        match String_map.find_opt key remaining with
        | Some value ->
            (String_map.remove key remaining, (key, value) :: ordered)
        | None ->
            (remaining, ordered) )
      (last_values, []) oldest_first
  in
  List.rev ordered

module Parser = struct
  type t = {input: string; mutable pos: int}

  let peek t =
    if t.pos < String.length t.input then Some t.input.[t.pos] else None

  let advance t = t.pos <- t.pos + 1

  let next t =
    match peek t with
    | Some c ->
        advance t ; c
    | None ->
        fail "unexpected end of input"

  let expect t c = if next t <> c then fail (Printf.sprintf "expected %C" c)

  let rec skip_while t f =
    match peek t with Some c when f c -> advance t ; skip_while t f | _ -> ()

  let skip_spaces t = skip_while t (Char.equal ' ')

  let skip_whitespace t = skip_while t (fun c -> c = ' ' || c = '\t')

  let take_while t f =
    let start = t.pos in
    skip_while t f ;
    String.sub t.input start (t.pos - start)

  let is_digit = function '0' .. '9' -> true | _ -> false

  let key t =
    match peek t with
    | Some ('a' .. 'z' | '*') ->
        take_while t (function
          | 'a' .. 'z' | '0' .. '9' | '_' | '-' | '.' | '*' ->
              true
          | _ ->
              false )
    | _ ->
        fail "invalid key"

  let number t =
    let sign = if peek t = Some '-' then (advance t ; -1) else 1 in
    let whole = take_while t is_digit in
    if whole = "" then fail "expected a digit" ;
    if peek t = Some '.' then (
      advance t ;
      let fraction = take_while t is_digit in
      if String.length whole > 12 then fail "decimal too long" ;
      if fraction = "" || String.length fraction > 3 then
        fail "decimals must have one to three fractional digits" ;
      let thousandths =
        fraction ^ String.make (3 - String.length fraction) '0'
      in
      Decimal (sign * int_of_string ("0u" ^ whole ^ thousandths)) )
    else if String.length whole > 15 then fail "integer too long"
    else Integer (sign * int_of_string ("0u" ^ whole))

  let string t =
    expect t '"' ;
    let buf = Buffer.create 64 in
    let rec loop () =
      match next t with
      | '"' ->
          Buffer.contents buf
      | '\\' -> (
        match next t with
        | ('"' | '\\') as c ->
            Buffer.add_char buf c ; loop ()
        | _ ->
            fail "invalid escape in string" )
      | ' ' .. '~' as c ->
          Buffer.add_char buf c ; loop ()
      | _ ->
          fail "invalid character in string"
    in
    loop ()

  let display_string t =
    expect t '%' ;
    expect t '"' ;
    let hex () =
      match next t with
      | '0' .. '9' as c ->
          Char.code c - Char.code '0'
      | 'a' .. 'f' as c ->
          Char.code c - Char.code 'a' + 10
      | _ ->
          fail "invalid escape in display string"
    in
    let buf = Buffer.create 64 in
    let rec loop () =
      match next t with
      | '"' ->
          let s = Buffer.contents buf in
          if String.is_valid_utf_8 s then s
          else fail "display string isn't valid utf-8"
      | '%' ->
          let high = hex () in
          Buffer.add_char buf (Char.chr ((high * 16) + hex ())) ;
          loop ()
      | ' ' .. '~' as c ->
          Buffer.add_char buf c ; loop ()
      | _ ->
          fail "invalid character in display string"
    in
    loop ()

  let token t =
    take_while t (function
      | 'a' .. 'z'
      | 'A' .. 'Z'
      | '0' .. '9'
      | ':'
      | '/'
      | '!'
      | '#'
      | '$'
      | '%'
      | '&'
      | '\''
      | '*'
      | '+'
      | '-'
      | '.'
      | '^'
      | '_'
      | '`'
      | '|'
      | '~' ->
          true
      | _ ->
          false )

  let bytes t =
    expect t ':' ;
    let encoded = take_while t (fun c -> c <> ':') in
    expect t ':' ;
    match Base64.decode ~pad:(String.contains encoded '=') encoded with
    (* base64 never has a single character left over *)
    | Ok decoded when String.length encoded mod 4 <> 1 ->
        decoded
    | _ ->
        fail "invalid base64"

  let bare_item t =
    match peek t with
    | Some ('-' | '0' .. '9') ->
        number t
    | Some '"' ->
        String (string t)
    | Some ('a' .. 'z' | 'A' .. 'Z' | '*') ->
        Token (token t)
    | Some ':' ->
        Bytes (bytes t)
    | Some '?' -> (
        advance t ;
        match next t with
        | '1' ->
            Boolean true
        | '0' ->
            Boolean false
        | _ ->
            fail "invalid boolean" )
    | Some '@' -> (
        advance t ;
        match number t with
        | Integer seconds ->
            Date seconds
        | _ ->
            fail "dates must be integers" )
    | Some '%' ->
        Display_string (display_string t)
    | _ ->
        fail "invalid item"

  let params t : params =
    let rec loop acc =
      if peek t <> Some ';' then in_order acc
      else (
        advance t ;
        skip_spaces t ;
        let key = key t in
        let value =
          if peek t = Some '=' then (advance t ; bare_item t) else Boolean true
        in
        loop ((key, value) :: acc) )
    in
    loop []

  let item t : item =
    let value = bare_item t in
    (value, params t)

  let inner_list t : inner_list =
    expect t '(' ;
    let rec loop acc =
      skip_spaces t ;
      if peek t = Some ')' then (advance t ; List.rev acc)
      else
        let item = item t in
        match peek t with
        | Some (' ' | ')') ->
            loop (item :: acc)
        | _ ->
            fail "expected a space or closing parenthesis"
    in
    let items = loop [] in
    (items, params t)

  let member t =
    match peek t with
    | Some '(' ->
        Inner_list (inner_list t)
    | _ ->
        Item (item t)

  let dictionary t : dictionary =
    let rec loop acc =
      let key = key t in
      let value =
        if peek t = Some '=' then (advance t ; member t)
        else Item (Boolean true, params t)
      in
      let acc = (key, value) :: acc in
      skip_whitespace t ;
      if peek t = None then in_order acc
      else (
        expect t ',' ;
        skip_whitespace t ;
        (* a trailing comma isn't allowed, so there has to be another key *)
        loop acc )
    in
    skip_spaces t ;
    if peek t = None then [] else loop []
end

let parse_dictionary input : (dictionary, string) result =
  if String.length input > max_length then
    Error (Printf.sprintf "longer than %d bytes" max_length)
  else
    match Parser.dictionary {input; pos= 0} with
    | dictionary ->
        Ok dictionary
    | exception Parse_error msg ->
        Error msg

(* these raise invalid_arg if a string isn't ascii or a number is out of range.
   keys and tokens are written as they are, so they have to be valid already *)

let serialize_bare_item = function
  | Integer n ->
      if abs n > max_integer then invalid_arg "integer out of range" ;
      string_of_int n
  | Decimal thousandths ->
      if abs thousandths > max_integer then invalid_arg "decimal out of range" ;
      let fraction = Printf.sprintf "%03d" (abs thousandths mod 1000) in
      let digits =
        if fraction.[2] <> '0' then 3 else if fraction.[1] <> '0' then 2 else 1
      in
      Printf.sprintf "%s%d.%s"
        (if thousandths < 0 then "-" else "")
        (abs thousandths / 1000)
        (String.sub fraction 0 digits)
  | String s ->
      let buf = Buffer.create (String.length s + 2) in
      Buffer.add_char buf '"' ;
      String.iter
        (function
          | ('"' | '\\') as c ->
              Buffer.add_char buf '\\' ; Buffer.add_char buf c
          | ' ' .. '~' as c ->
              Buffer.add_char buf c
          | _ ->
              invalid_arg "strings must be printable ascii" )
        s ;
      Buffer.add_char buf '"' ;
      Buffer.contents buf
  | Token s ->
      s
  | Bytes s ->
      ":" ^ Base64.encode_string s ^ ":"
  | Boolean b ->
      if b then "?1" else "?0"
  | Date seconds ->
      if abs seconds > max_integer then invalid_arg "date out of range" ;
      "@" ^ string_of_int seconds
  | Display_string s ->
      let buf = Buffer.create (String.length s + 3) in
      Buffer.add_string buf "%\"" ;
      String.iter
        (function
          | ('%' | '"' | '\000' .. '\031' | '\127' .. '\255') as c ->
              Buffer.add_string buf (Printf.sprintf "%%%02x" (Char.code c))
          | c ->
              Buffer.add_char buf c )
        s ;
      Buffer.add_char buf '"' ;
      Buffer.contents buf

let serialize_params (params : params) =
  List.map
    (function
      | key, Boolean true ->
          ";" ^ key
      | key, value ->
          ";" ^ key ^ "=" ^ serialize_bare_item value )
    params
  |> String.concat ""

let serialize_item ((value, params) : item) =
  serialize_bare_item value ^ serialize_params params

let serialize_inner_list ((items, params) : inner_list) =
  "("
  ^ String.concat " " (List.map serialize_item items)
  ^ ")" ^ serialize_params params

let serialize_dictionary (dictionary : dictionary) =
  List.map
    (function
      | key, Item (Boolean true, params) ->
          key ^ serialize_params params
      | key, Item item ->
          key ^ "=" ^ serialize_item item
      | key, Inner_list list ->
          key ^ "=" ^ serialize_inner_list list )
    dictionary
  |> String.concat ", "
