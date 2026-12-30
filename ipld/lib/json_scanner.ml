(* checks an object that comes from somewhere else, and is only passed on. it doesn't have
   to be in the memory as a whole, or be parsed, which takes many times its size *)

type property =
  { name: string
  ; is_required: bool
  ; starts_with: string  (** what its value can start with, if it isn't empty *)
  }

type state =
  | Start
  | First_key  (** or the end of the object *)
  | Key
  | Colon
  | First_value  (** or the end of the array *)
  | Value
  | After_value
  | String
  | Escape
  | Unicode of int  (** how many digits are left *)
  | Literal of string  (** what's left of it *)
  (* parts of a number, by what came last *)
  | Minus
  | Zero
  | Digits
  | Point
  | Fraction
  | Exponent
  | Exponent_sign
  | Exponent_digits
  | End

type t =
  { max_depth: int
  ; properties: property list  (** of the object itself, not of what's in it *)
  ; mutable missing: string list
  ; mutable state: state
  ; mutable is_key: bool  (** whether the string is the name of a property *)
  ; name: Buffer.t  (** the start of it, if it's one of the object itself *)
  ; mutable depth: int
  ; is_object: Bytes.t  (** 'y' for each level that's an object, not an array *)
  }

exception Invalid of string

let () =
  Printexc.register_printer (function
    | Invalid reason ->
        Some ("invalid json: " ^ reason)
    | _ ->
        None )

let invalid reason = raise (Invalid reason)

let create ?(max_depth = Json_input.max_existing_depth) properties =
  { max_depth
  ; properties
  ; missing=
      List.filter_map
        (fun {name; is_required; _} -> if is_required then Some name else None)
        properties
  ; state= Start
  ; is_key= false
  ; name= Buffer.create 16
  ; depth= 0
  ; is_object= Bytes.make max_depth 'n' }

let max_name_length = 64

(* [c] is the first character of a value *)
let check_property t c =
  let name = Buffer.contents t.name in
  match List.find_opt (fun (p : property) -> p.name = name) t.properties with
  | Some {starts_with; _}
    when starts_with <> "" && not (String.contains starts_with c) ->
      invalid (Printf.sprintf "%S is something else than expected" name)
  | Some _ ->
      t.missing <- List.filter (( <> ) name) t.missing
  | None ->
      ()

let is_in_object t = t.depth > 0 && Bytes.get t.is_object (t.depth - 1) = 'y'

let open_ t ~is_object =
  if t.depth >= t.max_depth then invalid "it has too many levels" ;
  Bytes.set t.is_object t.depth (if is_object then 'y' else 'n') ;
  t.depth <- t.depth + 1 ;
  t.state <- (if is_object then First_key else First_value)

let close t =
  t.depth <- t.depth - 1 ;
  if t.depth > 0 then t.state <- After_value
  else (
    ( match t.missing with
    | [] ->
        ()
    | name :: _ ->
        invalid (Printf.sprintf "%S is missing" name) ) ;
    t.state <- End )

let start_string t ~is_key =
  t.is_key <- is_key ;
  if is_key then Buffer.clear t.name ;
  t.state <- String

let start_value t c =
  if t.depth = 1 && is_in_object t then check_property t c ;
  match c with
  | '{' ->
      open_ t ~is_object:true
  | '[' ->
      open_ t ~is_object:false
  | '"' ->
      start_string t ~is_key:false
  | '-' ->
      t.state <- Minus
  | '0' ->
      t.state <- Zero
  | '1' .. '9' ->
      t.state <- Digits
  | 't' ->
      t.state <- Literal "rue"
  | 'f' ->
      t.state <- Literal "alse"
  | 'n' ->
      t.state <- Literal "ull"
  | c ->
      invalid (Printf.sprintf "expected a value instead of %C" c)

(* where a string that goes on at [i] has something else than ordinary characters *)
let rec skip_text s i =
  if i >= String.length s then i
  else
    match String.unsafe_get s i with
    | '"' | '\\' | '\000' .. '\031' ->
        i
    | _ ->
        skip_text s (i + 1)

(* checks the next part of it. raises [Invalid] *)
let scan t s =
  let rec go i =
    if i < String.length s then
      match (t.state, String.unsafe_get s i) with
      | String, _ ->
          let stop = skip_text s i in
          ( if t.is_key && t.depth = 1 then
              let room = max_name_length - Buffer.length t.name in
              Buffer.add_substring t.name s i (Int.min room (stop - i)) ) ;
          if stop < String.length s then (
            ( match String.unsafe_get s stop with
            | '"' ->
                t.state <- (if t.is_key then Colon else After_value)
            | '\\' ->
                (* names with these can't be the ones that are looked for *)
                if t.is_key then Buffer.add_char t.name '\\' ;
                t.state <- Escape
            | _ ->
                invalid "a control character in a string" ) ;
            go (stop + 1) )
      | Escape, ('"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't') ->
          t.state <- String ;
          go (i + 1)
      | Escape, 'u' ->
          t.state <- Unicode 4 ;
          go (i + 1)
      | Unicode left, ('0' .. '9' | 'a' .. 'f' | 'A' .. 'F') ->
          t.state <- (if left = 1 then String else Unicode (left - 1)) ;
          go (i + 1)
      | Literal left, c when c = left.[0] ->
          t.state <-
            ( if String.length left = 1 then After_value
              else Literal (String.sub left 1 (String.length left - 1)) ) ;
          go (i + 1)
      | (Digits | Zero), '.' ->
          t.state <- Point ;
          go (i + 1)
      | (Digits | Zero | Fraction), ('e' | 'E') ->
          t.state <- Exponent ;
          go (i + 1)
      | Exponent, ('+' | '-') ->
          t.state <- Exponent_sign ;
          go (i + 1)
      | Minus, '0' ->
          t.state <- Zero ;
          go (i + 1)
      | (Minus | Digits), '0' .. '9' ->
          t.state <- Digits ;
          go (i + 1)
      | (Point | Fraction), '0' .. '9' ->
          t.state <- Fraction ;
          go (i + 1)
      | (Exponent | Exponent_sign | Exponent_digits), '0' .. '9' ->
          t.state <- Exponent_digits ;
          go (i + 1)
      | (Zero | Digits | Fraction | Exponent_digits), _ ->
          t.state <- After_value ;
          go i
      | ( ( Start
          | First_key
          | Key
          | Colon
          | First_value
          | Value
          | After_value
          | End )
        , (' ' | '\t' | '\n' | '\r') ) ->
          go (i + 1)
      | Start, '{' ->
          open_ t ~is_object:true ;
          go (i + 1)
      | First_key, '}' | First_value, ']' ->
          close t ;
          go (i + 1)
      | (First_key | Key), '"' ->
          start_string t ~is_key:true ;
          go (i + 1)
      | Colon, ':' ->
          t.state <- Value ;
          go (i + 1)
      | (First_value | Value), c ->
          start_value t c ;
          go (i + 1)
      | After_value, ',' ->
          t.state <- (if is_in_object t then Key else Value) ;
          go (i + 1)
      | After_value, '}' when is_in_object t ->
          close t ;
          go (i + 1)
      | After_value, ']' when not (is_in_object t) ->
          close t ;
          go (i + 1)
      | End, _ ->
          invalid "there's something after the end"
      | _, c ->
          invalid (Printf.sprintf "%C is in the wrong place" c)
  in
  go 0

(* has to be called at the end. raises [Invalid] if something is missing *)
let finish t = if t.state <> End then invalid "the end is missing"
