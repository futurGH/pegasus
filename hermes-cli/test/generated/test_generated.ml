(* runs the code that hermes-cli generates, see gen.ml *)

module type Generated = sig
  type t

  val of_yojson : Yojson.Safe.t -> (t, string) result

  val to_yojson : t -> Yojson.Safe.t
end

(* every module has the same fields, and some have a child too *)
let generated : (string * (module Generated)) list =
  [ ( "object"
    , ( module struct
        type t = Single.plain

        let of_yojson = Single.plain_of_yojson

        let to_yojson = Single.plain_to_yojson
      end ) )
  ; ( "input"
    , ( module struct
        type t = Single.Main.input

        let of_yojson = Single.Main.input_of_yojson

        let to_yojson = Single.Main.input_to_yojson
      end ) )
  ; ( "output"
    , ( module struct
        type t = Single.Main.output

        let of_yojson = Single.Main.output_of_yojson

        let to_yojson = Single.Main.output_to_yojson
      end ) )
  ; ( "recursive object"
    , ( module struct
        type t = Single.tree

        let of_yojson = Single.tree_of_yojson

        let to_yojson = Single.tree_to_yojson
      end ) )
  ; ( "record"
    , ( module struct
        type t = Record.main

        let of_yojson = Record.main_of_yojson

        let to_yojson = Record.main_to_yojson
      end ) )
  ; ( "merged object"
    , ( module struct
        type t = Merged.plain

        let of_yojson = Merged.plain_of_yojson

        let to_yojson = Merged.plain_to_yojson
      end ) )
  ; ( "merged cycle"
    , ( module struct
        type t = Merged.node

        let of_yojson = Merged.node_of_yojson

        let to_yojson = Merged.node_to_yojson
      end ) )
  ; ( "shared object"
    , ( module struct
        type t = Shared.plain

        let of_yojson = Shared.plain_of_yojson

        let to_yojson = Shared.plain_to_yojson
      end ) )
  ; ( "shared cycle"
    , ( module struct
        type t = Shared.node

        let of_yojson = Shared.node_of_yojson

        let to_yojson = Shared.node_to_yojson
      end ) ) ]

let all_fields =
  [ ("id", {|"a"|})
  ; ("cid", {|"b"|})
  ; ("data", {|{"$bytes":"AQI"}|})
  ; ("swap", {|"c"|})
  ; ("note", {|"d"|})
  ; ("sig", {|{"$bytes":"Aw"}|}) ]

let required = ["id"; "cid"; "data"]

let required_nullable = ["cid"; "data"]

let json fields =
  Yojson.Safe.from_string
    ( "{"
    ^ String.concat ","
        (List.map (fun (k, v) -> Printf.sprintf "%S:%s" k v) fields)
    ^ "}" )

let set name value fields =
  List.map (fun (k, v) -> (k, if k = name then value else v)) fields

let test_converters (module G : Generated) () =
  let reads what ~as_ fields =
    Alcotest.(check (result string string))
      what
      (Ok (Yojson.Safe.to_string (json as_)))
      (Result.map
         (fun t -> Yojson.Safe.to_string (G.to_yojson t))
         (G.of_yojson (json fields)) )
  in
  let fails what fields =
    Alcotest.(check bool)
      what true
      (Result.is_error (G.of_yojson (json fields)))
  in
  reads "every field" ~as_:all_fields all_fields ;
  let minimal =
    List.filter (fun (name, _) -> List.mem name required) all_fields
  in
  reads "only required fields" ~as_:minimal minimal ;
  (* these have to be written as null, not left out *)
  let nulls =
    List.fold_left (fun f name -> set name "null" f) minimal required_nullable
  in
  reads "null in required fields" ~as_:nulls nulls ;
  List.iter
    (fun name ->
      let fields = set name "null" all_fields in
      reads ("null " ^ name) ~as_:fields fields ;
      fails ("invalid " ^ name) (set name "1" all_fields) )
    required_nullable ;
  List.iter
    (fun name -> fails ("missing " ^ name) (List.remove_assoc name all_fields))
    required ;
  fails "null id" (set "id" "null" all_fields) ;
  (* these have to be left out, since null isn't valid in most of them *)
  List.iter
    (fun name ->
      let without = List.remove_assoc name all_fields in
      reads ("without " ^ name) ~as_:without without ;
      reads ("optional null " ^ name) ~as_:without (set name "null" all_fields) )
    ["swap"; "note"; "sig"]

(* the same inside of a child, with the $type that a union adds *)
let test_nested () =
  let child =
    {|{"$type":"com.example.second#leaf","id":"a","cid":null,"data":null}|}
  in
  let node =
    json [("id", {|"a"|}); ("cid", "null"); ("data", "null"); ("child", child)]
  in
  let check name of_yojson to_yojson =
    Alcotest.(check (result string string))
      name
      (Ok (Yojson.Safe.to_string node))
      (Result.map
         (fun t -> Yojson.Safe.to_string (to_yojson t))
         (of_yojson node) )
  in
  check "merged" Merged.node_of_yojson Merged.node_to_yojson ;
  check "shared" Shared.node_of_yojson Shared.node_to_yojson

let () =
  Alcotest.run "Generated"
    [ ( "nullable"
      , List.map (fun (name, g) -> (name, `Quick, test_converters g)) generated
        @ [("nested", `Quick, test_nested)] ) ]
