(* prints the code generated for lexicons that have every combination of required
   and nullable, for test_generated.ml to compile and run *)
open Hermes_cli

let fields =
  {|"required": ["id", "cid", "data"],
    "nullable": ["cid", "data", "swap"],
    "properties": {
      "id": {"type": "string"},
      "cid": {"type": "string"},
      "data": {"type": "bytes"},
      "swap": {"type": "string"},
      "note": {"type": "string"},
      "sig": {"type": "bytes"}|}

let object_ = Printf.sprintf {|{"type": "object", %s}}|} fields

let object_with extra =
  Printf.sprintf {|{"type": "object", %s, %s}}|} fields extra

let doc id defs =
  let json =
    Printf.sprintf {|{"lexicon": 1, "id": "%s", "defs": {%s}}|} id
      (String.concat ", "
         (List.map (fun (name, def) -> Printf.sprintf "%S: %s" name def) defs) )
  in
  match Parser.parse_string json with Ok doc -> doc | Error e -> failwith e

let body = Printf.sprintf {|{"encoding": "application/json", "schema": %s}|}

let single =
  doc "com.example.single"
    [ ( "main"
      , Printf.sprintf {|{"type": "procedure", "input": %s, "output": %s}|}
          (body object_) (body object_) )
    ; ("plain", object_)
    ; ("tree", object_with {|"child": {"type": "ref", "ref": "#branch"}|})
    ; ("branch", object_with {|"parent": {"type": "ref", "ref": "#tree"}|}) ]

let record =
  doc "com.example.record"
    [ ( "main"
      , Printf.sprintf {|{"type": "record", "key": "tid", "record": %s}|}
          object_ ) ]

(* two files that refer to each other, one of them through a union, which makes
   the generator write the converters out rather than derive them *)
let cycle =
  [ doc "com.example.first"
      [ ("plain", object_)
      ; ( "node"
        , object_with
            {|"child":
                {"type": "union", "refs": ["com.example.second#leaf"]}|}
        ) ]
  ; doc "com.example.second"
      [ ( "leaf"
        , object_with
            {|"child": {"type": "ref", "ref": "com.example.first#node"}|} ) ] ]

let () =
  print_string
    ( match Sys.argv.(1) with
    | "single" ->
        Codegen.gen_lexicon_module single
    | "record" ->
        Codegen.gen_lexicon_module record
    | "merged" ->
        Codegen.gen_merged_lexicon_module cycle
    | "shared" ->
        Codegen.gen_shared_module cycle
    | arg ->
        failwith arg )
