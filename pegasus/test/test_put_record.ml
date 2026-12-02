open Alcotest
open Pegasus
module PutRecord = Api.Repo.PutRecord

let collection = "place.stream.chat.profile"

let rkey = "self"

let value_of json = Repository.Lex.repo_record_of_yojson json |> Result.get_ok

let color red =
  value_of
    (`Assoc
       [ ("$type", `String collection)
       ; ( "color"
         , `Assoc [("red", `Int red); ("green", `Int 146); ("blue", `Int 60)] )
       ] )

let cid_of value =
  Repository.Lex.to_cbor_block
    (`LexMap (Repository.record_with_type collection value))
  |> fst

let commit_a = Cid.create Dcbor (Dag_cbor.encode_yojson (`String "commit a"))

let commit_b = Cid.create Dcbor (Dag_cbor.encode_yojson (`String "commit b"))

let describe : PutRecord.plan -> string = function
  | Unchanged cid ->
      "unchanged " ^ Cid.to_string cid
  | Write (Create _) ->
      "create"
  | Write (Update {swap_record; _}) ->
      "update, swap " ^ Option.fold ~none:"none" ~some:Cid.to_string swap_record
  | Write _ ->
      "something else"

let plan ?swap_record ?swap_commit ?(current_commit = Some commit_a) ~existing
    value =
  PutRecord.plan ~collection ~rkey ~value ~existing ~swap_record ~swap_commit
    ~current_commit
  |> describe

let test_creates_when_missing () =
  check string "nothing there yet" "create" (plan ~existing:None (color 251))

let test_replaces_without_swap () =
  check string "a different record is replaced, not rejected"
    "update, swap none"
    (plan ~existing:(Some (cid_of (color 1))) (color 251))

let test_unchanged_is_a_no_op () =
  let value = color 251 in
  check string "re-saving the same record writes nothing"
    ("unchanged " ^ Cid.to_string (cid_of value))
    (plan ~existing:(Some (cid_of value)) value)

let test_unchanged_without_type () =
  (* $type defaults to the collection, so it's the same record either way *)
  let typed = color 251 in
  let untyped =
    value_of
      (`Assoc
         [ ( "color"
           , `Assoc [("red", `Int 251); ("green", `Int 146); ("blue", `Int 60)]
           ) ] )
  in
  check string "untyped write of a typed record is still a no-op"
    ("unchanged " ^ Cid.to_string (cid_of typed))
    (plan ~existing:(Some (cid_of typed)) untyped)

let test_matching_swaps_still_no_op () =
  let value = color 251 in
  let cid = cid_of value in
  check string "swapRecord and swapCommit that match"
    ("unchanged " ^ Cid.to_string cid)
    (plan ~existing:(Some cid) ~swap_record:cid ~swap_commit:commit_a value)

let test_stale_swap_record_is_written () =
  (* apply_writes rejects it with InvalidSwap *)
  let value = color 251 in
  let stale = cid_of (color 1) in
  check string "a stale swapRecord isn't swallowed by the no-op"
    ("update, swap " ^ Cid.to_string stale)
    (plan ~existing:(Some (cid_of value)) ~swap_record:stale value)

let test_stale_swap_commit_is_written () =
  let value = color 251 in
  check string "a stale swapCommit isn't swallowed by the no-op"
    "update, swap none"
    (plan ~existing:(Some (cid_of value)) ~swap_commit:commit_b value)

let test_swap_record_without_record () =
  let swap = cid_of (color 1) in
  check string "swapRecord on a missing record goes to apply_writes"
    ("update, swap " ^ Cid.to_string swap)
    (plan ~existing:None ~swap_record:swap (color 251))

let () =
  run "put record"
    [ ( "plan"
      , [ test_case "creates when missing" `Quick test_creates_when_missing
        ; test_case "replaces without swapRecord" `Quick
            test_replaces_without_swap
        ; test_case "unchanged record is a no-op" `Quick
            test_unchanged_is_a_no_op
        ; test_case "$type defaults before comparing" `Quick
            test_unchanged_without_type
        ; test_case "matching swaps are still a no-op" `Quick
            test_matching_swaps_still_no_op
        ; test_case "stale swapRecord is written" `Quick
            test_stale_swap_record_is_written
        ; test_case "stale swapCommit is written" `Quick
            test_stale_swap_commit_is_written
        ; test_case "swapRecord without a record" `Quick
            test_swap_record_without_record ] ) ]
