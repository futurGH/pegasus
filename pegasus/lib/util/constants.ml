let data_dir =
  Core.Filename.to_absolute_exn Env.data_dir ~relative_to:(Core_unix.getcwd ())

let pegasus_db_filepath = Filename.concat data_dir "pegasus.db"

let pegasus_db_location = "sqlite3://" ^ pegasus_db_filepath |> Uri.of_string

(* called from several threads, which Str can't be used in *)
let filename_of_did = String.map (function ':' -> '_' | c -> c)

let user_db_filepath did =
  let dirname = Filename.concat data_dir "store" in
  let filename = filename_of_did did in
  Filename.concat dirname filename ^ ".db"

let user_db_location did = "sqlite3://" ^ user_db_filepath did |> Uri.of_string

let user_blobs_location did =
  filename_of_did did |> Filename.concat (Filename.concat data_dir "blobs")
