let default_src = Logs.Src.create "pegasus"

let debug ?(src = default_src) = Logs.debug ~src

let err ?(src = default_src) = Logs.err ~src

let warn ?(src = default_src) = Logs.warn ~src

let info ?(src = default_src) = Logs.info ~src

(* something that others wrote, or could have. it stays on one line, and isn't longer than
   a log or an answer should have *)
let short text =
  if String.length text <= 300 then String.escaped text
  else String.escaped (String.sub text 0 300) ^ "..."

let log_exn exn = err (fun log -> log "%s" (Printexc.to_string exn))
