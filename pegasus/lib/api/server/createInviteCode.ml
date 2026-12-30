open Lexicons.Com.Atproto.Server.CreateInviteCode.Main

(* like pds-example-com-abc23-567xy. the hostname has dashes instead of dots, so that
   nobody takes a code for a link *)
let generate_code () =
  let hostname = String.map (function '.' -> '-' | c -> c) Env.hostname in
  String.lowercase_ascii (hostname ^ "-" ^ Util.make_code ())

let create_invite_code ~db ~did ~use_count =
  let remaining = Int.max 1 (Int.min use_count 5) in
  let code = generate_code () in
  let%lwt () = Data_store.create_invite ~code ~did ~remaining db in
  Lwt.return code

let handler =
  Xrpc.handler ~auth:Admin (fun {req; db; _} ->
      let%lwt {use_count; for_account} = Xrpc.parse_body req input_of_yojson in
      let%lwt code =
        create_invite_code ~db
          ~did:(Option.value for_account ~default:"admin")
          ~use_count
      in
      Dream.json @@ Yojson.Safe.to_string @@ output_to_yojson {code} )
