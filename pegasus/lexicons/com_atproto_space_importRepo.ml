(* generated from com.atproto.space.importRepo *)

(** Import the authenticated account's space repo from a STAR file, for account migration. If the account is the space's authority, the space must first be imported with importSpaceMeta. Requires auth, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.importRepo"

  type params = unit
  let params_to_yojson () = `Assoc []

  type output = unit
  let output_of_yojson _ = Ok ()

  let call
      ?input
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let open Lwt.Syntax in
    let* _ = Hermes.procedure_bytes client nsid (params_to_yojson params) input ~content_type:"application/vnd.dasl.star" in
    Lwt.return ()
end

