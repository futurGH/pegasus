(* generated from com.atproto.space.importSpaceMeta *)

(** Import a space's state from an archive produced by exportSpaceMeta, for account migration. Must be called before importing the authority's space repo with importRepo. Requires auth as the space authority, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.importSpaceMeta"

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

