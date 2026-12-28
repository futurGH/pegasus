(* generated from app.bsky.graph.muteActor *)

(** Creates a mute relationship for the specified account. If a mute already exists for the account, it is updated in place: the stored scope is replaced with the scope in this request. Mutes are private in Bluesky. Requires auth. *)
module Main = struct
  let nsid = "app.bsky.graph.muteActor"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      actor: string;
      only_reposts: bool option [@key "onlyReposts"] [@default None];
      only_quoteposts: bool option [@key "onlyQuoteposts"] [@default None];
    }
  [@@deriving yojson {strict= false}]

  type output = unit
  let output_of_yojson _ = Ok ()

  let call
      ~actor
      ?only_reposts
      ?only_quoteposts
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({actor; only_reposts; only_quoteposts} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

