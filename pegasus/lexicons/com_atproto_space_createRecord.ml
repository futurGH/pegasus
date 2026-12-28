(* generated from com.atproto.space.createRecord *)

(** Create a single new record in a space repo. Requires auth, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.createRecord"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      space: string;
      repo: string;
      collection: string;
      rkey: string option [@default None];
      validate: bool option [@default None];
      record: Yojson.Safe.t;
    }
  [@@deriving yojson {strict= false}]

  type output =
  {
    uri: string;
    cid: string;
    validation_status: string option [@key "validationStatus"] [@default None];
  }
[@@deriving yojson {strict= false}]

  let call
      ~space
      ~repo
      ~collection
      ?rkey
      ?validate
      ~record
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space; repo; collection; rkey; validate; record} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

