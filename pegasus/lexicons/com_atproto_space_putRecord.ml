(* generated from com.atproto.space.putRecord *)

(** Write a record in a space repo, creating or updating it as needed. Requires auth, implemented by PDS. *)
module Main = struct
  let nsid = "com.atproto.space.putRecord"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      space: string;
      repo: string;
      collection: string;
      rkey: string;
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
      ~rkey
      ?validate
      ~record
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({space; repo; collection; rkey; validate; record} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

