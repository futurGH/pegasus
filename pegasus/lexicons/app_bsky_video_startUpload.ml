(* generated from app.bsky.video.startUpload *)

(** Start a multipart video upload. The declared size is exact, while optional media properties are advisory and used only for early failure; the authoritative probe runs asynchronously after upload. *)
module Main = struct
  let nsid = "app.bsky.video.startUpload"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      size_bytes: int [@key "sizeBytes"];
      mime_type: string [@key "mimeType"];
      name: string option [@default None];
      duration_ms: int option [@key "durationMs"] [@default None];
      width: int option [@default None];
      height: int option [@default None];
    }
  [@@deriving yojson {strict= false}]

  type output =
  {
    job_id: string [@key "jobId"];
    part_size_bytes: int [@key "partSizeBytes"];
    part_count: int [@key "partCount"];
    expires_at: string [@key "expiresAt"];
  }
[@@deriving yojson {strict= false}]

  let call
      ~size_bytes
      ~mime_type
      ?name
      ?duration_ms
      ?width
      ?height
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({size_bytes; mime_type; name; duration_ms; width; height} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

