(* generated from app.bsky.video.uploadPart *)

(** Upload one part. Parts are idempotent and may be retried or re-sent while the session is created. Each expected length is derived from the upload size and part size, and Content-Length must match exactly. ETags are never exposed to clients. *)
module Main = struct
  let nsid = "app.bsky.video.uploadPart"

  type params =
  {
    job_id: string [@key "jobId"];
    part_number: int [@key "partNumber"];
  }
[@@xrpc_query]

  type output =
  {
    part_number: int [@key "partNumber"];
    size_bytes: int [@key "sizeBytes"];
  }
[@@deriving yojson {strict= false}]

  let call
      ~job_id
      ~part_number
      ?input
      (client : Hermes.client) : output Lwt.t =
    let params = {job_id; part_number} in
    Hermes.procedure_blob client nsid (params_to_yojson params) (Bytes.of_string (Option.value input ~default:"")) ~content_type:"application/octet-stream" output_of_yojson
end

