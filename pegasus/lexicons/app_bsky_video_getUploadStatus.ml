(* generated from app.bsky.video.getUploadStatus *)

(** Get the authoritative status of the upload phase. Terminal states remain readable. completedJobId and jobStatus are present only for completed sessions; failureReason is present only for failed sessions. *)
module Main = struct
  let nsid = "app.bsky.video.getUploadStatus"

  type params =
  {
    job_id: string [@key "jobId"];
  }
[@@xrpc_query]

  type output =
  {
    job_id: string [@key "jobId"];
    part_size_bytes: int [@key "partSizeBytes"];
    part_count: int [@key "partCount"];
    received_parts: int list [@key "receivedParts"];
    expires_at: string [@key "expiresAt"];
    state: string;
    completed_job_id: string option [@key "completedJobId"] [@default None];
    job_status: App_bsky_video_defs.job_status option [@key "jobStatus"] [@default None];
    failure_reason: string option [@key "failureReason"] [@default None];
  }
[@@deriving yojson {strict= false}]

  let call
      ~job_id
      (client : Hermes.client) : output Lwt.t =
    let params : params = {job_id} in
    Hermes.query client nsid (params_to_yojson params) output_of_yojson
end

