(* generated from app.bsky.video.finishUpload *)

(** Finish an upload. This call is idempotent and safe to retry. On deduplication completedJobId may differ from the input jobId; poll getJobStatus with completedJobId. Probe-based validation failures surface later as JOB_STATE_FAILED from getJobStatus, not as errors from this call. *)
module Main = struct
  let nsid = "app.bsky.video.finishUpload"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      job_id: string [@key "jobId"];
    }
  [@@deriving yojson {strict= false}]

  type output =
  {
    completed_job_id: string [@key "completedJobId"];
    job_status: App_bsky_video_defs.job_status [@key "jobStatus"];
  }
[@@deriving yojson {strict= false}]

  let call
      ~job_id
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({job_id} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

