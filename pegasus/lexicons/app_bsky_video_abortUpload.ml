(* generated from app.bsky.video.abortUpload *)

(** Abort an upload only while it is created, releasing its quota reservation immediately. Terminal sessions are unchanged and return their terminal outcome. A finishing session returns UploadNotReady. *)
module Main = struct
  let nsid = "app.bsky.video.abortUpload"

  type params = unit
  let params_to_yojson () = `Assoc []

  type input =
    {
      job_id: string [@key "jobId"];
    }
  [@@deriving yojson {strict= false}]

  type output =
  {
    state: string;
    completed_job_id: string option [@key "completedJobId"] [@default None];
    failure_reason: string option [@key "failureReason"] [@default None];
  }
[@@deriving yojson {strict= false}]

  let call
      ~job_id
      (client : Hermes.client) : output Lwt.t =
    let params = () in
    let input = Some ({job_id} |> input_to_yojson) in
    Hermes.procedure client nsid (params_to_yojson params) input output_of_yojson
end

