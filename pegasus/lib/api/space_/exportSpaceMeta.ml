open Lexicons.Com.Atproto.Space.ExportSpaceMeta.Main
module Spool = Space.Spool
module File = Util.Temp_file

(* everything that another server needs to take a space over, apart from what's in the
   repos. it's written to a file first, since it has to be from a single moment, and
   nothing else can use the account's database until that's over *)
let handler =
  Common.handler ~allow_deactivated:true (fun ctx ->
      let {space} : params = Xrpc.parse_query ctx.req params_of_yojson in
      let space = Common.parse_space space in
      let did = Common.assert_authority ctx space ReadOwnRepo in
      let%lwt store = User_store.connect did in
      let spool = Spool.create did ~for_app:(Auth.is_oauth ctx.auth) in
      let file = spool.file in
      let headers = [("Content-Type", Space.Meta_archive.content_type)] in
      let write () =
        Space.Store.read store (fun conn ->
            let%lwt archive = Space.Meta_archive.write conn space in
            Util.Contents.gather archive |> Lwt_seq.iter_s (File.write file) )
      in
      match%lwt write () with
      | exception exn ->
          let%lwt () = Spool.close spool in
          Lwt.reraise exn
      | () when file.size <= Util.Contents.chunk_size ->
          let%lwt chunks = Lwt_seq.to_list (File.read file) in
          let%lwt () = Spool.close spool in
          Dream.respond ~headers
            (Bytes.unsafe_to_string (Bytes.concat Bytes.empty chunks))
      | () ->
          (* whoever gets only a part of it can also tell because the end is missing *)
          let send response =
            File.read file
            |> Lwt_seq.iter_s (fun chunk ->
                Lwt_unix.with_timeout !Space.Archive.max_stall (fun () ->
                    let%lwt () =
                      Dream.write response (Bytes.unsafe_to_string chunk)
                    in
                    Dream.flush response ) )
          in
          Util.Http.stream ~headers (fun response ->
              Lwt.finalize
                (fun () ->
                  try%lwt send response
                  with Lwt_unix.Timeout ->
                    Lwt.fail Util.Http.Incomplete_response )
                (fun () -> Spool.close spool) ) )
