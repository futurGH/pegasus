open Oauth
open Oauth.Types

let post_handler =
  Xrpc.handler ~auth:DPoP (fun ctx ->
      let proof = Auth.get_dpop_proof_exn ctx.auth in
      let%lwt req = Xrpc.parse_body ctx.req par_request_of_yojson in
      let%lwt client =
        try%lwt Client.fetch_client_metadata req.client_id
        with e ->
          let (Unavailable reason | Wrong reason) = Client.error_of_exn e in
          Errors.oauth "invalid_client_metadata"
            ("failed to fetch client metadata: " ^ reason)
      in
      if req.response_type <> "code" then
        Errors.invalid_request "only response_type=code supported"
      else if req.code_challenge_method <> "S256" then
        Errors.invalid_request "only code_challenge_method=S256 supported"
      else if
        not
          (List.exists
             (fun registered ->
               Client.allows_redirect_uri ~registered req.redirect_uri )
             client.redirect_uris )
      then Errors.invalid_request "invalid redirect_uri"
      else
        let%lwt client_auth =
          Client_auth.authenticate ctx.db Nothing ~metadata:client
            ~client_id:req.client_id ~assertion_type:req.client_assertion_type
            ~assertion:req.client_assertion ()
        in
        let request_id =
          "req-"
          ^ Uuidm.to_string (Uuidm.v4_gen (Random.State.make_self_init ()) ())
        in
        let request_uri = Constants.request_uri_prefix ^ request_id in
        let expires_at = Util.Time.now_ms () + Constants.par_request_ttl_ms in
        let request : oauth_request =
          { request_id
          ; client_id= req.client_id
          ; request_data=
              {req with client_assertion_type= None; client_assertion= None}
              |> par_request_to_yojson |> Yojson.Safe.to_string
          ; dpop_jkt= Some proof.jkt
          ; client_auth= Some (Client_auth.to_string client_auth)
          ; expires_at
          ; created_at= Util.Time.now_ms () }
        in
        let%lwt () = Queries.insert_par_request ctx.db request in
        Dream.json ~status:`Created
        @@ Yojson.Safe.to_string
        @@ `Assoc
             [("request_uri", `String request_uri); ("expires_in", `Int 300)] )
