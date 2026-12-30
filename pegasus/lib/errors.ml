exception InvalidRequestError of (string * string)

exception InternalServerError of (string * string)

exception AuthError of (string * string)

exception ForbiddenError of (string * string)

exception NotFoundError of (string * string)

exception PayloadTooLargeError

(* for limits that aren't about how much is sent in a period of time. the client can try
   again after some seconds *)
exception TooManyRequestsError of {message: string; retry_after: int}

exception NotImplementedError of string

(* another server that a request depends on didn't do its part *)
exception UpstreamFailureError of string

exception Redirect of string

(* for /oauth. the error is one of the codes that oauth has for this *)
exception OauthError of ([`Bad_Request | `Bad_Gateway] * string * string)

(* HTTP 400, { error: "..." } — https://datatracker.ietf.org/doc/html/rfc9449#section-8 *)
exception DpopAuthError of string

(* HTTP 401, WWW-Authenticate=DPoP error="..." — https://datatracker.ietf.org/doc/html/rfc9449#section-9 *)
exception DpopResourceError of string

let is_xrpc_error = function
  | InvalidRequestError _
  | InternalServerError _
  | AuthError _
  | ForbiddenError _
  | NotFoundError _
  | PayloadTooLargeError
  | TooManyRequestsError _
  | NotImplementedError _
  | UpstreamFailureError _
  | OauthError _ ->
      true
  | _ ->
      false

let invalid_request ?(name = "InvalidRequest") msg =
  raise (InvalidRequestError (name, msg))

let internal_error ?(name = "InternalServerError")
    ?(msg = "internal server error") () =
  raise (InternalServerError (name, msg))

let auth_required ?(name = "AuthRequired") msg = raise (AuthError (name, msg))

let forbidden ?(name = "Forbidden") msg = raise (ForbiddenError (name, msg))

let not_found ?(name = "NotFound") msg = raise (NotFoundError (name, msg))

let too_many_requests ~retry_after message =
  raise (TooManyRequestsError {message; retry_after})

let not_implemented msg = raise (NotImplementedError msg)

let upstream_failure msg = raise (UpstreamFailureError msg)

let oauth ?(status = `Bad_Request) error description =
  raise (OauthError (status, error, description))

let dpop_auth error = raise (DpopAuthError error)

let dpop_resource error = raise (DpopResourceError error)

let printer = function
  | InvalidRequestError (error, message) ->
      Some (Printf.sprintf "Invalid request (%s): %s" error message)
  | InternalServerError (error, message) ->
      Some (Printf.sprintf "Internal server error (%s): %s" error message)
  | AuthError (error, message) ->
      Some (Printf.sprintf "Auth error (%s): %s" error message)
  | ForbiddenError (error, message) ->
      Some (Printf.sprintf "Forbidden (%s): %s" error message)
  | NotFoundError (error, message) ->
      Some (Printf.sprintf "Not found (%s): %s" error message)
  | PayloadTooLargeError ->
      Some "Request body too large"
  | TooManyRequestsError {message; _} ->
      Some (Printf.sprintf "Too many requests: %s" message)
  | NotImplementedError message ->
      Some (Printf.sprintf "Not implemented: %s" message)
  | UpstreamFailureError message ->
      Some (Printf.sprintf "Upstream failure: %s" message)
  | OauthError (_, error, description) ->
      Some (Printf.sprintf "OAuth error (%s): %s" error description)
  | DpopAuthError error ->
      Some (Printf.sprintf "DPoP auth error (%s)" error)
  | DpopResourceError error ->
      Some (Printf.sprintf "DPoP resource error (%s)" error)
  | _ ->
      None

let exn_to_response exn =
  let format_response ?headers error msg status =
    Dream.json ~status ?headers
    @@ Yojson.Safe.to_string
    @@ `Assoc [("error", `String error); ("message", `String msg)]
  in
  match exn with
  | InvalidRequestError (error, message) ->
      Log.debug (fun log -> log "invalid request: %s - %s" error message) ;
      format_response error message `Bad_Request
  | InternalServerError (error, message) ->
      Log.debug (fun log -> log "internal server error: %s - %s" error message) ;
      format_response error message `Internal_Server_Error
  | AuthError (error, message) ->
      Log.debug (fun log -> log "auth error: %s - %s" error message) ;
      format_response error message `Unauthorized
  | ForbiddenError (error, message) ->
      Log.debug (fun log -> log "forbidden error: %s - %s" error message) ;
      format_response error message `Forbidden
  | NotFoundError (error, message) ->
      Log.debug (fun log -> log "not found error: %s - %s" error message) ;
      format_response error message `Not_Found
  | PayloadTooLargeError ->
      Log.debug (fun log -> log "request body too large") ;
      format_response "PayloadTooLarge" "request entity too large"
        `Payload_Too_Large
  | TooManyRequestsError {message; retry_after} ->
      Log.debug (fun log -> log "too many requests: %s" message) ;
      format_response "RateLimitExceeded" message `Too_Many_Requests
        ~headers:[("Retry-After", string_of_int retry_after)]
  | NotImplementedError message ->
      Log.debug (fun log -> log "not implemented: %s" message) ;
      format_response "MethodNotImplemented" message `Not_Implemented
  | UpstreamFailureError message ->
      Log.debug (fun log -> log "upstream failure: %s" message) ;
      format_response "UpstreamFailure" message `Bad_Gateway
  | OauthError (status, error, description) ->
      Log.debug (fun log -> log "oauth error: %s - %s" error description) ;
      Dream.json
        ~status:(status :> Dream.status)
        ~headers:[("Cache-Control", "no-store")]
      @@ Yojson.Safe.to_string
      @@ `Assoc
           [ ("error", `String error)
           ; ("error_description", `String description)
           ; ("message", `String description) ]
  | DpopAuthError e ->
      Log.debug (fun log -> log "dpop auth error") ;
      Dream.json ~status:`Bad_Request
        ~headers:[("Access-Control-Expose-Headers", "DPoP-Nonce")]
        (Format.sprintf {|{ "error": "%s" }|} e)
  | DpopResourceError e ->
      Log.debug (fun log -> log "dpop resource error") ;
      Dream.json ~status:`Unauthorized
        ~headers:
          [ ("WWW-Authenticate", Format.sprintf {|DPoP error="%s"|} e)
          ; ("Access-Control-Expose-Headers", "DPoP-Nonce, WWW-Authenticate") ]
        (Format.sprintf {|{ "error": "%s" }|} e)
  | e ->
      Log.warn (fun log ->
          log "unexpected internal error: %s" (Printexc.to_string e) ) ;
      format_response "InternalServerError" "Internal server error"
        `Internal_Server_Error

let log_exn = Log.log_exn
