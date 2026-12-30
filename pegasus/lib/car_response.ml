(* sends a CAR file, however large it is and however long its client takes. it's read a
   part at a time, and sent in smaller pieces. while the client is slow, the part that's
   being sent can be dropped from the memory, and is read again once it goes on *)

(* what's kept for a client that doesn't read is about twice this *)
let piece_size = ref (64 * 1024)

type 'position t =
  { read: 'position Repository.place -> 'position Repository.part Lwt.t
  ; place: 'position Repository.place option ref  (** none at the end *)
  ; part: 'position Repository.part option ref
        (** the one that starts at [place], or none if it has to be read, again or for the
            first time *)
  ; mutable sent: int  (** how much of that part *)
  ; mutable size: int  (** of that part, if some of it was sent *)
  ; kept: Util.Read_ahead.t }

let keep t =
  let size_of_place = Option.fold ~none:0 ~some:Repository.size_of_place in
  Util.Read_ahead.keep t.kept
    ( match !(t.part) with
    | Some part ->
        part.size + size_of_place part.after
    | None ->
        size_of_place !(t.place) )

let create ({start; read} : 'position Repository.car) =
  let place = ref (Some start) and part = ref None in
  let drop () =
    part := None ;
    Option.iter (fun (place : _ Repository.place) -> place.next <- None) !place
  in
  let t =
    {read; place; part; sent= 0; size= 0; kept= Util.Read_ahead.create ~drop}
  in
  keep t ; t

(* has to be called at the end, however it ends *)
let forget t =
  t.part := None ;
  t.place := None ;
  keep t

(* [length] bytes of all [chunks] together, from [start] on *)
let sub chunks start length : string =
  let result = Bytes.create length in
  let copy chunk_start chunk =
    let chunk_end = chunk_start + Bytes.length chunk in
    let first = max start chunk_start in
    let size = min (start + length) chunk_end - first in
    if size > 0 then
      Bytes.blit chunk (first - chunk_start) result (first - start) size ;
    chunk_end
  in
  let _ = List.fold_left copy 0 chunks in
  Bytes.unsafe_to_string result

let rec next_piece t : string option Lwt.t =
  match (!(t.part), !(t.place)) with
  | Some {chunks; size; after}, _ ->
      let length = min !piece_size (size - t.sent) in
      let piece = sub chunks t.sent length in
      t.size <- size ;
      t.sent <- t.sent + length ;
      if t.sent = size then (
        t.place := after ;
        t.part := None ;
        t.sent <- 0 ) ;
      keep t ;
      Lwt.return_some piece
  | None, Some place ->
      let%lwt part = t.read place in
      if t.sent > 0 && part.size <> t.size then
        Lwt.fail Repository.Commit_replaced
      else (
        (* it can be empty at the end of a damaged repo *)
        if part.size > 0 then t.part := Some part else t.place := part.after ;
        next_piece t )
  | None, None ->
      Lwt.return_none

(* another repo can take the place of the one of an account at any time, and an unfinished
   response can't go on with that. but it's no problem before anything was sent *)
let max_attempts = 3

(* a client can ask again later. it's the name that atproto has for this status *)
let unavailable () =
  Dream.json ~status:`Service_Unavailable
    {|{"error":"NotEnoughResources","message":"the repo is being replaced, try again later"}|}

(* [load] is for reading the repo of [did], and has to return a function that's called at
   the end, also if something fails. [prepare] returns the CAR file. a response that has
   started is cut off if the repo can't be read anymore *)
let respond ~did ~load prepare : Dream.response Lwt.t =
  let rec start attempt =
    let%lwt repo, close = load did in
    let kept = ref None in
    match%lwt
      let%lwt car = prepare repo in
      let t = create car in
      kept := Some t ;
      let%lwt first = next_piece t in
      Lwt.return (t, first)
    with
    | t, first ->
        Lwt.return_some (t, first, close)
    | exception exn -> (
        Option.iter forget !kept ;
        let%lwt () = close () in
        match exn with
        | Repository.Commit_replaced when attempt < max_attempts ->
            Log.info (fun log ->
                log "the repo of %s was replaced, reading the new one" did ) ;
            start (attempt + 1)
        | Repository.Commit_replaced ->
            Log.info (fun log ->
                log
                  "the repo of %s was replaced %d times while it was asked for"
                  did max_attempts ) ;
            Lwt.return_none
        | _ ->
            Lwt.reraise exn )
  in
  let rec send t stream = function
    | Some piece ->
        let%lwt () = Dream.write stream piece in
        let%lwt next = next_piece t in
        send t stream next
    | None ->
        Lwt.return_unit
  in
  let send_all (t, first, close) stream =
    let%lwt () =
      Lwt.finalize
        (fun () ->
          try%lwt send t stream first
          with
          | ( Repository.Commit_replaced
            | Errors.InvalidRequestError ("RepoNotFound", _) ) as exn
          ->
            Log.info (fun log ->
                log "stopped sending the repo of %s: %s" did
                  (Printexc.to_string exn) ) ;
            Lwt.fail Util.Http.Incomplete_response )
        (fun () -> forget t ; close ())
    in
    Dream.close stream
  in
  match%lwt start 1 with
  | Some started ->
      Util.Http.stream
        ~headers:[("Content-Type", "application/vnd.ipld.car")]
        (send_all started)
  | None ->
      unavailable ()
