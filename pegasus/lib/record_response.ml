(* responses with records as json.

   records are smaller in the database than they are as json, or as values in the memory.
   so they're kept as they're stored, and turned into json a piece at a time, whenever the
   client has room for more.

   nearly every response is small. it's made at once, from records that were all read
   together. for more than that, only a few responses at a time can have their records in
   the memory, each only a part of them, and only for as long as the client keeps up.
   otherwise they're read again later. this works the same for records of any size, and for
   slow connections *)

(* all of these are in bytes *)

(* how much can be in the memory for every response at any time, both of the records and of
   their json *)
let max_small = 128 * 1024

(* how much is read together for a larger one. a single record can be more. it starts with
   [max_small], and then it's twice as much each time for clients that keep up *)
let max_batch = 1024 * 1024

(* how much json is made at once *)
let max_piece = 64 * 1024

(* these are in seconds *)

(* how long records are kept for a client that doesn't ask for more *)
let max_idle = ref 0.1

(* the same while others are waiting, for each MB that would have to be read again. it's
   never less than for one *)
let max_idle_if_wanted = ref 0.01

(* how long a client that does ask for more can go on while others are waiting *)
let max_turn = ref 0.25

(* and how long that can be spent waiting for the database *)
let max_wait = ref 1.

let turns = Util.Turns.create ~max:8

(* for each address *)
let max_waiting = 100

(* a record, or whatever else has one in it, with the json around it *)
type entry =
  {before: string; record: User_store.Types.block option; after: string}

(* reads the entries for the first of [keys]: as many as fit into [max_size] bytes together,
   and the first [always] of them even if they don't. there's none for a key if what it's
   for is gone.

   it has to call [on_start] once it doesn't have to wait for the database anymore, and
   can't catch what that raises *)
type 'key read =
     on_start:(unit -> unit)
  -> always:int
  -> max_size:int
  -> 'key list
  -> entry option list Lwt.t

type 'key t =
  { read: 'key read
  ; turn: Util.Turns.turn
  ; is_gone: unit -> bool  (** whether the client has left *)
  ; mutable before: string
        (** what comes before all of them, until it's written *)
  ; mutable separator: string  (** what comes before the next one *)
  ; after: string
  ; mutable keys: 'key list  (** of all entries that aren't finished *)
  ; mutable entries: entry option list
        (** for the first of those, if they're in the memory *)
  ; mutable started: (Cid.t * Cbor_json.t) option
        (** the record of the first one, if a part of it was written *)
  ; mutable is_done: bool
  ; mutable batch_size: int  (** how much is read next *)
  ; mutable turn_ends_at: float
  ; mutable idle: unit Lwt.t }

(* the record that a client has got half of isn't there anymore *)
exception Record_replaced

let () =
  Printexc.register_printer (function
    | Record_replaced ->
        Some "a record was replaced while it was being sent"
    | _ ->
        None )

(* or they can't be read anymore *)
let is_expected = function
  | Record_replaced | Errors.DpopResourceError _ ->
      true
  | exn ->
      Errors.is_xrpc_error exn

(* the json before and after a property that's written separately, which comes last then *)
let split_json (json : Yojson.Safe.t) name : string * string =
  let others =
    match json with
    | `Assoc properties ->
        List.remove_assoc name properties
    | _ ->
        invalid_arg "expected an object"
  in
  let json = Yojson.Safe.to_string (`Assoc others) in
  let separator = if List.is_empty others then "" else "," in
  ( String.sub json 0 (String.length json - 1) ^ separator ^ "\"" ^ name ^ "\":"
  , "}" )

let entry_of_json ?record json =
  match record with
  | None ->
      {before= Yojson.Safe.to_string json; record; after= ""}
  | Some _ ->
      let before, after = split_json json "value" in
      {before; record; after}

(* adds more of the json to [out], as much as there is of it without reading more *)
let rec write t out ~max_length =
  let next () =
    t.keys <- List.tl t.keys ;
    t.entries <- List.tl t.entries ;
    write t out ~max_length
  in
  match (t.started, t.entries) with
  | _ when t.is_done || Buffer.length out >= max_length ->
      ()
  | _ when List.is_empty t.keys ->
      Buffer.add_string out t.before ;
      Buffer.add_string out t.after ;
      t.is_done <- true
  | _, [] ->
      ()
  | Some (_, json), Some {after; _} :: _ ->
      Cbor_json.write json out ~max_length ;
      if Cbor_json.is_done json then (
        Buffer.add_string out after ;
        t.started <- None ;
        next () )
  | None, Some {before; record; after} :: _ -> (
      List.iter (Buffer.add_string out) [t.before; t.separator; before] ;
      t.before <- "" ;
      t.separator <- "," ;
      match record with
      | Some {cid; data} ->
          t.started <- Some (cid, Cbor_json.create data) ;
          write t out ~max_length
      | None ->
          Buffer.add_string out after ;
          next () )
  | _, None :: _ ->
      next ()

let converting = Lwt_mutex.create ()

(* how long everyone together has done that since the last pause *)
let time_spent = ref 0.

(* only one piece is made at a time, and everything else on the server gets its turn every
   few milliseconds, however many responses there are *)
let write_in_turn t out ~max_length : unit Lwt.t =
  Lwt_mutex.with_lock converting (fun () ->
      let%lwt () =
        if !time_spent < 0.005 then Lwt.return_unit
        else (
          time_spent := 0. ;
          Lwt.pause () )
      in
      let started_at = Unix.gettimeofday () in
      write t out ~max_length ;
      (* the clock can also be set back *)
      let time = Float.abs (Unix.gettimeofday () -. started_at) in
      time_spent := !time_spent +. time ;
      Lwt.return_unit )

(* until there's more to do *)
let let_go t =
  Util.Turns.stop t.turn ;
  t.entries <- [] ;
  Option.iter (fun (_, json) -> Cbor_json.pause json) t.started

exception Gave_up

let start_turn t : unit Lwt.t =
  if t.turn.is_running then (
    t.batch_size <- Int.min max_batch (2 * t.batch_size) ;
    Lwt.return_unit )
  else
    let%lwt () = Util.Turns.start t.turn in
    t.turn_ends_at <- Unix.gettimeofday () +. !max_turn ;
    t.batch_size <- max_small ;
    Lwt.return_unit

let rec read_more t : unit Lwt.t =
  let%lwt () = start_turn t in
  (* it could have been waiting for a while *)
  if t.is_gone () then raise Util.Http.Client_gone ;
  let is_reading = ref false and gave_up = ref false in
  let on_start () = if !gave_up then raise Gave_up else is_reading := true in
  let entries = t.read ~on_start ~always:1 ~max_size:t.batch_size t.keys in
  let is_over =
    try%lwt Lwt.map ignore (Lwt.protected entries) with _ -> Lwt.return_unit
  in
  let%lwt () = Lwt.pick [is_over; Lwt_unix.sleep !max_wait] in
  (* something else is using the database for a while. nobody else should have to wait for
     that *)
  if Lwt.is_sleeping entries && not !is_reading then (
    gave_up := true ;
    Util.Turns.stop t.turn ) ;
  match%lwt entries with
  | [] ->
      failwith "none of the records were read"
  | entries -> (
      t.entries <- entries ;
      match (t.started, entries) with
      | None, _ ->
          Lwt.return_unit
      | Some (cid, json), Some {record= Some {cid= current; data}; _} :: _
        when Cid.equal cid current ->
          Lwt.return (Cbor_json.resume json data)
      | Some _, _ ->
          Lwt.fail Record_replaced )
  | exception Gave_up ->
      read_more t

(* for clients that don't ask for more in time *)
let let_go_when_idle t : unit Lwt.t =
  let size =
    List.fold_left
      (fun size -> function
        | Some {record= Some {data; _}; _} ->
            size + Bytes.length data
        | _ ->
            size )
      0 t.entries
  in
  let megabytes = Float.max 1. (Float.of_int size /. 1024. /. 1024.) in
  let wanted =
    let%lwt () = Lwt_unix.sleep (!max_idle_if_wanted *. megabytes) in
    Util.Turns.until_wanted t.turn
  in
  let%lwt () = Lwt.pick [wanted; Lwt_unix.sleep !max_idle] in
  Lwt.return (let_go t)

(* the next piece of the json, which has at least [max_length] bytes, but hardly more,
   unless it's the last one *)
let next t ~max_length : string Lwt.t =
  Lwt.cancel t.idle ;
  if
    t.turn.is_running
    && Unix.gettimeofday () > t.turn_ends_at
    && Util.Turns.is_wanted t.turn
  then let_go t ;
  let out = Buffer.create 4096 in
  let rec fill () =
    let%lwt () = write_in_turn t out ~max_length in
    if t.is_done || Buffer.length out >= max_length then Lwt.return_unit
    else
      let%lwt () = read_more t in
      fill ()
  in
  match%lwt fill () with
  | () ->
      if t.is_done then let_go t
      else if t.turn.is_running then t.idle <- let_go_when_idle t ;
      Lwt.return (Buffer.contents out)
  | exception exn ->
      let_go t ; Lwt.reraise exn

(* [entries] are the ones for the first of [keys], if they've been read already. if those
   are all of them, and it's not much json, nothing else is read. they stay in the memory
   until they're sent, so they can't have more than [max_small] bytes together.

   the json is what's in [around], with the entries as its property [name], or only the
   one entry *)
let create ?around (ctx : Xrpc.context) ~(read : 'key read) ~entries
    (keys : 'key list) : 'key t =
  let before, after =
    match around with
    | None ->
        ("", "")
    | Some (json, name) ->
        let before, after = split_json json name in
        (before ^ "[", "]" ^ after)
  in
  let closed = Dream.field ctx.req Util.Http.connection_closed in
  { read
  ; turn=
      (* networks next to each other usually belong together, so they share their turns *)
      Util.Turns.create_turn turns
        ~owner:(Util.request_network ctx.req)
        ~group:(Util.request_network ctx.req ~bits:48)
  ; is_gone=
      (fun () ->
        Option.fold closed ~none:false ~some:(fun closed ->
            not (Lwt.is_sleeping closed) ) )
  ; before
  ; separator= ""
  ; after
  ; keys
  ; entries
  ; started= None
  ; is_done= false
  ; batch_size= max_small
  ; turn_ends_at= 0.
  ; idle= Lwt.return_unit }

let check_waiting t =
  let waiting = Util.Turns.count_waiting turns ~owner:t.turn.owner in
  if waiting >= max_waiting then
    raise
      (Rate_limiter.Rate_limit_exceeded
         { limit= max_waiting
         ; duration_ms= 1000
         ; remaining_points= 0
         ; ms_before_next= 1000
         ; consumed_points= waiting } )

(* [not_found] is for a single entry that isn't there *)
let respond ?(headers = []) ?(not_found = fun () -> failwith "nothing to send")
    t : Dream.response Lwt.t =
  if List.compare_lengths t.entries t.keys < 0 then check_waiting t ;
  match%lwt next t ~max_length:max_small with
  | "" ->
      not_found ()
  | json when t.is_done ->
      Dream.json ~headers json
  | first ->
      Util.Http.stream
        ~headers:(("Content-Type", Dream.application_json) :: headers)
        (fun stream ->
          let rec send piece =
            let%lwt () = Dream.write stream piece in
            if t.is_done then Lwt.return_unit
            else Lwt.bind (next t ~max_length:max_piece) send
          in
          Lwt.finalize
            (fun () ->
              try%lwt send first
              with exn when is_expected exn ->
                Log.info (fun log ->
                    log "stopped sending records: %s" (Printexc.to_string exn) ) ;
                Lwt.fail Util.Http.Incomplete_response )
            (fun () -> Lwt.cancel t.idle ; let_go t ; Lwt.return_unit) )
  | exception Util.Http.Client_gone ->
      (* nobody gets this *)
      Dream.empty `No_Content

(* the entries for the first of [keys]. [view] is what's sent for what was found for each of
   them, or none if that's not what was asked for *)
let view_all (view : 'key -> User_store.Types.stored_record -> entry option)
    keys records =
  List.map2 view (List.take (List.length records) keys) records

(* for a single record, there's nothing else to send *)
let too_large () = Errors.internal_error ~msg:"the record is too large" ()

(* pages have to go on without it, or nobody could get to the next one *)
let log_too_large ~did path =
  Log.warn (fun log ->
      log "%s of %s was left out of a page, because it's too large" path did )

(* for the records in an account's repo, by their paths *)

let read_repo_with conn view ~always ~max_size paths =
  User_store.read_records paths conn ~always ~max_size
  |> Lwt_result.map (view_all view paths)

let read_repo (ctx : Xrpc.context) (store : User_store.t) view : string read =
 fun ~on_start ~always ~max_size paths ->
  let%lwt entries =
    Util.Sqlite.use_pool store.db (fun conn ->
        on_start () ;
        read_repo_with conn view ~always ~max_size paths )
  in
  (* this can be a while after the response has started. checking it after they were read
     means that none of them is from later than that *)
  let%lwt () = Repository.assert_active ~did:store.did ctx.db in
  Lwt.return entries
