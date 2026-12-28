(* reads exact numbers of bytes from a stream of chunks, whatever their sizes *)

open Lwt.Infix

type t =
  { mutable source: bytes Lwt_seq.t
  ; mutable buf: bytes
  ; mutable pos: int
  ; mutable eof: bool }

let of_stream source = {source; buf= Bytes.empty; pos= 0; eof= false}

let available t = Bytes.length t.buf - t.pos

(* makes at least one byte available unless the stream has ended *)
let rec refill t =
  if available t > 0 || t.eof then Lwt.return_unit
  else
    t.source ()
    >>= function
    | Lwt_seq.Nil ->
        t.eof <- true ;
        t.buf <- Bytes.empty ;
        t.pos <- 0 ;
        Lwt.return_unit
    | Lwt_seq.Cons (chunk, rest) ->
        t.source <- rest ;
        t.buf <- chunk ;
        t.pos <- 0 ;
        refill t

let read_byte t =
  refill t
  >>= fun () ->
  if available t = 0 then Lwt.return_none
  else
    let b = Bytes.get_uint8 t.buf t.pos in
    t.pos <- t.pos + 1 ;
    Lwt.return_some b

(* returns none if the stream ends before n bytes; callers must bound n, since
   the whole result is allocated up front *)
let read_exact t n =
  let out = Bytes.create n in
  let rec loop offset =
    if offset = n then Lwt.return_some out
    else
      refill t
      >>= fun () ->
      if available t = 0 then Lwt.return_none
      else
        let take = min (available t) (n - offset) in
        Bytes.blit t.buf t.pos out offset take ;
        t.pos <- t.pos + take ;
        loop (offset + take)
  in
  loop 0
