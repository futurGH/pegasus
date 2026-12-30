(* what's kept in memory for responses until their clients take it, for all of them
   together. it's limited: if there's more, what hasn't been used for the longest time is
   dropped, and is read again once its client goes on. so clients can take as long as they
   want to, and none of them has to be cut off *)

type t =
  { drop: unit -> unit
  ; mutable size: int
  ; mutable last_used: int  (** goes up with each use of any of them *) }

(* in bytes *)
let max_total_size = ref (64 * 1024 * 1024)

(* only has the ones that aren't empty *)
let kept : (int, t) Hashtbl.t = Hashtbl.create 64

let total_size = ref 0

let uses = ref 0

let remove t =
  Hashtbl.remove kept t.last_used ;
  total_size := !total_size - t.size ;
  t.size <- 0

let drop_oldest () =
  let oldest = Hashtbl.fold (fun use _ oldest -> min use oldest) kept max_int in
  let t = Hashtbl.find kept oldest in
  remove t ; t.drop ()

(* [drop] is called when others need the place, which can be whenever one of them calls
   [keep] *)
let create ~drop : t = {drop; size= 0; last_used= 0}

(* says that it has [size] bytes now, and that they're being used. doesn't drop these,
   even if that's more than what all of them can have *)
let keep t size =
  if t.size > 0 then remove t ;
  if size > 0 then (
    incr uses ;
    t.last_used <- !uses ;
    t.size <- size ;
    total_size := !total_size + size ;
    Hashtbl.replace kept t.last_used t ;
    while !total_size > !max_total_size && Hashtbl.length kept > 1 do
      drop_oldest ()
    done )
