module Make (K : Hashtbl.HashedType) = struct
  module H = Hashtbl.Make (K)

  type time_ms = int

  type 'a entry =
    {value: 'a; mutable expires_at: time_ms; size: int; mutable last_use: int}

  type 'a t =
    { table: 'a entry H.t
    ; mutable capacity: int option
    ; max_size: int option
    ; max_entry_size: int
    ; mutable size: int
    ; mutable uses: int
    ; default_ttl: time_ms }

  let default_initial_capacity = 16

  let[@inline] _now_ms () : time_ms = Util.Time.now_ms ()

  (* [max_size] is how many bytes of memory the keys and values can take up together.
     the ones that haven't been used for the longest time make room for new ones.
     one that would need more than [max_entry_size] isn't kept, or without that, one
     that would need more than a quarter of [max_size] *)
  let create ?capacity ?max_size ?max_entry_size
      ?(initial_capacity = default_initial_capacity) default_ttl () : 'a t =
    let largest = Option.value max_size ~default:max_int / 4 in
    { table= H.create initial_capacity
    ; capacity
    ; max_size
    ; max_entry_size=
        Option.fold max_entry_size ~none:largest ~some:(Int.min largest)
    ; size= 0
    ; uses= 0
    ; default_ttl }

  let clear (t : 'a t) : unit =
    H.clear t.table ;
    t.size <- 0

  let remove (t : 'a t) (k : K.t) : unit =
    match H.find_opt t.table k with
    | None ->
        ()
    | Some e ->
        t.size <- t.size - e.size ;
        H.remove t.table k

  let[@inline] _is_expired ~now (e : _ entry) = e.expires_at <= now

  let cleanup (t : 'a t) : unit =
    let now = _now_ms () in
    (* collect first to avoid mutating while iterating *)
    let to_remove = ref [] in
    H.iter
      (fun k e -> if _is_expired ~now e then to_remove := k :: !to_remove)
      t.table ;
    List.iter (remove t) !to_remove

  let _find_entry_opt (t : 'a t) (k : K.t) : 'a entry option =
    try Some (H.find t.table k) with Not_found -> None

  let _next_use (t : 'a t) : int =
    t.uses <- t.uses + 1 ;
    t.uses

  let get (t : 'a t) (k : K.t) : 'a option =
    let now = _now_ms () in
    match _find_entry_opt t k with
    | None ->
        None
    | Some e ->
        if _is_expired ~now e then (
          (* lazy eviction *)
          remove t k ;
          None )
        else (
          e.last_use <- _next_use t ;
          Some e.value )

  let mem (t : 'a t) (k : K.t) : bool =
    match get t k with None -> false | Some _ -> true

  let length (t : 'a t) : int = cleanup t ; H.length t.table

  let _evict_earliest (t : 'a t) : unit =
    let earliest_key = ref None in
    let earliest_exp = ref max_int in
    H.iter
      (fun k e ->
        if e.expires_at < !earliest_exp then (
          earliest_exp := e.expires_at ;
          earliest_key := Some k ) )
      t.table ;
    match !earliest_key with None -> () | Some k -> remove t k

  let _enforce_capacity_after_insert (t : 'a t) : unit =
    match t.capacity with
    | None ->
        ()
    | Some cap ->
        cleanup t ;
        while H.length t.table > cap do
          _evict_earliest t
        done

  (* frees a quarter each time, since it has to go through all of them. the new one
     is the last that would go, and it's smaller than what can stay *)
  let _enforce_max_size_after_insert (t : 'a t) : unit =
    match t.max_size with
    | Some max_size when t.size > max_size ->
        cleanup t ;
        if t.size > max_size then
          H.fold (fun k e acc -> (e.last_use, k) :: acc) t.table []
          |> List.sort (fun (a, _) (b, _) -> Int.compare a b)
          |> List.iter (fun (_, k) ->
              if t.size > max_size / 4 * 3 then remove t k )
    | _ ->
        ()

  let _size_of entry = Obj.reachable_words (Obj.repr entry) * (Sys.word_size / 8)

  let set ?ttl_ms (t : 'a t) (k : K.t) (v : 'a) : unit =
    let now = _now_ms () in
    let ttl_ms = Option.value ttl_ms ~default:t.default_ttl in
    let size = if t.max_size = None then 0 else _size_of (k, v) in
    remove t k ;
    if ttl_ms > 0 && size <= t.max_entry_size then (
      let expires_at = now + ttl_ms in
      let entry = {value= v; expires_at; size; last_use= _next_use t} in
      H.replace t.table k entry ;
      t.size <- t.size + size ;
      _enforce_capacity_after_insert t ;
      _enforce_max_size_after_insert t )

  let replace = set

  let ttl_remaining_ms (t : 'a t) (k : K.t) : int option =
    let now = _now_ms () in
    match _find_entry_opt t k with
    | None ->
        None
    | Some e ->
        if _is_expired ~now e then (remove t k ; None)
        else Some (e.expires_at - now)

  let to_list (t : 'a t) : (K.t * 'a) list =
    cleanup t ;
    let acc = ref [] in
    H.iter (fun k e -> acc := (k, e.value) :: !acc) t.table ;
    !acc

  let iter (t : 'a t) ~(f : K.t -> 'a -> unit) : unit =
    cleanup t ;
    H.iter (fun k e -> f k e.value) t.table

  let fold (t : 'a t) ~(init : 'acc) ~(f : 'acc -> K.t -> 'a -> 'acc) : 'acc =
    cleanup t ;
    H.fold (fun k e acc -> f acc k e.value) t.table init

  let set_capacity (t : 'a t) (cap : int option) : unit =
    t.capacity <- cap ;
    _enforce_capacity_after_insert t
end

module String_cache = Make (struct
  type t = string

  let equal = String.equal

  let hash = Hashtbl.hash
end)
