(* what others publish, like their keys, looked up for requests that anyone can send in
   large numbers. each is only looked up once at a time. if that failed, or if a newer one
   than what's known was asked for, that isn't done again right away *)

type 'a t =
  { cache: 'a Ttl_cache.String_cache.t
  ; settled: string option Ttl_cache.String_cache.t
        (** what isn't looked up again yet, with the error if it couldn't be *)
  ; running: (string, ('a, string) result Lwt.t) Hashtbl.t }

let time_after_failure = 5 * 1000

let create cache =
  { cache
  ; settled=
      Ttl_cache.String_cache.create ~max_size:(8 * 1024 * 1024) (30 * 1000) ()
  ; running= Hashtbl.create 16 }

(* for when something has just changed *)
let forget t key =
  Ttl_cache.String_cache.remove t.cache key ;
  Ttl_cache.String_cache.remove t.settled key

(* [look_up] has to put what it finds in the cache *)
let find {cache; settled; running} ?(skip_cache = false) ~look_up key :
    ('a, string) result Lwt.t =
  let settle ?ttl_ms error =
    Ttl_cache.String_cache.set settled key error ?ttl_ms
  in
  let look_up () =
    let%lwt result = look_up key in
    ( match result with
    | Error error ->
        settle (Some error) ~ttl_ms:time_after_failure
    | Ok _ ->
        if skip_cache then settle None ) ;
    Lwt.return result
  in
  let stop_waiting () = Hashtbl.remove running key ; Lwt.return_unit in
  match
    ( Ttl_cache.String_cache.get cache key
    , Ttl_cache.String_cache.get settled key )
  with
  | Some found, _ when not skip_cache ->
      Lwt.return_ok found
  | _, Some (Some error) ->
      Lwt.return_error error
  | Some found, Some None ->
      Lwt.return_ok found
  | _ -> (
    match Hashtbl.find_opt running key with
    | Some lookup ->
        Lwt.no_cancel lookup
    | None ->
        let lookup = Lwt.finalize look_up stop_waiting in
        if Lwt.is_sleeping lookup then Hashtbl.replace running key lookup ;
        Lwt.no_cancel lookup )
