(* a mutex per key, which only exists while something is using it *)
type t = (string, Lwt_mutex.t) Hashtbl.t

let create () : t = Hashtbl.create 64

(* [f] can't take the same lock again *)
let with_lock (locks : t) key f =
  let mutex =
    match Hashtbl.find_opt locks key with
    | Some mutex ->
        mutex
    | None ->
        let mutex = Lwt_mutex.create () in
        Hashtbl.replace locks key mutex ;
        mutex
  in
  Lwt.finalize
    (fun () -> Lwt_mutex.with_lock mutex f)
    (fun () ->
      ( match Hashtbl.find_opt locks key with
      (* it's still locked if someone else was waiting for it, and it could
         already have been replaced *)
      | Some current when current == mutex && not (Lwt_mutex.is_locked mutex) ->
          Hashtbl.remove locks key
      | _ ->
          () ) ;
      Lwt.return_unit )
