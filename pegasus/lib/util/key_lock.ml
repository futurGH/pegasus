(* locks that are each for one thing, such as an account *)
type t = (string, Lwt_mutex.t) Hashtbl.t

let create () : t = Hashtbl.create 64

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
      (* it's still locked if someone else was waiting for it *)
      if not (Lwt_mutex.is_locked mutex) then Hashtbl.remove locks key ;
      Lwt.return_unit )
