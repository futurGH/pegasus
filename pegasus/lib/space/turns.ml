(* those who read an account's repos with a space credential do it a few at a time. the
   account's own requests use the same connection to its database, and shouldn't have
   to wait for everyone else's *)

(* at once, for each account *)
let max_running = 4

(* and for each address, so that one can't keep others waiting *)
let max_running_for_address = 2

(* those from the same address that have to wait for their turn *)
let max_waiting = 100

type account =
  { mutable running: string list  (** their addresses *)
  ; mutable waiting: (string * unit Lwt.u) list  (** the first one is next *) }

let accounts : (string, account) Hashtbl.t = Hashtbl.create 16

let count address =
  List.fold_left (fun n a -> if a = address then n + 1 else n) 0

let can_start account address =
  List.compare_length_with account.running max_running < 0
  && count address account.running < max_running_for_address

let rec remove_first is_it = function
  | [] ->
      []
  | first :: rest ->
      if is_it first then rest else first :: remove_first is_it rest

(* starts everyone who doesn't have to wait anymore *)
let rec start_next account =
  match
    List.find_opt
      (fun (address, _) -> can_start account address)
      account.waiting
  with
  | Some ((address, start) as next) ->
      account.waiting <- remove_first (( == ) next) account.waiting ;
      account.running <- address :: account.running ;
      Lwt.wakeup_later start () ;
      start_next account
  | None ->
      ()

(* raises Rate_limit_exceeded if too many are waiting *)
let with_turn ~did ~address (f : unit -> 'a Lwt.t) : 'a Lwt.t =
  let account =
    match Hashtbl.find_opt accounts did with
    | Some account ->
        account
    | None ->
        let account = {running= []; waiting= []} in
        Hashtbl.replace accounts did account ;
        account
  in
  let waiting = count address (List.map fst account.waiting) in
  if waiting >= max_waiting then
    raise
      (Rate_limiter.Rate_limit_exceeded
         { limit= max_waiting
         ; duration_ms= 1000
         ; remaining_points= 0
         ; ms_before_next= 1000
         ; consumed_points= waiting } ) ;
  let turn, start = Lwt.wait () in
  account.waiting <- account.waiting @ [(address, start)] ;
  start_next account ;
  let%lwt () = turn in
  Lwt.finalize f (fun () ->
      account.running <- remove_first (( = ) address) account.running ;
      start_next account ;
      if account.running = [] then Hashtbl.remove accounts did ;
      Lwt.return_unit )
