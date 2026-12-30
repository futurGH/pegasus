(* changes something while requests are being answered *)

open Pegasus

(* calls [before_use] every time someone wants to use the database, which gets them a new
   connection *)
let connect path ~before_use : Util.Sqlite.pool =
  let uri = Uri.of_string ("sqlite3://" ^ path) in
  let pool_config =
    Caqti_pool_config.create ~max_size:1 ~max_use_count:(Some 1) ()
  in
  match
    Caqti_lwt_unix.connect_pool uri ~pool_config ~post_connect:(fun conn ->
        let%lwt () = before_use () in
        Util.Sqlite._init_connection conn )
  with
  | Ok connections ->
      let close () = Caqti_lwt_unix.Pool.drain connections in
      { uri
      ; connections
      ; closable= Util.Closable.create Util.Sqlite.always_open ~close
      ; on_unusable= Fun.id }
  | Error e ->
      raise (Caqti_error.Exn e)

let with_pool db f =
  let previous = !Data_store.pool in
  Data_store.pool := Some db ;
  Lwt.finalize f (fun () ->
      Data_store.pool := previous ;
      Lwt.return_unit )

type 'a stopped =
  { uses: int  (** how many times it has used the database *)
  ; is_answered: bool
  ; go_on: unit -> 'a Lwt.t }

(* starts a request, which stops before it uses the database once more than [uses] *)
let start path ~uses request =
  let stopped, stop = Lwt.wait () in
  let may_go_on, go_on = Lwt.wait () in
  let count = ref 0 in
  let db =
    connect path ~before_use:(fun () ->
        incr count ;
        if !count = uses + 1 then (Lwt.wakeup_later stop () ; may_go_on)
        else Lwt.return_unit )
  in
  with_pool db (fun () ->
      let answer = request db in
      let%lwt is_answered =
        Lwt.choose
          [Lwt.map (fun () -> false) stopped; Lwt.map (fun _ -> true) answer]
      in
      Lwt.return
        { uses
        ; is_answered
        ; go_on=
            (fun () ->
              with_pool db (fun () -> Lwt.wakeup_later go_on () ; answer) ) } )

(* one for every time that it uses the database, and one that's answered. [prepare] makes
   a new request each time *)
let start_all path ~prepare =
  let rec go uses =
    let%lwt request = prepare uses in
    let%lwt started = start path ~uses request in
    if started.is_answered then Lwt.return [started]
    else go (uses + 1) |> Lwt.map (List.cons started)
  in
  go 0

(* until the next second begins, which this returns in milliseconds *)
let wait_for_second () =
  let next = ((Util.Time.now_ms () / 1000) + 1) * 1000 in
  let rec wait () =
    let left = next - Util.Time.now_ms () in
    if left <= 0 then Lwt.return next
    else
      let%lwt () = Lwt_unix.sleep (float_of_int left /. 1000.) in
      wait ()
  in
  wait ()
