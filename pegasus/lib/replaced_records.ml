(* the records that were changed or deleted while someone reads the repo that they
   were in.

   sending a whole repo can take minutes, and all of it has to be from the same
   commit. writes leave the nodes of earlier trees in the database, but only the
   latest version of each record. so while a repo is being read, what a write
   replaces is kept here, until everyone who had started before it is done.

   a transaction that stays open for as long as a reader wants it to could do that
   too. but then sqlite can't start the account's wal over, and every reader needs a
   connection of its own, so there'd have to be a limit, and whoever uses it up would
   keep others from reading the repo *)

type record =
  { key: string  (** its cid *)
  ; data: bytes
  ; number: int  (** records that were replaced together have the same one *) }

type reader =
  { did: string
  ; mutable is_outdated: bool  (** see [replace_all] *)
  ; first: int
        (** the number of the first ones that were replaced after it started *)
  }

type repo =
  { mutable readers: reader list
  ; mutable writes: unit Lwt.t list  (** until they're saved, or have failed *)
  ; records: record Queue.t  (** the oldest first *)
  ; latest: (string, record) Hashtbl.t  (** by key *)
  ; mutable next: int
  ; mutable size: int }

(* in bytes. when there's more, the oldest ones have to go, and readers that would
   have needed them can't get the whole repo anymore *)
let max_repo_size = ref (16 * 1024 * 1024)

let max_total_size = ref (64 * 1024 * 1024)

(* in seconds, see [wait_for_writes] *)
let max_wait = ref 30.

(* only has the repos that someone is reading or writing to right now *)
let repos : (string, repo) Hashtbl.t = Hashtbl.create 16

let total_size = ref 0

(* also counts about what's needed to keep track of it *)
let size_of {data; _} = Bytes.length data + 256

let get_repo did =
  match Hashtbl.find_opt repos did with
  | Some repo ->
      repo
  | None ->
      let repo =
        { readers= []
        ; writes= []
        ; records= Queue.create ()
        ; latest= Hashtbl.create 1
        ; next= 0
        ; size= 0 }
      in
      Hashtbl.replace repos did repo ;
      repo

let change_size repo change =
  repo.size <- repo.size + change ;
  total_size := !total_size + change

let drop_oldest repo =
  let record = Queue.pop repo.records in
  change_size repo (-size_of record) ;
  match Hashtbl.find_opt repo.latest record.key with
  | Some latest when latest == record ->
      Hashtbl.remove repo.latest record.key
  | _ ->
      ()

(* drops what nobody needs anymore *)
let tidy did repo =
  let first =
    List.fold_left (fun first r -> min first r.first) repo.next repo.readers
  in
  let is_needed () =
    match Queue.peek_opt repo.records with
    | Some {number; _} ->
        number >= first
    | None ->
        true
  in
  while not (is_needed ()) do
    drop_oldest repo
  done ;
  if List.is_empty repo.readers && List.is_empty repo.writes then
    Hashtbl.remove repos did

(* from now on, every record that's replaced is kept until [stop_reading]. the commit
   that's going to be read has to be looked up after [wait_for_writes] *)
let start_reading did : reader =
  let repo = get_repo did in
  let reader = {did; is_outdated= false; first= repo.next} in
  repo.readers <- reader :: repo.readers ;
  reader

let stop_reading reader =
  match Hashtbl.find_opt repos reader.did with
  | Some repo ->
      repo.readers <- List.filter (( != ) reader) repo.readers ;
      tidy reader.did repo
  | None ->
      ()

(* a write that was going on already when [reader] started doesn't keep anything for
   it. usually that's done in a moment, but importing a large repo can take minutes.
   if it takes too long, the reader can still try, and starts with the repo as it was
   before the write *)
let wait_for_writes reader : unit Lwt.t =
  match Hashtbl.find_opt repos reader.did with
  | Some {writes= _ :: _ as writes; _} ->
      Lwt.pick [Lwt.join writes; Lwt_unix.sleep !max_wait]
  | _ ->
      Lwt.return_unit

(* [f] saves changes to a repo. if [keep] is true, it has to [add] all records that it
   replaces before anyone else can see the changes *)
let while_writing did (f : keep:bool -> 'a Lwt.t) : 'a Lwt.t =
  let repo = get_repo did in
  let is_done, resolver = Lwt.wait () in
  repo.writes <- is_done :: repo.writes ;
  Lwt.finalize
    (fun () -> f ~keep:(not (List.is_empty repo.readers)))
    (fun () ->
      repo.writes <- List.filter (( != ) is_done) repo.writes ;
      tidy did repo ;
      Lwt.wakeup_later resolver () ;
      Lwt.return_unit )

let largest_repo () =
  Hashtbl.fold
    (fun _ repo largest ->
      match largest with
      | Some {size; _} when size >= repo.size ->
          largest
      | _ ->
          Some repo )
    repos None

let rec limit_total_size () =
  if !total_size > !max_total_size then (
    Option.iter drop_oldest (largest_repo ()) ;
    limit_total_size () )

let add did (records : (Cid.t * bytes) list) =
  match Hashtbl.find_opt repos did with
  | Some repo ->
      List.iter
        (fun ((cid : Cid.t), data) ->
          let key = Bytes.to_string cid.bytes in
          let record = {key; data; number= repo.next} in
          Queue.push record repo.records ;
          Hashtbl.replace repo.latest key record ;
          change_size repo (size_of record) )
        records ;
      repo.next <- repo.next + 1 ;
      while repo.size > !max_repo_size do
        drop_oldest repo
      done ;
      limit_total_size ()
  | None ->
      ()

(* for an import, which replaces the whole repo and doesn't keep anything. has to be
   called before that's committed. another import can bring the commit back that
   someone's reading, so comparing commits isn't enough to notice *)
let replace_all did =
  Option.iter
    (fun repo -> List.iter (fun r -> r.is_outdated <- true) repo.readers)
    (Hashtbl.find_opt repos did)

let find reader (cid : Cid.t) : bytes option =
  Option.bind (Hashtbl.find_opt repos reader.did) (fun repo ->
      Hashtbl.find_opt repo.latest (Bytes.to_string cid.bytes) )
  |> Option.map (fun {data; _} -> data)
