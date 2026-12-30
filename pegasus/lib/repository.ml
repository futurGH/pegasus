open User_store.Types
module Block_map = User_store.Block_map
module Lex = Mist.Lex
module Mst = Mist.Mst.Make (User_store)
module Cached_store = Mist.Storage.Cache_blockstore (User_store)
module Cached_mst = Mist.Mst.Make (Cached_store)
module String_map = Lex.String_map
module Tid = Mist.Tid

module Write_op = struct
  let create = "com.atproto.repo.applyWrites#create"

  let update = "com.atproto.repo.applyWrites#update"

  let delete = "com.atproto.repo.applyWrites#delete"
end

type repo_write =
  | Create of
      { type': string [@key "$type"] [@default Write_op.create]
      ; collection: string
      ; rkey: string option
      ; value: Lex.repo_record }
  | Update of
      { type': string [@key "$type"] [@default Write_op.update]
      ; collection: string
      ; rkey: string
      ; value: Lex.repo_record
      ; swap_record: Cid.t option [@key "swapRecord"] }
  | Delete of
      { type': string [@key "$type"] [@default Write_op.delete]
      ; collection: string
      ; rkey: string
      ; swap_record: Cid.t option [@key "swapRecord"] }
[@@deriving yojson {strict= false}]

let repo_write_of_yojson (json : Yojson.Safe.t) =
  let open Yojson.Safe.Util in
  let ( let* ) = Result.bind in
  let type' = member "$type" json |> to_string in
  let collection = member "collection" json |> to_string in
  let rkey = match member "rkey" json with `String s -> Some s | _ -> None in
  let required_rkey () = Option.to_result ~none:"missing rkey" rkey in
  let value () =
    member "value" json |> Lex.repo_record_of_yojson
    |> Result.map_error (( ^ ) "invalid record: ")
  in
  let* swap_record =
    match member "swapRecord" json with
    | `String s ->
        Cid.of_string s |> Result.map Option.some
        |> Result.map_error (fun _ -> "invalid swapRecord")
    | _ ->
        Ok None
  in
  match type' with
  | "com.atproto.repo.applyWrites#create" ->
      let* value = value () in
      Ok (Create {type'; collection; rkey; value})
  | "com.atproto.repo.applyWrites#update" ->
      let* rkey = required_rkey () in
      let* value = value () in
      Ok (Update {type'; collection; rkey; value; swap_record})
  | "com.atproto.repo.applyWrites#delete" ->
      let* rkey = required_rkey () in
      Ok (Delete {type'; collection; rkey; swap_record})
  | _ ->
      Error "invalid applyWrites write $type"

let repo_write_to_yojson = function
  | Create {type'; collection; rkey; value} ->
      `Assoc
        [ ("$type", `String type')
        ; ("collection", `String collection)
        ; ("rkey", match rkey with Some rkey -> `String rkey | None -> `Null)
        ; ("value", Lex.repo_record_to_yojson value) ]
  | Update {type'; collection; rkey; value; swap_record} ->
      `Assoc
        [ ("$type", `String type')
        ; ("collection", `String collection)
        ; ("rkey", `String rkey)
        ; ("value", Lex.repo_record_to_yojson value)
        ; ( "swapRecord"
          , match swap_record with
            | Some cid ->
                `String (Cid.to_string cid)
            | None ->
                `Null ) ]
  | Delete {type'; collection; rkey; swap_record} ->
      `Assoc
        [ ("$type", `String type')
        ; ("collection", `String collection)
        ; ("rkey", `String rkey)
        ; ( "swapRecord"
          , match swap_record with
            | Some cid ->
                `String (Cid.to_string cid)
            | None ->
                `Null ) ]

type apply_writes_result =
  | Create of {type': string [@key "$type"]; uri: string; cid: Cid.t}
  | Update of {type': string [@key "$type"]; uri: string; cid: Cid.t}
  | Delete of {type': string [@key "$type"]}
[@@deriving yojson]

let apply_writes_result_of_yojson (json : Yojson.Safe.t) =
  let open Yojson.Safe.Util in
  let type' = member "$type" json |> to_string in
  try
    match type' with
    | "com.atproto.repo.applyWrites#createResult" ->
        let uri = member "uri" json |> to_string in
        let cid =
          member "cid" json |> to_string |> Cid.of_string |> Result.get_ok
        in
        Ok (Create {type'; uri; cid})
    | "com.atproto.repo.applyWrites#updateResult" ->
        let uri = member "uri" json |> to_string in
        let cid =
          member "cid" json |> to_string |> Cid.of_string |> Result.get_ok
        in
        Ok (Update {type'; uri; cid})
    | "com.atproto.repo.applyWrites#deleteResult" ->
        Ok (Delete {type'})
    | _ ->
        Error "invalid applyWrites result $type"
  with Invalid_argument e -> Error ("invalid property " ^ e)

let apply_writes_result_to_yojson = function
  | Create {type'; uri; cid} ->
      `Assoc
        [ ("$type", `String type')
        ; ("uri", `String uri)
        ; ("cid", `String (Cid.to_string cid)) ]
  | Update {type'; uri; cid} ->
      `Assoc
        [ ("$type", `String type')
        ; ("uri", `String uri)
        ; ("cid", `String (Cid.to_string cid)) ]
  | Delete {type'} ->
      `Assoc [("$type", `String type')]

type write_result =
  {commit: Cid.t * signed_commit; results: apply_writes_result list}

type t =
  { key: Kleidos.key
  ; did: string
  ; actor: Data_store.Types.actor
  ; db: User_store.t
  ; reader: Replaced_records.reader option
        (** if set, [commit] and everything that belongs to it can still be read
            after later writes *)
  ; mutable commit: (Cid.t * signed_commit) option }

let get_record_cid t path : Cid.t option Lwt.t =
  User_store.get_record_cid t.db path

let get_record t path : record option Lwt.t = User_store.get_record t.db path

let list_collections t : string list Lwt.t = User_store.list_collections t.db

let list_records t ?limit ?cursor ?reverse collection =
  User_store.list_records t.db ?limit ?cursor ?reverse collection

let sign_commit t commit : signed_commit =
  let msg = commit |> commit_to_yojson |> Dag_cbor.encode_yojson in
  let signature = Kleidos.sign ~privkey:t.key ~msg in
  { did= commit.did
  ; version= commit.version
  ; data= commit.data
  ; rev= commit.rev
  ; prev= commit.prev
  ; signature }

let commit_signing_bytes (commit : signed_commit) =
  let unsigned_commit : commit =
    { did= commit.did
    ; version= commit.version
    ; data= commit.data
    ; rev= commit.rev
    ; prev= commit.prev }
  in
  unsigned_commit |> commit_to_yojson |> Dag_cbor.encode_yojson

let verify_commit_signature ~public_key commit =
  Kleidos.verify ~pubkey:public_key
    ~msg:(commit_signing_bytes commit)
    ~signature:commit.signature

(* signs a commit for the mst at [data]. returns its block as well *)
let create_commit t ~(previous : signed_commit option) data :
    Cid.t * signed_commit * bytes =
  let tid_now = Tid.now () in
  let rev =
    match previous with
    | Some c when c.rev >= tid_now -> (
      try
        let ts, clockid = Tid.to_timestamp_us c.rev in
        Tid.of_timestamp_us ~clockid (Int64.succ ts)
      with _ ->
        failwith
          (Format.sprintf
             "unable to produce commit rev greater than current %s; now is %s"
             c.rev tid_now ) )
    | _ ->
        tid_now
  in
  let commit = sign_commit t {version= 3; did= t.did; prev= None; rev; data} in
  let block = commit |> signed_commit_to_yojson |> Dag_cbor.encode_yojson in
  (Cid.create Dcbor block, commit, block)

(* runs [f] while nothing else in this process can write to the repo. another one
   still can, like the rebuild-mst command. [f] returns none if that happened, and
   then starts over *)
let with_write_lock t (f : unit -> 'a option Lwt.t) : 'a Lwt.t =
  let rec go attempts =
    match%lwt f () with
    | Some result ->
        Lwt.return result
    | None when attempts > 1 ->
        go (attempts - 1)
    | None ->
        failwith ("another process keeps writing to the repo of " ^ t.did)
  in
  User_store.with_write_lock t.db (fun () -> go 10)

let put_initial_commit t : (Cid.t * signed_commit) Lwt.t =
  with_write_lock t (fun () ->
      let store = Cached_store.create t.db in
      let%lwt {root; _} = Cached_mst.create_empty store |> Lwt_result.get_exn in
      let cid, commit, block = create_commit t ~previous:None root in
      if%lwt
        User_store.commit_changes t.db ~expected:None ~commit:(cid, block)
          ~blocks:(Block_map.entries (Cached_store.get_pending_writes store))
          ~records:[]
      then (
        t.commit <- Some (cid, commit) ;
        Lwt.return_some (cid, commit) )
      else failwith ("commit already exists for " ^ t.did) )

let record_with_type collection (value : Lex.repo_record) : Lex.repo_record =
  if String_map.mem "$type" value then value
  else String_map.add "$type" (`String collection) value

(* parses the swapCommit or swapRecord of a request *)
let parse_swap name : string option -> Cid.t option =
  Option.map (fun cid ->
      match Cid.of_string cid with
      | Ok cid ->
          cid
      | Error _ ->
          Errors.invalid_request ("invalid " ^ name) )

let check_path t (write : repo_write) : unit Lwt.t =
  let is_mst_key collection rkey =
    Mist.Util.is_valid_mst_key (collection ^ "/" ^ rkey)
  in
  match write with
  | Create {collection; rkey; _} ->
      if not (Util.Syntax.is_nsid collection) then
        Errors.invalid_request "invalid collection" ;
      if not (Option.fold ~none:true ~some:Util.Syntax.is_record_key rkey) then
        Errors.invalid_request "invalid rkey" ;
      Lwt.return_unit
  | Update {collection; rkey; _} ->
      (* less strict, because records that already have an odd path should still be
         possible to change *)
      if not (is_mst_key collection rkey) then
        Errors.invalid_request "invalid collection or rkey" ;
      Lwt.return_unit
  | Delete {collection; rkey; _} -> (
      if is_mst_key collection rkey then Lwt.return_unit
      else
        (* creating one of these used to fail only after it was saved *)
        match%lwt get_record_cid t (collection ^ "/" ^ rkey) with
        | Some _ ->
            Lwt.return_unit
        | None ->
            Errors.invalid_request "invalid collection or rkey" )

(* what a batch of writes adds up to *)
type prepared_writes =
  { mst: Cached_mst.t
  ; records: (string * User_store.record_change) list
  ; ops: Sequencer.Types.commit_evt_op list
  ; leaves: Block_map.t
  ; results: apply_writes_result list }

(* works out the result of [writes], without saving any of it *)
let prepare_writes t (writes : repo_write list) ~(previous : signed_commit) :
    prepared_writes Lwt.t =
  let open Sequencer.Types in
  let%lwt () = Lwt_list.iter_s (check_path t) writes in
  let mst = ref (Cached_mst.create (Cached_store.create t.db) previous.data) in
  let records : User_store.record_change String_map.t ref =
    ref String_map.empty
  in
  let ops_rev : commit_evt_op list ref = ref [] in
  let leaves = ref Block_map.empty in
  let error_invalid_swap fmt =
    Printf.ksprintf (Errors.invalid_request ~name:"InvalidSwap") fmt
  in
  let cid_str = Option.fold ~none:"null" ~some:Cid.to_string in
  (* later writes see what earlier ones did *)
  let current_cid path =
    match String_map.find_opt path !records with
    | Some (Put {cid; _}) ->
        Lwt.return_some cid
    | Some Remove ->
        Lwt.return_none
    | None ->
        get_record_cid t path
  in
  let put path collection value =
    let cid, data =
      Lex.to_cbor_block (`LexMap (record_with_type collection value))
    in
    let blobs =
      Util.find_blob_refs value |> List.map (fun (r : Mist.Blob_ref.t) -> r.ref)
    in
    (* also later than the last commit if the clock has been set back since, or
       listBlobs would leave it out *)
    let since = Tid.next (Some previous.rev) in
    records :=
      String_map.add path (User_store.Put {cid; data; since; blobs}) !records ;
    leaves := Block_map.set cid data !leaves ;
    let%lwt new_mst = Cached_mst.add !mst path cid in
    mst := new_mst ;
    Lwt.return cid
  in
  let%lwt results =
    Lwt_list.map_s
      (fun (w : repo_write) ->
        match w with
        | Create {collection; rkey; value; _} ->
            let rkey = Option.value rkey ~default:(Tid.now ()) in
            let path = Format.sprintf "%s/%s" collection rkey in
            let uri = Format.sprintf "at://%s/%s" t.did path in
            let%lwt () =
              match%lwt current_cid path with
              | Some cid ->
                  error_invalid_swap
                    "attempted to write record %s that already exists with cid \
                     %s"
                    path (Cid.to_string cid)
              | None ->
                  Lwt.return_unit
            in
            let%lwt cid = put path collection value in
            ops_rev :=
              {action= `Create; path; cid= Some cid; prev= None} :: !ops_rev ;
            Lwt.return
              (Create
                 {type'= "com.atproto.repo.applyWrites#createResult"; uri; cid}
              )
        | Update {collection; rkey; value; swap_record; _} ->
            let path = Format.sprintf "%s/%s" collection rkey in
            let uri = Format.sprintf "at://%s/%s" t.did path in
            let%lwt old_cid = current_cid path in
            if
              (swap_record <> None && swap_record <> old_cid)
              || (swap_record = None && old_cid = None)
            then
              error_invalid_swap "attempted to update record %s with cid %s"
                path (cid_str old_cid) ;
            let%lwt cid = put path collection value in
            ops_rev :=
              {action= `Update; path; cid= Some cid; prev= old_cid} :: !ops_rev ;
            Lwt.return
              (Update
                 {type'= "com.atproto.repo.applyWrites#updateResult"; uri; cid}
              )
        | Delete {collection; rkey; swap_record; _} ->
            let path = Format.sprintf "%s/%s" collection rkey in
            let%lwt cid = current_cid path in
            if cid = None || (swap_record <> None && swap_record <> cid) then
              error_invalid_swap "attempted to delete record %s with cid %s"
                path (cid_str cid) ;
            records := String_map.add path User_store.Remove !records ;
            let%lwt () =
              if Mist.Util.is_valid_mst_key path then (
                ops_rev :=
                  {action= `Delete; path; cid= None; prev= cid} :: !ops_rev ;
                let%lwt new_mst = Cached_mst.delete !mst path in
                mst := new_mst ;
                Lwt.return_unit )
              else
                (* it was never a part of the repo itself, see check_path *)
                Lwt.return_unit
            in
            Lwt.return
              (Delete {type'= "com.atproto.repo.applyWrites#deleteResult"}) )
      writes
  in
  Lwt.return
    { mst= !mst
    ; records= String_map.bindings !records
    ; ops= List.rev !ops_rev
    ; leaves= !leaves
    ; results }

(* the part of the repo that a commit event has to include *)
let commit_event_blocks {mst; ops; leaves; _} (commit_cid, commit_block) :
    bytes Lwt.t =
  let%lwt proof_blocks =
    List.map (fun ({path; _} : Sequencer.Types.commit_evt_op) -> path) ops
    |> Cached_mst.proof_for_keys mst mst.root
  in
  Block_map.merge proof_blocks leaves
  |> Block_map.entries |> Lwt_seq.of_list
  |> Lwt_seq.cons (commit_cid, commit_block)
  |> Car.blocks_to_stream commit_cid
  |> Car.collect_stream

(* tells the firehose about commits that it doesn't know of yet. needs the write
   lock, so that they stay in order. one can be announced twice if this is cut
   short, but consumers ignore a rev that they've already seen *)
let announce_commits t ds : unit Lwt.t =
  let%lwt events = User_store.list_pending_events t.db in
  Lwt_list.iter_s
    (fun (rev, data) ->
      let%lwt () =
        match Sequencer.Parse.parse_commit data with
        | Ok evt ->
            Sequencer.sequence_commit ds evt ~data |> Lwt.map ignore
        | Error e ->
            (* it could never be sent, and would be in the way of later ones *)
            Log.err (fun log ->
                log "skipping unreadable event for commit %s of %s: %s" rev
                  t.did e ) ;
            Lwt.return_unit
      in
      User_store.delete_pending_event t.db rev )
    events

(* the next write does this too, but that could take a while *)
let rec retry_announcing ?(delay = 1.) t ds : unit Lwt.t =
  let%lwt () = Lwt_unix.sleep delay in
  try%lwt
    User_store.with_write_lock t.db (fun () ->
        match%lwt Data_store.get_actor_by_identifier t.did ds with
        | Some {deactivated_at= None; _} ->
            announce_commits t ds
        | _ ->
            (* consumers were told to forget about the account. if it's activated
               again, this is up to the next write *)
            Lwt.return_unit )
  with _ -> retry_announcing ~delay:(Float.min 600. (delay *. 2.)) t ds

let announce_or_retry t ds : unit Lwt.t =
  try%lwt announce_commits t ds
  with exn ->
    Log.err (fun log ->
        log "commits of %s aren't in the firehose yet: %s" t.did
          (Printexc.to_string exn) ) ;
    Lwt.async (fun () -> retry_announcing t ds) ;
    Lwt.return_unit

(* the account could have been deleted or deactivated since the repo was loaded.
   needs the write lock *)
let assert_active ~did ds : unit Lwt.t =
  match%lwt Data_store.get_actor_by_identifier did ds with
  | Some {deactivated_at= None; _} ->
      Lwt.return_unit
  | Some _ ->
      Errors.invalid_request ~name:"RepoDeactivated"
        ("repository " ^ did ^ " is deactivated")
  | None ->
      Errors.invalid_request ~name:"RepoNotFound" "the account was deleted"

let check_active t ds : unit Lwt.t = assert_active ~did:t.did ds

(* signs the repo again, as it is, and then runs [f] before anything can be written
   to it. none if there's no repo *)
let renew_commit t (f : Cid.t * signed_commit * bytes -> 'a Lwt.t) :
    'a option Lwt.t =
  let%lwt ds = Data_store.connect () in
  with_write_lock t (fun () ->
      let%lwt () = check_active t ds in
      let%lwt () = announce_commits t ds in
      match%lwt User_store.get_commit t.db with
      | None ->
          Lwt.return_some None
      | Some (previous_cid, previous) ->
          let cid, commit, block =
            create_commit t ~previous:(Some previous) previous.data
          in
          if%lwt
            User_store.commit_changes t.db ~expected:(Some previous_cid)
              ~commit:(cid, block) ~blocks:[] ~records:[]
          then (
            t.commit <- Some (cid, commit) ;
            let%lwt result = f (cid, commit, block) in
            Lwt.return_some (Some result) )
          else Lwt.return_none )

(* like apply_writes, but [plan] decides what to write once nothing else can
   change the repo. it gets the cid of the current commit, and can run more than
   once. nothing is written if it returns an error *)
let apply_planned_writes (t : t)
    (plan : current_commit:Cid.t -> (repo_write list, 'e) Lwt_result.t)
    (swap_commit : Cid.t option) : (write_result, 'e) Lwt_result.t =
  let%lwt ds = Data_store.connect () in
  with_write_lock t (fun () ->
      let%lwt () = check_active t ds in
      (* events have to be in the same order as their commits *)
      let%lwt () = announce_commits t ds in
      let%lwt previous_cid, previous =
        match%lwt User_store.get_commit t.db with
        | Some commit ->
            Lwt.return commit
        | None ->
            failwith ("failed to retrieve commit for " ^ t.did)
      in
      ( match swap_commit with
      | Some cid when not (Cid.equal cid previous_cid) ->
          Errors.invalid_request ~name:"InvalidSwap"
            (Format.sprintf "swapCommit cid %s did not match last commit cid %s"
               (Cid.to_string cid)
               (Cid.to_string previous_cid) )
      | _ ->
          () ) ;
      match%lwt plan ~current_commit:previous_cid with
      | Error e ->
          Lwt.return_some (Error e)
      | Ok writes ->
          let%lwt ({mst; records; ops; results; _} as prepared) =
            prepare_writes t writes ~previous
          in
          let commit_cid, commit, commit_block =
            create_commit t ~previous:(Some previous) mst.root
          in
          let%lwt event_blocks =
            commit_event_blocks prepared (commit_cid, commit_block)
          in
          let event =
            Sequencer.encode_commit ~did:t.did ~commit:commit_cid
              ~rev:commit.rev ~blocks:event_blocks ~ops ~since:previous.rev
              ~prev_data:previous.data ()
          in
          let%lwt committed =
            User_store.commit_changes t.db ~expected:(Some previous_cid)
              ~commit:(commit_cid, commit_block)
              ~blocks:
                ( Cached_store.get_pending_writes mst.blockstore
                |> Block_map.entries )
              ~records ~event:(commit.rev, event)
          in
          if not committed then Lwt.return_none
          else (
            t.commit <- Some (commit_cid, commit) ;
            let%lwt () = announce_or_retry t ds in
            Lwt.return_some (Ok {commit= (commit_cid, commit); results}) ) )

type nothing = |

(* saves all of [writes], or none if any of them fail *)
let apply_writes (t : t) (writes : repo_write list) (swap_commit : Cid.t option)
    : write_result Lwt.t =
  match%lwt
    apply_planned_writes t
      (fun ~current_commit:_ -> Lwt.return_ok writes)
      swap_commit
  with
  | Ok result ->
      Lwt.return result
  | Error (_ : nothing) ->
      .

let load ?create ?(ensure_active = false) ?user_db ?reader did : t Lwt.t =
  let%lwt ds_conn = Data_store.connect () in
  let%lwt user_db =
    match user_db with
    | Some db ->
        Lwt.return db
    | None -> (
      try%lwt User_store.connect ?create did
      with Errors.InvalidRequestError _ -> raise User_store.repo_not_found )
  in
  let%lwt actor =
    match%lwt Data_store.get_actor_by_identifier did ds_conn with
    | Some actor when ensure_active = false || actor.deactivated_at = None ->
        Lwt.return actor
    | Some _ ->
        Errors.invalid_request ~name:"RepoDeactivated"
          ("repository " ^ did ^ " is deactivated")
    | None ->
        failwith ("failed to retrieve actor for " ^ did)
  in
  let key = Kleidos.parse_multikey_str actor.signing_key in
  let%lwt () =
    match reader with
    | Some reader ->
        Replaced_records.wait_for_writes reader
    | None ->
        Lwt.return_unit
  in
  let%lwt commit = User_store.get_commit user_db in
  Lwt.return {key; did; actor; db= user_db; reader; commit}

(* if the process stops right after a commit was saved, the firehose doesn't know
   of it yet, and it could be a long time until the account's next write *)
let announce_all_pending ds : unit Lwt.t =
  let announce did =
    if%lwt User_store.has_pending_events did then
      let%lwt t = load did in
      User_store.with_write_lock t.db (fun () ->
          let%lwt () = check_active t ds in
          announce_or_retry t ds )
  in
  let rec go cursor =
    match%lwt Data_store.list_actors_filtered ~cursor ~filter:"" ds with
    | [] ->
        Lwt.return_unit
    | actors ->
        let%lwt () =
          Lwt_list.iter_s
            (fun ({did; deactivated_at; _} : Data_store.Types.actor) ->
              if deactivated_at <> None then Lwt.return_unit
              else
                try%lwt announce did
                with exn ->
                  Log.err (fun log ->
                      log "failed to look for unannounced commits of %s: %s" did
                        (Printexc.to_string exn) ) ;
                  Lwt.return_unit )
            actors
        in
        go (List.nth actors (List.length actors - 1)).did
  in
  try%lwt go ""
  with exn ->
    Log.err (fun log ->
        log "failed to look for unannounced commits: %s"
          (Printexc.to_string exn) ) ;
    Lwt.return_unit

(* something that was part of the repo at an earlier commit isn't there anymore, which
   can happen while it's being imported *)
exception Commit_replaced

let () =
  Printexc.register_printer (function
    | Commit_replaced ->
        Some
          "something in the repo was replaced while it was read. if this keeps \
           happening, the repo can be damaged, and rebuild-mst can repair it"
    | _ ->
        None )

(* the block of a commit, from which the rest of the repo can be read *)
let get_commit_block ((cid, commit) : Cid.t * signed_commit) : bytes =
  let block = commit |> signed_commit_to_yojson |> Dag_cbor.encode_yojson in
  if Cid.create Dcbor block <> cid then
    failwith "commit does not match stored cid" ;
  block

(* for a block that belongs to the repo at [commit], but isn't in the database. if
   that's still the current commit, the repo is damaged. [log] is false if that's known
   already *)
let check_missing ?(log = true) t ~commit cid : unit Lwt.t =
  let%lwt current = User_store.get_commit t.db in
  let is_outdated =
    Option.fold t.reader ~none:false
      ~some:(fun (reader : Replaced_records.reader) -> reader.is_outdated )
  in
  match current with
  | Some (current, _) when Cid.equal current commit && not is_outdated ->
      if log then
        Log.err (fun log ->
            log "%s is missing from the repo of %s. rebuild-mst can repair it"
              (Cid.to_string cid) t.did ) ;
      Lwt.return_unit
  | _ ->
      Lwt.fail Commit_replaced

(* also finds the ones that were replaced since the repo was loaded, if it's loaded for
   a reader *)
let get_records_by_cids t cids : Block_map.t Lwt.t =
  let%lwt records = User_store.get_records_by_cids t.db cids in
  let records =
    List.fold_left
      (fun records (cid, data) -> Block_map.set cid data records)
      Block_map.empty records
  in
  let find_replaced records cid =
    if Block_map.has cid records then records
    else
      match Option.bind t.reader (fun r -> Replaced_records.find r cid) with
      | Some data ->
          Block_map.set cid data records
      | None ->
          records
  in
  Lwt.return (List.fold_left find_replaced records cids)

(* the repo of an active account as it is now, for reading all of it, however long that
   takes and whatever is written to it meanwhile. it's read with a connection of its
   own. the function that's returned as well has to be called at the end *)
let open_for_export did : (t * (unit -> unit Lwt.t)) Lwt.t =
  let reader = Replaced_records.start_reading did in
  let stop () = Replaced_records.stop_reading reader in
  match%lwt User_store.open_reader did with
  | user_db, close_db -> (
      let close () = stop () ; close_db () in
      match%lwt load did ~ensure_active:true ~user_db ~reader with
      | t ->
          Lwt.return (t, close)
      | exception exn ->
          let%lwt () = close () in
          Lwt.reraise exn )
  | exception exn ->
      stop () ; Lwt.reraise exn

(* the current commit of an active account's repo, and what proves that it has this
   record at [path], or nothing at all: the commit, the nodes of the tree from the root
   down, and the record *)
let prove_record did path : (Cid.t * (Cid.t * bytes) list) Lwt.t =
  let prove t =
    let commit_cid, commit =
      match t.commit with
      | Some commit ->
          commit
      | None ->
          failwith ("failed to retrieve commit for " ^ t.did)
    in
    let commit_block = get_commit_block (commit_cid, commit) in
    let is_missing cid =
      let%lwt () = check_missing t ~commit:commit_cid cid in
      failwith (Cid.to_string cid ^ " is missing from the repo of " ^ t.did)
    in
    match%lwt Mst.find_with_path {blockstore= t.db; root= commit.data} path with
    | None, nodes ->
        Lwt.return (commit_cid, (commit_cid, commit_block) :: nodes)
    | Some cid, nodes -> (
        let%lwt records = get_records_by_cids t [cid] in
        match Block_map.get cid records with
        | Some data ->
            Lwt.return
              (commit_cid, ((commit_cid, commit_block) :: nodes) @ [(cid, data)])
        | None ->
            is_missing cid )
    | exception Mist.Mst.Missing_node cid ->
        is_missing cid
  in
  let rec go attempts =
    let reader = Replaced_records.start_reading did in
    match%lwt
      Lwt.finalize
        (fun () ->
          let%lwt t = load did ~ensure_active:true ~reader in
          prove t )
        (fun () ->
          Replaced_records.stop_reading reader ;
          Lwt.return_unit )
    with
    | proof ->
        Lwt.return proof
    | exception Commit_replaced when attempts > 1 ->
        go (attempts - 1)
  in
  go 3

(* exports take turns to read the next blocks, but not to send them. queries in
   several threads at once slow each other down, and everything else that needs the
   database. two at once hardly do, and keep a slow disk busy enough *)
let export_turns = Lwt_pool.create 2 Lwt.return

(* in seconds. an export that needs longer goes on without a turn. otherwise a file
   that can't be read for a while would hold up all others *)
let max_export_turn = 1.

let with_export_turn f =
  let%lwt result =
    Lwt_pool.use export_turns (fun () ->
        let result = f () in
        let is_done =
          try%lwt Lwt.map ignore (Lwt.no_cancel result)
          with _ -> Lwt.return_unit
        in
        let%lwt () = Lwt.pick [is_done; Lwt_unix.sleep max_export_turn] in
        Lwt.return (fun () -> result) )
  in
  result ()

(* the stream fails with [Commit_replaced] if it can't go on. that isn't possible for a
   repo from [open_for_export], unless the account imports another one, or replaces so
   much of it that not all of that can be kept *)
let export_car t : Car.stream Lwt.t =
  let%lwt root, commit =
    match%lwt User_store.get_commit t.db with
    | Some (r, c) ->
        Lwt.return (r, c)
    | None ->
        failwith ("failed to retrieve commit for " ^ t.did)
  in
  let mst : Mst.t = {blockstore= t.db; root= commit.data} in
  let commit_block = get_commit_block (root, commit) in
  (* what's missing from a damaged repo is left out *)
  let on_missing =
    let is_first = ref true in
    fun cid ->
      let log = !is_first in
      is_first := false ;
      check_missing t ~log ~commit:root cid
  in
  (* the idea is to read ahead to collect record cids to reduce db calls to fetch records *)
  let batch_size = ref 25 in
  let ordered_stream = Mst.to_ordered_stream ~on_missing mst in
  (* read up to n items from stream, returning (items, remaining_stream) *)
  let rec read_ahead n stream acc =
    if n = 0 then Lwt.return (List.rev acc, stream)
    else
      match%lwt stream () with
      | Lwt_seq.Nil ->
          Lwt.return (List.rev acc, Lwt_seq.empty)
      | Lwt_seq.Cons (item, rest) ->
          read_ahead (n - 1) rest (item :: acc)
  in
  let leaf_cids_of items =
    List.filter_map (function Mist.Mst.Leaf cid -> Some cid | _ -> None) items
  in
  (* up to 100, unless the records are large *)
  let adjust_batch_size records =
    let bytes = Block_map.byte_size records in
    if bytes > 4_000_000 then batch_size := max 1 (!batch_size / 2)
    else if bytes < 1_000_000 then batch_size := min 100 (!batch_size * 2)
  in
  (* state: (buffer of items to yield, cache of fetched records, remaining stream) *)
  let blocks_stream : (Cid.t * bytes) Lwt_seq.t =
    let rec step (buffer, cache, stream) =
      match (buffer : Mist.Mst.ordered_item list) with
      | [] -> (
          (* buffer empty, try to read more *)
          let%lwt items, stream', records =
            with_export_turn (fun () ->
                (* or those who are waiting for the connection would never get it *)
                let%lwt () = Lwt.pause () in
                let%lwt items, stream' = read_ahead !batch_size stream [] in
                (* batch fetch all leaf records in this chunk *)
                let%lwt records = get_records_by_cids t (leaf_cids_of items) in
                Lwt.return (items, stream', records) )
          in
          match items with
          | [] ->
              Lwt.return_none
          | _ ->
              adjust_batch_size records ;
              step (items, records, stream') )
      | Node (cid, data) :: rest ->
          Lwt.return_some ((cid, data), (rest, cache, stream))
      | Leaf cid :: rest -> (
        match Block_map.get cid cache with
        | Some data ->
            Lwt.return_some ((cid, data), (rest, cache, stream))
        | None ->
            let%lwt () = on_missing cid in
            step (rest, cache, stream) )
    in
    Lwt_seq.unfold_lwt step ([], Block_map.empty, ordered_stream)
  in
  let all_blocks = Lwt_seq.cons (root, commit_block) blocks_stream in
  Lwt.return @@ Car.blocks_to_stream root all_blocks

(* the keys that a repo that's being imported can be signed with *)
type signing_keys =
  { current: Kleidos.key
  ; earlier: unit -> Kleidos.key list Lwt.t
        (** only looked up if it isn't signed with the current one *) }

(* the keys couldn't be looked up, which says nothing about the repo *)
exception Keys_unavailable of string

let published_signing_keys did : signing_keys Lwt.t =
  let%lwt did_doc =
    match%lwt Id_resolver.Did.resolve ~skip_cache:true did with
    | Ok doc ->
        Lwt.return doc
    | Error e ->
        Lwt.fail (Keys_unavailable ("could not resolve commit signer: " ^ e))
  in
  let current =
    match Id_resolver.Did.Document.get_verification_key did_doc "#atproto" with
    | Some key ->
        Kleidos.parse_multikey_str key
    | None ->
        failwith "DID document is missing the atproto signing key"
  in
  let earlier () =
    if not (String.starts_with ~prefix:"did:plc:" did) then Lwt.return []
    else
      match%lwt Plc.get_signing_keys did with
      | Ok keys ->
          List.filter_map
            (fun key ->
              try Some (Kleidos.parse_multikey_str key) with _ -> None )
            keys
          |> Lwt.return
      | Error e ->
          Lwt.fail
            (Keys_unavailable ("could not look up earlier signing keys: " ^ e))
  in
  Lwt.return {current; earlier}

(* some refs are to blobs that are only linked to, see User_store.backfill_blob_refs.
   adds the ones to any of [blobs], and returns the blobs that nothing links to *)
let add_linked_blobs ~records blobs conn : Cid.Set.t Lwt.t =
  let open Util.Syntax in
  if Cid.Set.is_empty blobs then Lwt.return blobs
  else
    let seen = ref 0 in
    let%lwt links =
      Lwt_list.fold_left_s
        (fun links (path, _, data, _) ->
          incr seen ;
          let%lwt () =
            if !seen mod 256 = 0 then Lwt.pause () else Lwt.return_unit
          in
          User_store.find_raw_cids data
          |> Cid.Set.inter blobs |> Cid.Set.elements
          |> List.map (fun cid -> (path, cid))
          |> Fun.flip List.rev_append links
          |> Lwt.return )
        [] records
    in
    let$! () = User_store.Bulk.put_blob_refs ~only_uploaded:true links conn in
    Lwt.return (Cid.Set.diff blobs (Cid.Set.of_list (List.map snd links)))

(* [before_replacing] can refuse the new repo by raising. nothing else can write to
   the account's repo while it runs, or between that and replacing it *)
let import_car ?(signing_keys = published_signing_keys)
    ?(before_replacing = fun ~record_count:_ _ -> Lwt.return_unit) t
    (stream : Car.stream) : (t, exn) Lwt_result.t =
  let open Util.Syntax in
  try%lwt
    Util.Turns.(with_turn imports) ~owner:t.did
    @@ fun turn ->
    let while_waiting f = Util.Turns.while_waiting turn f in
    let%lwt roots, blocks_seq =
      Util.Turns.while_reading turn stream |> Car.read_car_stream
    in
    let root =
      match roots with
      | [root] ->
          root
      | _ ->
          failwith "invalid number of roots"
    in
    (* collect all blocks into a map *)
    let blocks_seen = ref 0 in
    let%lwt all_blocks =
      Lwt_seq.fold_left_s
        (fun acc (cid, block) ->
          incr blocks_seen ;
          let%lwt () =
            if !blocks_seen mod 256 = 0 then Lwt.pause () else Lwt.return_unit
          in
          let ({codec; _} : Cid.t) = cid in
          let actual = Cid.create codec block in
          if not (Cid.equal actual cid) then
            failwith ("CAR block does not match cid " ^ Cid.to_string cid) ;
          Lwt.return (Block_map.set cid block acc) )
        Block_map.empty blocks_seq
    in
    (* parse commit block *)
    let commit_bytes =
      match Block_map.get root all_blocks with
      | Some b ->
          b
      | None ->
          failwith "commit block not found in CAR"
    in
    let commit =
      match
        commit_bytes |> Dag_cbor.decode_to_yojson |> signed_commit_of_yojson
      with
      | Ok c ->
          c
      | Error e ->
          failwith ("invalid commit: " ^ e)
    in
    if commit.did <> t.did then failwith "did does not match commit did" ;
    if commit.version <> 3 then failwith "unsupported repository commit version" ;
    (* A CAR can be internally hash-consistent while still being forged. Verify
       the signed root commit against the account's current atproto key before
       any imported data is committed to local storage. *)
    let%lwt keys = while_waiting (fun () -> signing_keys commit.did) in
    let is_signed_with public_key commit =
      try verify_commit_signature ~public_key commit with _ -> false
    in
    let has_current_signature = is_signed_with keys.current commit in
    let%lwt is_valid =
      if has_current_signature then Lwt.return_true
      else
        (* moving an account changes its key, but the repo is only signed again
           by the next write. so if there hasn't been one since the last move,
           this is signed with an earlier key *)
        while_waiting keys.earlier
        |> Lwt.map (List.exists (fun key -> is_signed_with key commit))
    in
    if not is_valid then failwith "repository commit signature is invalid" ;
    let mst_blocks, leaves =
      Mist.Mst.blocks_and_leaves_from_blocks ~strict:true all_blocks commit.data
    in
    (* collect record data for insert *)
    let records_seen = ref 0 in
    let%lwt record_data, blob_refs =
      Lwt_list.fold_left_s
        (fun (acc_data, acc_refs) (path, cid) ->
          incr records_seen ;
          let%lwt () =
            if !records_seen mod 256 = 0 then Lwt.pause () else Lwt.return_unit
          in
          match Block_map.get cid all_blocks with
          | Some data ->
              (* the commit can be ahead of the clock *)
              let since = max (Tid.now ()) commit.rev in
              let record = Lex.of_cbor data in
              let record_refs =
                Util.find_blob_refs record
                |> List.map (fun (br : Mist.Blob_ref.t) -> (path, br.ref))
              in
              Lwt.return
                ( (path, cid, data, since) :: acc_data
                , List.rev_append record_refs acc_refs )
          | None ->
              failwith ("missing record block: " ^ Cid.to_string cid) )
        ([], []) leaves
    in
    let record_data = List.rev record_data in
    (* a copy from before the account moved here can only be missing what was written
       since. if the account lives somewhere else, what's here is the older one *)
    let lives_here =
      Kleidos.(
        pubkey_to_did_key keys.current = pubkey_to_did_key (derive_pubkey t.key) )
    in
    let compare_rev current_bytes =
      match
        current_bytes |> Dag_cbor.decode_to_yojson |> signed_commit_of_yojson
      with
      | Ok current ->
          String.compare commit.rev current.rev
      | Error _ | (exception _) ->
          0
    in
    let is_older_than current_bytes =
      (not has_current_signature) && lives_here && compare_rev current_bytes < 0
    in
    let is_active = t.actor.deactivated_at = None in
    let is_outdated = ref false in
    let%lwt () =
      User_store.with_write_lock t.db (fun () ->
          let%lwt () =
            before_replacing ~record_count:(List.length record_data) commit
          in
          let%lwt () =
            Replaced_records.while_writing t.did
            @@ fun ~keep:_ ->
            Util.Sqlite.use_pool ~timeout:600. t.db.db (fun conn ->
                Util.Sqlite.transact ~immediate:true conn (fun () ->
                    (* reading the stream can take minutes, so what's here is
                       only known now that nothing else can change it *)
                    let$! current = User_store.Queries.get_commit conn in
                    let$! record_count =
                      User_store.Queries.count_records () conn
                    in
                    match current with
                    (* a new account starts with an empty repo, which is fine to
                       replace *)
                    | Some (_, data) when record_count > 0 && is_older_than data
                      ->
                        is_outdated := true ;
                        Lwt.return_ok ()
                    | _ ->
                        let$! old_blobs =
                          User_store.Queries.list_referenced_blobs conn
                        in
                        let$! _ =
                          User_store.Queries.put_commit root commit_bytes conn
                        in
                        Replaced_records.replace_all t.did ;
                        let$! () = User_store.Queries.clear_mst conn in
                        let$! () = User_store.Bulk.put_blocks mst_blocks conn in
                        let$! () =
                          [%rapper execute {sql| DELETE FROM records |sql}]
                            () conn
                        in
                        let$! () =
                          User_store.Bulk.put_records record_data conn
                        in
                        let$! () =
                          User_store.Bulk.put_blob_refs blob_refs conn
                        in
                        let old_blobs = Cid.Set.of_list old_blobs in
                        let dropped =
                          Cid.Set.diff old_blobs
                            (Cid.Set.of_list (List.map snd blob_refs))
                        in
                        let$! unused =
                          User_store.Queries.list_unused_blobs conn
                        in
                        let%lwt unused =
                          add_linked_blobs ~records:record_data
                            (Cid.Set.union dropped (Cid.Set.of_list unused))
                            conn
                        in
                        (* an older copy doesn't say that anything was deleted, and
                           a newer one can still replace it. neither does one from
                           a host that the account has left, unless it isn't active
                           here yet *)
                        let is_newer =
                          ( has_current_signature || (not lives_here)
                          || not is_active )
                          && Option.fold current ~none:false
                               ~some:(fun (_, data) -> compare_rev data > 0 )
                        in
                        let%lwt () =
                          if is_newer then
                            User_store.add_dropped_blobs
                              (Cid.Set.elements (Cid.Set.inter dropped unused))
                              conn
                          else Lwt.return_unit
                        in
                        (* here already, so that nothing's left if the server
                           stops right after this *)
                        let%lwt () =
                          if is_active then
                            User_store.delete_dropped_blobs_in_transaction conn
                          else Lwt.return_unit
                        in
                        Lwt.return_ok () ) )
          in
          if !is_outdated then
            failwith "this repository is older than the one that's already here" ;
          t.commit <- Some (root, commit) ;
          Lwt.return_unit )
    in
    User_store.tidy_blobs ~all:true t.db ;
    Lwt.return_ok t
  with exn -> Lwt.return_error exn

let rebuild_mst t : (Cid.t * signed_commit, exn) Lwt_result.t =
  Lwt_result.catch (fun () ->
      with_write_lock t (fun () ->
          let%lwt previous = User_store.get_commit t.db in
          let%lwt record_cids, invalid =
            User_store.get_all_record_cids t.db
            |> Lwt.map
                 (List.partition (fun (path, _) ->
                      Mist.Util.is_valid_mst_key path ) )
          in
          List.iter
            (fun (path, _) ->
              Logs.warn (fun m ->
                  m "skipping record with invalid path %S" path ) )
            invalid ;
          Logs.info (fun m ->
              m "rebuilding MST from %d records" (List.length record_cids) ) ;
          let store = Cached_store.create t.db in
          let%lwt {root; _} = Cached_mst.of_assoc store record_cids in
          Logs.info (fun m ->
              m "built new MST with root %s" (Cid.to_string root) ) ;
          let cid, commit, block =
            create_commit t ~previous:(Option.map snd previous) root
          in
          if%lwt
            User_store.commit_changes t.db ~replace_mst:true
              ~expected:(Option.map fst previous) ~commit:(cid, block)
              ~blocks:
                (Block_map.entries (Cached_store.get_pending_writes store))
              ~records:[]
          then (
            t.commit <- Some (cid, commit) ;
            Logs.info (fun m ->
                m "inserted new commit %s with rev %s" (Cid.to_string cid)
                  commit.rev ) ;
            Lwt.return_some (cid, commit) )
          else Lwt.return_none ) )
