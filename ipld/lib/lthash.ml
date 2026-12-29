(* LtHash, a homomorphic set hash: https://eprint.iacr.org/2019/227

   each element expands to 1024 little-endian 16-bit lanes, which are summed
   into the state mod 2^16. addition and subtraction commute, so the state
   depends only on the current set and not on the order it was built in *)

let state_length = 2048

(* the state itself, which is mutated in place *)
type t = bytes

let create () : t = Bytes.make state_length '\000'

(* resumes from a persisted state *)
let of_state state : (t, string) result =
  if Bytes.length state = state_length then Ok (Bytes.copy state)
  else
    Error
      (Printf.sprintf "LtHash state must be %d bytes, got %d" state_length
         (Bytes.length state) )

(* the full state, for persistence *)
let to_state (t : t) : bytes = Bytes.copy t

let expand element =
  Digestif.BLAKE3.(get_xof (feed_string (init ()) element) state_length)

let combine op (t : t) element =
  let expanded = expand element in
  for i = 0 to (state_length / 2) - 1 do
    let offset = i * 2 in
    let lane =
      op (Bytes.get_uint16_le t offset) (String.get_uint16_le expanded offset)
    in
    (* only the low 16 bits are kept, which is the wraparound we want *)
    Bytes.set_uint16_le t offset (lane land 0xffff)
  done

(* this is a multiset: adding an element twice counts it twice, and removing one
   that isn't present doesn't fail. callers must keep track of what's in it *)
let add = combine ( + )

let remove = combine ( - )

let digest_length = 32

(* what commits carry *)
let digest (t : t) : bytes =
  Digestif.SHA256.(digest_bytes t |> to_raw_string) |> Bytes.of_string

let equal : t -> t -> bool = Bytes.equal

let is_empty t = equal t (create ())

(* the element that a record contributes to its repo's hash *)
let record_element ~collection ~rkey cid =
  String.concat "/" [collection; rkey; Cid.to_string cid]
