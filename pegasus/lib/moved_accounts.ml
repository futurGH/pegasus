(* what the migration page said last about accounts that were just moved here, by their dids.
   a browser doesn't always get that answer, for example if someone loads the page again
   before it's there *)

type ending =
  { blobs_failed: int
  ; old_account_deactivated: bool
  ; old_account_deactivation_error: string option
  ; old_account_kept: bool
  ; notices: string list }

let max_age = Util.Time.hour

let endings : ending Ttl_cache.String_cache.t =
  Ttl_cache.String_cache.create ~capacity:1000 max_age ()

let remember did ending = Ttl_cache.String_cache.set endings did ending

let find did = Ttl_cache.String_cache.get endings did

(* if the account moves here again after this, that's another move *)
let forget did = Ttl_cache.String_cache.remove endings did
