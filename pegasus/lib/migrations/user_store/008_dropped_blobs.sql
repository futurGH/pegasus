-- blobs that lost their last record when the repo was replaced by a newer copy. an
-- account that's being moved here still needs them if the move is cancelled, so
-- they're only deleted once it's active, unless something uses them again by then
CREATE TABLE IF NOT EXISTS dropped_blob (
  cid TEXT PRIMARY KEY
) WITHOUT ROWID;
