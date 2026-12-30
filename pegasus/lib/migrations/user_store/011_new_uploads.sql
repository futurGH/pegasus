-- files that were uploaded for a record that hasn't been made yet. another record can be
-- using the same file already, and the file has to stay here when that one is deleted
CREATE TABLE IF NOT EXISTS new_upload (
  cid TEXT NOT NULL PRIMARY KEY REFERENCES blobs(cid) ON DELETE CASCADE,
  -- how many times it was uploaded, less the records that started to use it since
  uploads INTEGER NOT NULL,
  -- the last time
  uploaded_at INTEGER NOT NULL,
  -- whether it's only here because of this, now that the last record that used it is gone
  is_dropped INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS new_upload_is_dropped_uploaded_at_idx
ON new_upload (is_dropped, uploaded_at);
