-- null if the blob isn't in s3, or is at its public path there
ALTER TABLE blobs ADD COLUMN s3_key TEXT;

CREATE INDEX IF NOT EXISTS blobs_s3_key_idx ON blobs (cid)
WHERE s3_key IS NOT NULL;

-- files to delete, unless a blob's row says that it's there. a file is added here
-- before it's written, and removed in the transaction that starts to use it, so
-- that a crash can't leave one behind. s3_key is empty rather than null, since
-- it's part of the key
CREATE TABLE IF NOT EXISTS unused_file (
  cid TEXT NOT NULL,
  storage TEXT NOT NULL,
  s3_key TEXT NOT NULL,
  delete_after INTEGER NOT NULL,
  -- while it's being deleted, which can still happen for a while if the server
  -- stopped or lost its connection
  claimed_until INTEGER NOT NULL DEFAULT 0,
  attempts INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (cid, storage, s3_key)
) WITHOUT ROWID;

-- has a row in backups of accounts with files in s3. the server could have moved
-- those files since, or started to use one again, and the backup can be tried out
-- next to it. so files in s3 aren't moved or deleted until migrate-blobs was used
CREATE TABLE IF NOT EXISTS backup_mark (
  id INTEGER PRIMARY KEY CHECK (id = 1)
);
