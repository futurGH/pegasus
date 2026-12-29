-- the spaces that this account is the authority for. a deleted one stays, without
-- its policy, for as long as apps still have to be told that it's gone
CREATE TABLE IF NOT EXISTS space (
  uri TEXT NOT NULL PRIMARY KEY,
  policy TEXT,
  created_at INTEGER NOT NULL,
  deleted_at INTEGER,
  CHECK ((policy IS NULL) = (deleted_at IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS space_member (
  space TEXT NOT NULL REFERENCES space(uri) ON DELETE CASCADE,
  did TEXT NOT NULL,
  can_read INTEGER NOT NULL,
  can_write INTEGER NOT NULL,
  PRIMARY KEY (space, did)
) WITHOUT ROWID;

-- the latest state of every repo in a space, as far as its authority knows. a
-- removed writer stays for a while, so that apps can find out about it
CREATE TABLE IF NOT EXISTS space_writer (
  space TEXT NOT NULL REFERENCES space(uri) ON DELETE CASCADE,
  did TEXT NOT NULL,
  space_rev TEXT NOT NULL,
  repo_rev TEXT NOT NULL,
  data BLOB NOT NULL,
  removed_at INTEGER,
  PRIMARY KEY (space, did)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS space_writer_space_rev_idx
ON space_writer (space, space_rev);

-- apps to notify when something in a space changes
CREATE TABLE IF NOT EXISTS space_registration (
  space TEXT NOT NULL REFERENCES space(uri) ON DELETE CASCADE,
  endpoint TEXT NOT NULL,
  token TEXT NOT NULL,
  expires_at INTEGER NOT NULL,
  expiry_notified INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (space, endpoint, token)
) WITHOUT ROWID;

-- this account's own repo in each space it has written to, whoever the space
-- belongs to. hash is the lthash state of everything in space_record
CREATE TABLE IF NOT EXISTS space_repo (
  space TEXT NOT NULL PRIMARY KEY,
  rev TEXT NOT NULL,
  hash BLOB NOT NULL CHECK (length(hash) = 2048)
);

-- path is the collection and rkey, like in records. a repo is exported in the
-- order of its paths, which isn't the same as ordering by collection and rkey
CREATE TABLE IF NOT EXISTS space_record (
  space TEXT NOT NULL REFERENCES space_repo(space) ON DELETE CASCADE,
  path TEXT NOT NULL,
  cid TEXT NOT NULL,
  data BLOB NOT NULL,
  rev TEXT NOT NULL,
  indexed_at INTEGER NOT NULL,
  PRIMARY KEY (space, path)
);

CREATE TABLE IF NOT EXISTS space_record_blob (
  space TEXT NOT NULL,
  path TEXT NOT NULL,
  blob_cid TEXT NOT NULL,
  PRIMARY KEY (space, path, blob_cid),
  FOREIGN KEY (space, path) REFERENCES space_record(space, path)
    ON DELETE CASCADE
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS space_record_blob_blob_cid_idx
ON space_record_blob (blob_cid);

CREATE INDEX IF NOT EXISTS space_record_blob_space_blob_cid_idx
ON space_record_blob (space, blob_cid);

-- what each batch of writes changed, for apps that only need what's new. cid is
-- null for a deleted record, and prev for a new one
CREATE TABLE IF NOT EXISTS space_op (
  space TEXT NOT NULL REFERENCES space_repo(space) ON DELETE CASCADE,
  rev TEXT NOT NULL,
  idx INTEGER NOT NULL,
  path TEXT NOT NULL,
  cid TEXT,
  prev TEXT,
  PRIMARY KEY (space, rev, idx),
  CHECK (cid IS NOT NULL OR prev IS NOT NULL)
) WITHOUT ROWID;
