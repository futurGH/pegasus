-- progress of adding #atproto_kem to the did documents of accounts that were
-- created without it. only has the accounts this was asked for.
-- next_attempt_at is null once there's nothing left to do
CREATE TABLE IF NOT EXISTS kem_publication (
  did TEXT PRIMARY KEY REFERENCES actors(did) ON DELETE CASCADE,
  state TEXT NOT NULL,
  detail TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER,
  updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS kem_publication_next_attempt_idx
  ON kem_publication(next_attempt_at) WHERE next_attempt_at IS NOT NULL;
