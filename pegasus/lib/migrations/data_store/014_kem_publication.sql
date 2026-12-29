-- progress of adding #atproto_kem to the did documents of accounts that were
-- created without it. only has the accounts this was asked for.
-- next_attempt_at is null once there's nothing left to do.
-- restore is 1 if an admin wants a key back that was removed from the document, until
-- that has been submitted once
CREATE TABLE IF NOT EXISTS kem_publication (
  did TEXT PRIMARY KEY REFERENCES actors(did) ON DELETE CASCADE,
  state TEXT NOT NULL,
  detail TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER,
  restore INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS kem_publication_next_attempt_idx
  ON kem_publication(next_attempt_at) WHERE next_attempt_at IS NOT NULL;

-- accounts whose owner was given a signed operation. it stops working once there's
-- another one, so none is made before the time in held_until
CREATE TABLE IF NOT EXISTS plc_operation_holds (
  did TEXT PRIMARY KEY REFERENCES actors(did) ON DELETE CASCADE,
  held_until INTEGER NOT NULL
);
