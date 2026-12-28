-- what a reserved key is for: 'signing' or 'kem'
ALTER TABLE reserved_keys ADD COLUMN purpose TEXT NOT NULL DEFAULT 'signing';

-- simultaneous requests could reserve several keys for the same did. the others
-- are kept, since they were given out too
UPDATE reserved_keys SET did = NULL
WHERE did = '' OR rowid NOT IN (
  SELECT MIN(rowid) FROM reserved_keys GROUP BY did
);

DROP INDEX IF EXISTS reserved_keys_did_idx;
CREATE UNIQUE INDEX reserved_keys_did_purpose_idx ON reserved_keys (did, purpose);
