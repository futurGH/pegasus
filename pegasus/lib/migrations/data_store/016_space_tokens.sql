-- tokens for spaces that can only be used once, until they've expired. key is a hash
-- of what identifies the token. times are in seconds, like the ones in tokens
CREATE TABLE IF NOT EXISTS space_used_token (
  key TEXT PRIMARY KEY,
  expires_at INTEGER NOT NULL
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS space_used_token_expires_at_idx
  ON space_used_token(expires_at);

-- credentials that a space's authority doesn't want to be accepted anymore, until
-- they would have expired. jti is the credential's id
CREATE TABLE IF NOT EXISTS space_revoked_credential (
  space TEXT NOT NULL,
  jti TEXT NOT NULL,
  expires_at INTEGER NOT NULL,
  PRIMARY KEY (space, jti)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS space_revoked_credential_expires_at_idx
  ON space_revoked_credential(expires_at);
