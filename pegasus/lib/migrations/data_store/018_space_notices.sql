-- what others still have to be told about spaces. did is the account that a notice is
-- from. there are two kinds of them:
-- repo: its repo in someone else's space changed, for the space's authority. endpoint
--   and token are empty then
-- deleted, expired: its space was deleted, or an app's registration for it expired, for
--   the app at endpoint. space_rev is what the space was at when an app's registration
--   expired
-- recipient is the host that it goes to, or the authority's did if that isn't known, or
-- if it's this server.
-- there's only one for each recipient, and a newer one replaces it. version tells
-- whether that happened while it was being sent
CREATE TABLE IF NOT EXISTS space_notice (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  did TEXT NOT NULL REFERENCES actors(did) ON DELETE CASCADE,
  space TEXT NOT NULL,
  endpoint TEXT NOT NULL DEFAULT '',
  token TEXT NOT NULL DEFAULT '',
  recipient TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('repo', 'deleted', 'expired')),
  space_rev TEXT,
  version INTEGER NOT NULL DEFAULT 1,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL,
  expires_at INTEGER NOT NULL,
  UNIQUE (did, space, endpoint, token),
  CHECK ((endpoint = '') = (kind = 'repo')),
  CHECK ((space_rev IS NOT NULL) = (kind = 'expired'))
);

CREATE INDEX IF NOT EXISTS space_notice_next_attempt_at_idx
  ON space_notice(next_attempt_at);
