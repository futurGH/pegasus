-- an account that was deleted can come back with the same did, for example when it
-- moves here again. it's a new account then, with its own sessions
CREATE TRIGGER delete_sessions
AFTER DELETE ON actors
BEGIN
  DELETE FROM oauth_tokens WHERE did = OLD.did;
  DELETE FROM oauth_codes WHERE authorized_by = OLD.did;
  DELETE FROM pending_2fa WHERE did = OLD.did;
END;

-- requests can still add some while an account is being deleted
CREATE TRIGGER delete_earlier_sessions
AFTER INSERT ON actors
BEGIN
  DELETE FROM oauth_tokens WHERE did = NEW.did;
  DELETE FROM oauth_codes WHERE authorized_by = NEW.did;
  DELETE FROM pending_2fa WHERE did = NEW.did;
  DELETE FROM email_codes WHERE did = NEW.did;
END;

-- the same for accounts that were deleted before there were triggers. sessions expire
-- 365 days after they were created. if an account seems to have been created in the
-- future, the clock was wrong, so this can't tell
DELETE FROM oauth_tokens
WHERE NOT EXISTS (
  SELECT 1 FROM actors
  WHERE actors.did = oauth_tokens.did
    AND (
      actors.created_at <= oauth_tokens.session_expires_at - 31536000000
      OR actors.created_at > unixepoch() * 1000
    )
);

-- the website's cookies didn't always say when an account was created. 1 for accounts
-- that can have such cookies: the ones that are already here, and the ones that an
-- older version adds
ALTER TABLE actors ADD COLUMN has_older_cookies INTEGER NOT NULL DEFAULT 1;
