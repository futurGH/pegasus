-- an account that was deleted can come back with the same did, for example when it
-- moves here again. it's a new account then, with its own sessions
CREATE TRIGGER delete_sessions
AFTER DELETE ON actors
BEGIN
  DELETE FROM oauth_tokens WHERE did = OLD.did;
  DELETE FROM oauth_codes WHERE authorized_by = OLD.did;
  DELETE FROM pending_2fa WHERE did = OLD.did;
END;

-- what was added by a request that had started before the account was deleted
CREATE TRIGGER delete_earlier_sessions
AFTER INSERT ON actors
BEGIN
  DELETE FROM oauth_tokens WHERE did = NEW.did;
  DELETE FROM oauth_codes WHERE authorized_by = NEW.did;
  DELETE FROM pending_2fa WHERE did = NEW.did;
  DELETE FROM email_codes WHERE did = NEW.did;
END;

-- the same for accounts that were deleted before there were triggers. sessions expire
-- 365 days after they were created
DELETE FROM oauth_tokens
WHERE NOT EXISTS (
  SELECT 1 FROM actors
  WHERE actors.did = oauth_tokens.did
    AND actors.created_at <= oauth_tokens.session_expires_at - 31536000000
);

-- the website's cookies didn't always say which account they're for. 1 for accounts
-- that can have such cookies, because they were already here
ALTER TABLE actors ADD COLUMN has_older_cookies INTEGER NOT NULL DEFAULT 0;
UPDATE actors SET has_older_cookies = 1;
