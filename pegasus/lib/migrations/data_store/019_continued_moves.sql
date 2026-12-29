-- 0 for an account that's moving here, until its did has pointed here. if it's moved here
-- again before that, with another password, the move starts over
ALTER TABLE actors ADD COLUMN identity_confirmed INTEGER NOT NULL DEFAULT 1;

-- what someone was signed in with is older than the account, see Data_store.end_sessions
CREATE TRIGGER end_sessions
AFTER UPDATE OF created_at ON actors
BEGIN
  DELETE FROM oauth_tokens WHERE did = NEW.did;
  DELETE FROM oauth_codes WHERE authorized_by = NEW.did;
  DELETE FROM pending_2fa WHERE did = NEW.did;
  DELETE FROM email_codes WHERE did = NEW.did;
END;
