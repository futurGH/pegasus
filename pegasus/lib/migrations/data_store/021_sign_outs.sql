-- when everyone was signed out of the account last, for example with a new password. null
-- if that never happened
ALTER TABLE actors ADD COLUMN signed_out_at INTEGER;

DROP TRIGGER end_sessions;

-- versions from before this column change created_at instead, which only counts without
-- a signed_out_at
CREATE TRIGGER end_sessions
AFTER UPDATE OF signed_out_at, created_at ON actors
BEGIN
  UPDATE actors SET signed_out_at = NULL
  WHERE did = NEW.did AND NEW.created_at <> OLD.created_at;
  DELETE FROM oauth_tokens WHERE did = NEW.did;
  DELETE FROM oauth_codes WHERE authorized_by = NEW.did;
  DELETE FROM pending_2fa WHERE did = NEW.did;
  DELETE FROM email_codes WHERE did = NEW.did;
END;
