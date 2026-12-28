-- replaces auth_code and auth_code_expires_at in actors
CREATE TABLE email_codes (
  did TEXT NOT NULL,
  purpose TEXT NOT NULL,
  code TEXT NOT NULL,
  expires_at INTEGER NOT NULL,
  PRIMARY KEY (did, purpose)
);

CREATE TRIGGER delete_email_codes
AFTER DELETE ON actors
BEGIN
  DELETE FROM email_codes WHERE did = OLD.did;
END;

-- addresses are looked up in lower case
UPDATE OR IGNORE actors SET email = lower(email) WHERE email <> lower(email);
