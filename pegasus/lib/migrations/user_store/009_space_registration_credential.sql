-- the id of the credential that an app got when it last registered. once that's
-- revoked, the app isn't notified anymore
ALTER TABLE space_registration ADD COLUMN credential_id TEXT NOT NULL DEFAULT '';
