-- private half of the account's #atproto_kem key, as a multikey.
-- null for accounts created before the key was introduced
ALTER TABLE actors ADD COLUMN kem_key TEXT;
