-- what was shown when a request was to be authorized, and which account it was
-- shown to
ALTER TABLE oauth_codes ADD COLUMN scope TEXT;
ALTER TABLE oauth_codes ADD COLUMN shown_to TEXT;
