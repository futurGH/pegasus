-- how the app is recognized: "none" if it doesn't have a key, or else which key it has used.
-- null if this was added by an older version
ALTER TABLE oauth_requests ADD COLUMN client_auth TEXT;
ALTER TABLE oauth_tokens ADD COLUMN client_auth TEXT;
