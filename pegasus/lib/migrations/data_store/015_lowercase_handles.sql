-- handles are looked up in lower case
UPDATE OR IGNORE actors SET handle = lower(handle) WHERE handle <> lower(handle);
