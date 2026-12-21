-- BUG-094: provider-level custom HTTP headers (encrypted at rest, same
-- AES-256-GCM scheme as api_key_encrypted). NULL = no custom headers.
ALTER TABLE providers ADD COLUMN extra_headers_encrypted TEXT;
