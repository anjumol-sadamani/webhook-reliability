-- Per-tenant API keys. Only the SHA-256 hash is stored; the plaintext key is shown once at registration.
-- Nullable: tenants registered before this migration have no key until one is issued.
ALTER TABLE tenants ADD COLUMN api_key_hash TEXT;
CREATE UNIQUE INDEX idx_tenants_api_key_hash ON tenants (api_key_hash) WHERE api_key_hash IS NOT NULL;
