-- Rename sources table to tenants with improved field names

-- Rename the table
ALTER TABLE sources RENAME TO tenants;

-- Rename columns for clarity
ALTER TABLE tenants RENAME COLUMN event_id_source TO idempotency_key_from;
ALTER TABLE tenants RENAME COLUMN event_id_path TO idempotency_key_path;
ALTER TABLE tenants RENAME COLUMN destination_url TO webhook_url;

-- Update the check constraint
ALTER TABLE tenants DROP CONSTRAINT sources_event_id_source_check;
ALTER TABLE tenants ADD CONSTRAINT tenants_idempotency_key_from_check
    CHECK (idempotency_key_from IN ('BODY', 'HEADER'));

-- Rename foreign key column in events table
ALTER TABLE events RENAME COLUMN source_id TO tenant_id;

-- Update unique constraint name (optional but cleaner)
ALTER INDEX events_source_id_idempotency_key_key RENAME TO events_tenant_id_idempotency_key_key;