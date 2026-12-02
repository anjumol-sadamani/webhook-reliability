-- Fix dead_letters reason constraint to match Java code
-- SOURCE_NOT_FOUND was renamed to TENANT_NOT_FOUND, and INFRASTRUCTURE_ERROR was added

ALTER TABLE dead_letters DROP CONSTRAINT dead_letters_reason_check;
ALTER TABLE dead_letters ADD CONSTRAINT dead_letters_reason_check
    CHECK (reason IN ('DESERIALIZATION', 'MAX_RETRIES_EXCEEDED', 'TENANT_NOT_FOUND', 'INFRASTRUCTURE_ERROR'));

-- Update any existing rows (unlikely, but safe)
UPDATE dead_letters SET reason = 'TENANT_NOT_FOUND' WHERE reason = 'SOURCE_NOT_FOUND';