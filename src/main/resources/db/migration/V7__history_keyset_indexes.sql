-- Support keyset pagination (ORDER BY created_at DESC, id DESC) on the history endpoints
CREATE INDEX idx_deliveries_created_at_id ON deliveries (created_at DESC, id DESC);
CREATE INDEX idx_dead_letters_created_at_id ON dead_letters (created_at DESC, id DESC);
