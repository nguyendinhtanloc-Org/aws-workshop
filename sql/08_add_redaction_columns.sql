-- Redaction migration for existing Silver orders tables.
-- Run once before deploying the redaction workflow; safe to verify with SHOW COLUMNS.
ALTER TABLE iceberg.ghn_analytics.orders ADD COLUMN IF NOT EXISTS is_redacted BOOLEAN;
ALTER TABLE iceberg.ghn_analytics.orders ADD COLUMN IF NOT EXISTS redacted_at TIMESTAMP(6) WITH TIME ZONE;
