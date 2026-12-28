-- When a person was told about the row by email. Empty means not yet.
ALTER TABLE duplicate_payment ADD COLUMN alerted_at timestamp(6) with time zone;
ALTER TABLE unresolved_failure ADD COLUMN alerted_at timestamp(6) with time zone;
