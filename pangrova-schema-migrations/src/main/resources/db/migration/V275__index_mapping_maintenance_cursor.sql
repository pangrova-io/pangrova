-- One durable primary-key scan for stale index mappings. The cursor tracks
-- visited rows (including ineligible ones), not just stale candidates.
CREATE TABLE index_mapping_maintenance_cursor (
    singleton BOOLEAN PRIMARY KEY CHECK (singleton),
    revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0),
    last_mapping_id BIGINT NOT NULL DEFAULT 0 CHECK (last_mapping_id >= 0),
    upper_mapping_id BIGINT NOT NULL DEFAULT 0 CHECK (upper_mapping_id >= last_mapping_id)
);
INSERT INTO index_mapping_maintenance_cursor(singleton) VALUES (true);
