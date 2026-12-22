-- A suspended, charged execution can own at most one live quality read.
-- Keep the parent anchor and its tenant slot until the child physically retires.
ALTER TABLE execution_anchor
    ADD COLUMN quality_parent_id VARCHAR(128) REFERENCES execution_anchor(execution_id),
    ADD COLUMN quality_parent_token BIGINT,
    ADD CONSTRAINT quality_parent_binding CHECK (
        (quality_parent_id IS NULL AND quality_parent_token IS NULL)
        OR (quality_parent_id IS NOT NULL AND quality_parent_id <> execution_id
            AND quality_parent_token IS NOT NULL AND quality_parent_token > 0)
    );

CREATE UNIQUE INDEX execution_anchor_quality_reader
    ON execution_anchor(quality_parent_id) WHERE quality_parent_id IS NOT NULL;
