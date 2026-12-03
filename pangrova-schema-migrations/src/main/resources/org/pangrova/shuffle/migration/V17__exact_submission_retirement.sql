-- V16 objects never had durable verification participants. Do not infer their
-- quiescence or retroactively mark them eligible for physical reclamation.
ALTER TABLE shuffle_object_submission ADD COLUMN retirement_protocol SMALLINT NOT NULL DEFAULT 0
    CHECK (retirement_protocol IN (0,1));

CREATE TABLE shuffle_object_verifier (
    verification_id UUID PRIMARY KEY,
    submission_id UUID NOT NULL REFERENCES shuffle_object_submission(submission_id),
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX shuffle_object_verifier_submission ON shuffle_object_verifier(submission_id);

-- A positive, non-cascading terminal handoff. An absent allocation is not a proof.
CREATE TABLE shuffle_reserved_retirement (
    allocation_incarnation UUID PRIMARY KEY,
    shuffle_id VARCHAR(128) NOT NULL,
    query_id VARCHAR(512) NOT NULL,
    provider VARCHAR(8) NOT NULL CHECK (provider IN ('S3','OSS')),
    scope_sha256 VARCHAR(64) NOT NULL CHECK (scope_sha256 ~ '^[0-9a-f]{64}$'),
    revocation_generation BIGINT NOT NULL CHECK (revocation_generation > 0),
    retired_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX shuffle_reserved_retirement_route
    ON shuffle_reserved_retirement(provider,scope_sha256,retired_at,allocation_incarnation);

-- Attach the claim and its positive result to the exact original receipt.
-- Completed generations leave the partial candidate index, so an unbounded
-- history of successes is never scanned for each new reclaim.
ALTER TABLE shuffle_object_submission
    ADD COLUMN reclaim_token UUID,
    ADD COLUMN reclaim_eligible_after TIMESTAMPTZ,
    ADD COLUMN reclaimed_at TIMESTAMPTZ,
    ADD CONSTRAINT shuffle_submission_reclaim_exact CHECK (
        (reclaim_token IS NULL) = (reclaim_eligible_after IS NULL)
        AND (reclaimed_at IS NULL OR reclaim_token IS NOT NULL)
        AND (reclaim_token IS NULL OR (retirement_protocol=1 AND version_id IS NOT NULL))
    );
CREATE INDEX shuffle_exact_reclaim_pending ON shuffle_object_submission(scope_sha256,allocation_incarnation,submission_id)
    WHERE retirement_protocol=1 AND version_id IS NOT NULL AND reclaimed_at IS NULL;
