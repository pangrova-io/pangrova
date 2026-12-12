-- A typed original OSS write receipt can be reclaimed only after the
-- existing Dataset retirement authority observes exact provider absence.
-- Do not synthesize S3 version fields or rewrite historical receipt digests.
ALTER TABLE artifact_build_outputs
    ADD COLUMN training_reclaim_observation TEXT,
    ADD COLUMN training_reclaim_absence_reason TEXT,
    DROP CONSTRAINT chk_training_artifact_reclaim_receipt,
    ADD CONSTRAINT chk_training_artifact_reclaim_receipt CHECK (
        training_reclaimed_at IS NULL OR s3_version_id IS NOT NULL
        OR (exact_revision_provider IS NOT NULL AND exact_revision_provider='OSS'
            AND training_reclaim_observation IS NOT NULL
            AND training_reclaim_absence_reason IS NOT NULL)
    ),
    ADD CONSTRAINT chk_training_artifact_reclaim_observation CHECK (
        num_nonnulls(training_reclaim_observation, training_reclaim_absence_reason)=0 OR (
            num_nonnulls(training_reclaim_observation, training_reclaim_absence_reason)=2
            AND training_reclaimed_at IS NOT NULL
            AND training_reclaim_observation IN ('ALREADY_ABSENT','AFTER_DELETE_REQUEST')
            AND training_reclaim_absence_reason IN ('NO_SUCH_VERSION','NO_SUCH_KEY')
        )
    );

DROP INDEX dataset_unacknowledged_reclaim_page;
CREATE INDEX dataset_unacknowledged_reclaim_page ON artifact_build_outputs(tenant_id,job_id,page_id,object_id)
    WHERE training_reclaimed_at IS NULL
        AND (s3_version_id IS NOT NULL OR exact_revision_provider='OSS')
        AND object_role='TABULAR_DATA' AND object_scope='WORK_UNIT';

CREATE OR REPLACE VIEW training_dataset_cleanup_holds AS
SELECT d.tenant_id,d.catalog_name,d.schema_name,d.dataset_name,d.version,
       CASE WHEN d.pin_state='INTENDED' THEN 'AMBIGUOUS_SOURCE_PIN_INTENT'
            WHEN d.pin_state<>'RELEASED' THEN 'SOURCE_OR_EXECUTION_NOT_DRAINED'
            WHEN EXISTS (SELECT 1 FROM artifact_build_outputs o
                WHERE o.tenant_id=d.tenant_id AND o.job_id=d.job_id AND o.training_reclaimed_at IS NULL
                  AND o.s3_version_id IS NULL AND o.exact_revision_provider IS DISTINCT FROM 'OSS')
                THEN 'MISSING_STORAGE_GENERATION'
            WHEN EXISTS (SELECT 1 FROM artifact_build_pages p WHERE p.tenant_id=d.tenant_id
                AND p.job_id=d.job_id AND p.attempt_id>=0 AND (p.state<>'SUCCEEDED' OR p.attempt_id>0))
                THEN 'UNPROVEN_PRIOR_ARTIFACT_ATTEMPT'
            ELSE 'EXACT_RECLAIM_PENDING' END AS reason
FROM training_dataset_lifecycle d WHERE d.state='RETIRING';
