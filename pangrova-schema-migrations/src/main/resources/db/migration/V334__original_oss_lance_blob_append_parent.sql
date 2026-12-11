-- Original same-source OSS Blob APPEND may inherit only an already accepted,
-- exact V289/V330 Blob parent under the same original catalog owner and scope.
-- Existing V325 S3 predicate, V191 CAS, lifecycle, member and seal triggers stay unchanged.
-- No new state, table, historical backfill, public qualification or source grants.
CREATE OR REPLACE FUNCTION require_managed_lance_blob_parent(p managed_source_publications) RETURNS BIGINT
    LANGUAGE plpgsql AS $$
DECLARE member_count BIGINT;
BEGIN
    IF p.base_version=0 AND p.inherited_membership IS NULL THEN RETURN 0; END IF;
    IF p.base_version<=0 OR p.inherited_membership IS NULL THEN
        RAISE EXCEPTION 'Blob APPEND requires its original accepted parent';
    END IF;
    SELECT s.data_count INTO member_count FROM managed_source_publications b
        JOIN managed_lance_blob_stages stage USING(fingerprint)
        JOIN managed_source_exact_closure_seals s USING(fingerprint)
        JOIN managed_source_exact_closure_intents i USING(fingerprint)
        WHERE b.fingerprint=p.inherited_membership AND b.state='ACCEPTED'
            AND b.catalog_name=p.catalog_name AND b.catalog_incarnation=p.catalog_incarnation
            AND b.tenant_id=p.tenant_id AND b.table_id=p.table_id AND b.generation=p.generation
            AND b.dataset_uri=p.dataset_uri
            AND (starts_with(b.dataset_uri,'s3://') OR (
                starts_with(b.dataset_uri,'oss://') AND b.exact_receipt_protocol=3 AND p.exact_receipt_protocol=3
                AND b.exact_revision_scope_sha256=p.exact_revision_scope_sha256
                AND i.base_membership IS NOT DISTINCT FROM b.inherited_membership
                AND b.published_version=b.base_version+1 AND b.naming_scheme='V2'
                AND EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts r
                    WHERE r.fingerprint=b.fingerprint AND r.relative_path=b.manifest_relative_path
                        AND r.provider='OSS' AND r.scope_sha256=i.scope_sha256
                        AND r.size_bytes=b.manifest_size AND r.content_sha256=encode(b.manifest_sha256,'hex'))
                AND (SELECT count(*) FROM managed_source_exact_closure_members m
                    JOIN managed_source_exact_closure_receipts r
                        ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path
                    WHERE m.fingerprint=b.fingerprint AND r.provider='OSS' AND r.scope_sha256=i.scope_sha256
                        AND (starts_with(m.relative_path,'data/') OR starts_with(m.relative_path,'_blobs/')))=s.data_count
                AND NOT EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
                    WHERE m.fingerprint=b.fingerprint AND (m.provider<>'OSS' OR m.scope_sha256<>i.scope_sha256))
                AND EXISTS (SELECT 1 FROM managed_source_prepare_invocations producer
                    JOIN managed_source_prepare_invocations observer
                        ON observer.invocation_id=stage.candidate_observer_invocation_id
                    WHERE producer.invocation_id=stage.invocation_id
                        AND producer.fingerprint=b.fingerprint AND observer.fingerprint=b.fingerprint
                        AND producer.execution_id=b.execution_id AND observer.execution_id=b.execution_id
                        AND producer.state='DRAINED' AND observer.state='DRAINED'
                        AND producer.response_sha256=sha256(stage.retirement_bytes)
                        AND observer.response_sha256=sha256(stage.candidate_observation_bytes)
                        AND observer.worker_endpoint=stage.candidate_observer_endpoint
                        AND observer.worker_endpoint<>producer.worker_endpoint)))
            AND b.published_version=p.base_version
            AND b.schema_sha256=p.schema_sha256 AND i.scope_sha256=p.exact_revision_scope_sha256
            AND b.row_count BETWEEN 1 AND 4095 AND s.data_count BETWEEN 1 AND 255
            AND stage.retirement_bytes IS NOT NULL AND stage.candidate_observation_bytes IS NOT NULL
            AND s.invocation_id=stage.invocation_id
            AND s.response_sha256=sha256(stage.retirement_bytes)
            AND s.candidate_observation_sha256=sha256(stage.candidate_observation_bytes)
            AND (SELECT count(*) FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=b.fingerprint AND m.state='VERIFIED')=stage.member_count;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Blob APPEND requires the original complete V289 evidence';
    END IF;
    RETURN member_count;
END;
$$;
