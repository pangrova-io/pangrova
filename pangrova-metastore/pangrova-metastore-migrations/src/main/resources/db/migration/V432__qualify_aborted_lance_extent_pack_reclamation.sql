-- Known-only aborted extent pack retirement, separately disabled by default in Java. Keep accepted ancestry and all
-- uncertain objects held. Only a sealed, independently observed, drained and
-- irreversibly ABORTED candidate's own terminal pack is eligible.
-- No new state/column, no per-node metadata and no change to the retention clock.
CREATE FUNCTION managed_lance_blob_aborted_extent_pack_proof(original TEXT) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM managed_source_publications p
        JOIN managed_source_exact_closure_intents i USING(fingerprint)
        JOIN managed_source_exact_closure_seals seal USING(fingerprint)
        JOIN managed_lance_blob_stages stage USING(fingerprint)
        JOIN managed_lance_blob_retention t USING(fingerprint)
        JOIN managed_lance_blob_stage_members pack USING(fingerprint)
        JOIN managed_source_prepare_invocations producer ON producer.invocation_id=stage.invocation_id
        JOIN managed_source_prepare_invocations observer ON observer.invocation_id=stage.candidate_observer_invocation_id
        JOIN managed_source_publications parent ON parent.fingerprint=p.inherited_membership
        JOIN managed_source_exact_closure_receipts receipt ON receipt.fingerprint=p.fingerprint
            AND receipt.relative_path=pack.relative_path
        WHERE p.fingerprint=original AND p.state='ABORTED' AND t.terminal_state='ABORTED'
            AND p.exact_receipt_protocol=3 AND p.naming_scheme='V2' AND starts_with(p.dataset_uri,'s3://')
            AND i.protocol=2 AND i.scope_sha256=p.exact_revision_scope_sha256
            AND i.base_membership=p.inherited_membership AND parent.state='ACCEPTED'
            AND parent.catalog_name=p.catalog_name AND parent.catalog_incarnation=p.catalog_incarnation
            AND parent.catalog_revision=p.catalog_revision AND parent.tenant_id=p.tenant_id
            AND parent.table_id=p.table_id AND parent.generation=p.generation AND parent.dataset_uri=p.dataset_uri
            AND parent.exact_revision_scope_sha256=p.exact_revision_scope_sha256
            AND parent.schema_sha256=p.schema_sha256 AND parent.published_version=p.base_version
            AND p.published_version=p.base_version+1
            AND pack.role='EXTENT_PACK' AND pack.ordinal=stage.member_count-1
            AND pack.state='VERIFIED' AND pack.provider='S3' AND pack.version_id IS NOT NULL
            AND pack.scope_sha256=p.exact_revision_scope_sha256 AND pack.bytes BETWEEN 1 AND 1048576
            AND pack.relative_path='_pangrova/blob-extents/'||p.fingerprint||'/'||pack.sha256||'.bin'
            AND pack.object_key=regexp_replace(p.dataset_uri,'^[a-z0-9]+://[^/]+/','')||'/'||pack.relative_path
            AND receipt.provider=pack.provider AND receipt.scope_sha256=pack.scope_sha256
            AND receipt.object_key=pack.object_key AND receipt.version_id=pack.version_id
            AND receipt.size_bytes=pack.bytes AND receipt.content_sha256=pack.sha256
            AND seal.data_sha256=pack.sha256 AND seal.data_bytes IS NOT NULL
            AND producer.state='DRAINED' AND producer.fingerprint=p.fingerprint
            AND producer.execution_id=p.execution_id AND producer.response_sha256=sha256(stage.retirement_bytes)
            AND observer.state='DRAINED' AND observer.fingerprint=p.fingerprint
            AND observer.execution_id=p.execution_id AND observer.worker_endpoint=stage.candidate_observer_endpoint
            AND observer.worker_endpoint<>producer.worker_endpoint
            AND observer.response_sha256=sha256(stage.candidate_observation_bytes)
            AND seal.invocation_id=stage.invocation_id AND seal.response_sha256=producer.response_sha256
            AND seal.candidate_observation_sha256=observer.response_sha256
            AND stage.member_count=(SELECT count(*) FROM managed_lance_blob_stage_members verified
                WHERE verified.fingerprint=p.fingerprint AND verified.state='VERIFIED'
                    AND verified.provider='S3' AND verified.scope_sha256=p.exact_revision_scope_sha256)
            AND NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations unresolved
                WHERE unresolved.fingerprint=p.fingerprint AND unresolved.state<>'DRAINED')
            AND NOT EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=p.execution_id)
            AND NOT EXISTS (SELECT 1 FROM managed_source_retained_snapshot_pins pin
                WHERE pin.fingerprint=p.fingerprint AND pin.released_at IS NULL)
            AND NOT EXISTS (SELECT 1 FROM managed_source_task_read_roots read
                WHERE (read.fingerprint=p.fingerprint OR read.execution_id=p.execution_id)
                    AND read.execution_drained_at IS NULL)
            AND NOT EXISTS (SELECT 1 FROM managed_source_publications child
                WHERE child.inherited_membership=p.fingerprint AND child.state<>'ABORTED')
            AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members other
                WHERE other.receipt_fingerprint=p.fingerprint AND other.relative_path=pack.relative_path
                    AND other.fingerprint<>p.fingerprint)
            -- A different routing/profile hash is not proof of disjoint physical custody.
            AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts other
                WHERE other.fingerprint<>p.fingerprint AND other.provider=pack.provider
                    AND md5(other.object_key)=md5(pack.object_key)
                    AND md5(other.version_id)=md5(pack.version_id)
                    AND other.object_key=pack.object_key AND other.version_id=pack.version_id)
            AND NOT EXISTS (SELECT 1 FROM managed_lance_blob_stage_members other
                WHERE other.fingerprint<>p.fingerprint AND other.provider=pack.provider
                    AND other.object_key=pack.object_key
                    AND (other.version_id IS NULL OR other.version_id=pack.version_id))
            AND NOT EXISTS (SELECT 1 FROM managed_source_objects other
                JOIN managed_source_publications source USING(fingerprint)
                WHERE other.fingerprint<>p.fingerprint AND other.deleted_at IS NULL
                    AND ((other.exact_revision_provider=pack.provider
                          AND other.exact_revision_key=pack.object_key
                          AND (other.exact_revision_version IS NULL OR other.exact_revision_version=pack.version_id))
                        OR (other.exact_revision_provider IS NULL AND starts_with(source.dataset_uri,'s3://')
                            AND concat_ws('/',NULLIF(rtrim(regexp_replace(source.dataset_uri,
                                '^s3://[^/]+/?',''),'/'),''),other.relative_path)=pack.object_key
                            AND (NULLIF(other.s3_version_id,'') IS NULL OR other.s3_version_id=pack.version_id))))
            AND NOT EXISTS (SELECT 1 FROM artifact_build_outputs other
                WHERE (other.exact_revision_provider=pack.provider AND other.exact_revision_key=pack.object_key
                        AND (other.exact_revision_version IS NULL OR other.exact_revision_version=pack.version_id))
                    OR (other.exact_revision_provider IS NULL AND starts_with(other.opaque_uri,'s3://')
                        AND (regexp_replace(other.opaque_uri,'^s3://[^/]+/','')=pack.object_key
                            OR strpos(other.opaque_uri,'%')>0 OR strpos(other.opaque_uri,'?')>0
                            OR strpos(other.opaque_uri,'#')>0 OR strpos(other.opaque_uri,chr(92))>0
                            OR substring(other.opaque_uri from '^s3://[^/]+/(.*)$') LIKE '%//%'
                            OR substring(other.opaque_uri from '^s3://[^/]+/(.*)$') ~ '(^|/)[.]{1,2}(/|$)')
                        AND (NULLIF(other.s3_version_id,'') IS NULL OR other.s3_version_id=pack.version_id)))
            AND NOT EXISTS (SELECT 1 FROM scalar_index_object_revisions other
                WHERE other.provider=pack.provider AND other.object_key=pack.object_key
                    AND (other.version_id IS NULL OR other.version_id=pack.version_id))
            AND NOT EXISTS (
                SELECT 1 FROM training_dataset_external_media_pages page
                JOIN training_dataset_lifecycle owner
                    USING(tenant_id,catalog_name,schema_name,dataset_name,version)
                CROSS JOIN LATERAL jsonb_array_elements(page.members) entry(member)
                LEFT JOIN storage_profile_revisions profile
                    ON profile.incarnation_id::text=entry.member->>'profileIncarnation'
                    AND profile.revision::text=entry.member->>'profileRevision'
                    AND profile.storage_type=pack.provider
                WHERE page.members @> jsonb_build_array(jsonb_build_object('object',jsonb_build_object(
                        'provider',pack.provider,'objectKey',pack.object_key,'versionId',pack.version_id)))
                    AND owner.state IN ('PUBLISHING','PUBLISHED','RETIRING')
                    AND owner.pin_state IN ('PINNED','RELEASING')
                    AND entry.member->'object' @> jsonb_build_object('provider',pack.provider,
                        'objectKey',pack.object_key,'versionId',pack.version_id)
                    AND (profile.incarnation_id IS NULL
                        OR starts_with(p.dataset_uri,lower(pack.provider)||'://' ||profile.bucket||'/')))
            AND NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects other
                WHERE other.provider=pack.provider AND other.object_key=pack.object_key
                    AND (other.object_version IS NULL OR other.object_version=pack.version_id))
            AND NOT EXISTS (SELECT 1 FROM paimon_reserved_append_objects other
                WHERE other.provider=pack.provider AND other.object_key=pack.object_key
                    AND (other.object_version IS NULL OR other.object_version=pack.version_id))
            AND NOT EXISTS (SELECT 1 FROM paimon_catalog_members other
                WHERE starts_with(other.uri,'s3://') AND regexp_replace(other.uri,'^s3://[^/]+/','')=pack.object_key
                    AND other.object_version=pack.version_id)
            AND NOT EXISTS (SELECT 1 FROM artifact_multipart_transfers other
                WHERE starts_with(other.target_uri,'s3://')
                    AND regexp_replace(other.target_uri,'^s3://[^/]+/','')=pack.object_key
                    AND (NULLIF(other.version_id,'') IS NULL OR other.version_id=pack.version_id))
            AND NOT EXISTS (SELECT 1 FROM stage_import_exact_publication_reservations other
                LEFT JOIN stage_import_exact_publication_acks ack USING(publication_id)
                WHERE other.provider=pack.provider AND other.object_key=pack.object_key
                    AND (ack.version_id IS NULL OR ack.version_id=pack.version_id))
    )
$$;

CREATE OR REPLACE VIEW managed_lance_blob_expirable_members AS
SELECT t.fingerprint,m.ordinal,m.relative_path,m.provider,m.scope_sha256,m.object_key,m.version_id,
       m.bytes,m.sha256,m.role
FROM managed_lance_blob_retention t JOIN managed_lance_blob_stage_members m USING(fingerprint)
WHERE m.state='VERIFIED' AND m.provider='S3' AND m.version_id IS NOT NULL
    AND ((NOT managed_lance_blob_has_extent_lineage(t.fingerprint)
            AND (t.terminal_state='ABORTED' OR m.role IN ('MANIFEST','TRANSACTION','SEGMENT_MANIFEST')))
        OR (m.role='EXTENT_PACK' AND managed_lance_blob_aborted_extent_pack_proof(t.fingerprint)))
    AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members held
        WHERE held.receipt_fingerprint=m.fingerprint AND held.relative_path=m.relative_path
            AND held.fingerprint<>m.fingerprint)
    AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts other
        WHERE other.fingerprint<>m.fingerprint AND other.provider=m.provider
            AND other.scope_sha256=m.scope_sha256 AND other.object_key=m.object_key
            AND other.version_id=m.version_id);

CREATE OR REPLACE VIEW managed_lance_blob_retirable AS
SELECT t.fingerprint,head.fingerprint AS live_fingerprint,r.run_id,
       CASE WHEN managed_lance_blob_aborted_extent_pack_proof(p.fingerprint) THEN 1
           WHEN p.state='ACCEPTED' THEN 2+(SELECT count(*)::integer
           FROM managed_lance_blob_stage_members sidecar
           WHERE sidecar.fingerprint=p.fingerprint AND sidecar.role='SEGMENT_MANIFEST')
           ELSE b.member_count END AS expected,
       lower(r.details->>'retention_arg3') AS dry_run
FROM managed_lance_blob_retention t
JOIN managed_source_publications p USING(fingerprint)
JOIN managed_lance_blob_stages b USING(fingerprint)
JOIN managed_source_prepare_invocations producer ON producer.invocation_id=b.invocation_id
JOIN managed_source_prepare_invocations observer ON observer.invocation_id=b.candidate_observer_invocation_id
JOIN managed_source_heads h ON h.catalog_name=p.catalog_name AND h.catalog_incarnation=p.catalog_incarnation
    AND h.tenant_id=p.tenant_id AND h.table_id=p.table_id AND h.generation=p.generation
    AND h.schema_name=p.schema_name AND h.table_name=p.table_name AND h.dataset_uri=p.dataset_uri
JOIN managed_source_publications head ON head.catalog_name=h.catalog_name
    AND head.catalog_incarnation=h.catalog_incarnation AND head.catalog_revision=p.catalog_revision
    AND head.tenant_id=h.tenant_id AND head.table_id=h.table_id AND head.generation=h.generation
    AND head.dataset_uri=h.dataset_uri AND head.published_version=h.visible_version AND head.state='ACCEPTED'
    AND head.exact_revision_scope_sha256=p.exact_revision_scope_sha256
JOIN managed_lance_blob_stages active ON active.fingerprint=head.fingerprint
JOIN table_control_registry z ON z.catalog_name=h.catalog_name AND z.schema_name=h.schema_name
    AND z.table_name=h.table_name AND z.format_table_uuid=h.table_id AND z.format_location=h.dataset_uri
    AND z.catalog_incarnation_id=h.catalog_incarnation AND z.catalog_revision=p.catalog_revision
JOIN table_control_name_reservation n ON n.table_id=z.table_id AND n.catalog_name=h.catalog_name
    AND n.schema_name=h.schema_name AND n.table_name=h.table_name
JOIN table_control_maintenance_run r ON r.table_id=z.table_id
JOIN distributed_lease l ON l.lease_key='table-maintenance:'||z.table_id::text
LEFT JOIN table_control_maintenance_policy policy ON policy.table_id=z.table_id
WHERE ((NOT managed_lance_blob_has_extent_lineage(p.fingerprint)
            AND NOT managed_lance_blob_has_extent_lineage(head.fingerprint))
        OR managed_lance_blob_aborted_extent_pack_proof(p.fingerprint))
    AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
    AND r.state='RUNNING' AND r.operation='EXPIRE_SNAPSHOTS' AND btrim(r.actor)<>''
    AND r.version_before=h.table_id||':'||h.visible_version::text||':'||h.revision::text
    AND r.details->>'maintenance_tenant'=h.tenant_id AND r.details->>'lease_holder'=l.holder_id
    AND r.details->>'lease_epoch'=l.epoch::text AND l.expires_at>clock_timestamp()
    AND r.details->>'retention_arg0'=h.schema_name||'.'||h.table_name
    AND (policy.table_id IS NULL OR policy.enabled_operations @> '["EXPIRE_SNAPSHOTS"]'::jsonb)
    AND (r.details->>'retention_arg1')::bigint>=coalesce(policy.retain_last,10)
    AND (r.details->>'retention_arg2')::bigint<=extract(epoch FROM clock_timestamp())*1000
        -1000::bigint*coalesce(policy.snapshot_retention_seconds,604800)
    AND extract(epoch FROM t.terminal_at)*1000<(r.details->>'retention_arg2')::bigint
    AND p.state=t.terminal_state AND t.confirmed_at IS NULL AND p.published_version=p.base_version+1
    AND p.exact_receipt_protocol=3 AND starts_with(p.dataset_uri,'s3://')
    AND (p.state='ABORTED' OR p.published_version<=h.visible_version-(r.details->>'retention_arg1')::bigint)
    AND NOT EXISTS (SELECT 1 FROM managed_source_publications pending
        WHERE pending.inherited_membership=p.fingerprint AND pending.state IN ('PREPARING','PREPARED'))
    AND producer.state='DRAINED' AND producer.fingerprint=p.fingerprint
    AND producer.execution_id=p.execution_id AND producer.response_sha256=sha256(b.retirement_bytes)
    AND observer.state='DRAINED' AND observer.fingerprint=p.fingerprint
    AND observer.execution_id=p.execution_id AND observer.worker_endpoint=b.candidate_observer_endpoint
    AND observer.worker_endpoint<>producer.worker_endpoint
    AND observer.response_sha256=sha256(b.candidate_observation_bytes)
    AND NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations unresolved
        WHERE unresolved.fingerprint=p.fingerprint AND unresolved.state<>'DRAINED')
    AND NOT EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=p.execution_id)
    AND NOT EXISTS (SELECT 1 FROM managed_source_retained_snapshot_pins pin
        WHERE pin.fingerprint=p.fingerprint AND pin.released_at IS NULL)
    AND NOT EXISTS (SELECT 1 FROM managed_source_task_read_roots root
        WHERE (root.fingerprint=p.fingerprint OR root.execution_id=p.execution_id)
            AND root.execution_drained_at IS NULL)
    AND b.member_count=(SELECT count(*) FROM managed_lance_blob_stage_members m
        WHERE m.fingerprint=p.fingerprint AND m.provider='S3' AND m.state='VERIFIED'
            AND m.scope_sha256=p.exact_revision_scope_sha256)
    AND (p.state='ABORTED' OR (EXISTS (
        SELECT 1 FROM managed_source_exact_closure_seals s WHERE s.fingerprint=p.fingerprint
            AND s.invocation_id=b.invocation_id AND s.response_sha256=producer.response_sha256
            AND s.candidate_observation_sha256=observer.response_sha256)
        AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members old
            WHERE old.fingerprint=p.fingerprint AND NOT EXISTS (
                SELECT 1 FROM managed_source_exact_closure_members live
                WHERE live.fingerprint=head.fingerprint AND live.relative_path=old.relative_path
                    AND live.receipt_fingerprint=old.receipt_fingerprint))))
    AND (SELECT count(*) FROM managed_lance_blob_expirable_members m WHERE m.fingerprint=p.fingerprint)
        =CASE WHEN managed_lance_blob_aborted_extent_pack_proof(p.fingerprint) THEN 1
           WHEN p.state='ACCEPTED' THEN 2+(SELECT count(*)::integer
           FROM managed_lance_blob_stage_members sidecar
           WHERE sidecar.fingerprint=p.fingerprint AND sidecar.role='SEGMENT_MANIFEST')
           ELSE b.member_count END;


CREATE OR REPLACE FUNCTION guard_managed_lance_blob_retirement() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF pg_trigger_depth()<2 OR NEW.retired_at IS NOT NULL OR NEW.confirmed_at IS NOT NULL
            OR NOT EXISTS (SELECT 1 FROM managed_source_publications p WHERE p.fingerprint=NEW.fingerprint
                AND p.state=NEW.terminal_state) THEN
            RAISE EXCEPTION 'Blob retention requires an original terminal transition';
        END IF;
        NEW.terminal_at:=clock_timestamp();
        RETURN NEW;
    END IF;
    IF TG_OP='UPDATE' AND (OLD.fingerprint,OLD.terminal_state,OLD.terminal_at)
            IS NOT DISTINCT FROM (NEW.fingerprint,NEW.terminal_state,NEW.terminal_at) THEN
        IF OLD.retired_at IS NULL AND NEW.retired_at IS NOT NULL AND NEW.confirmed_at IS NULL
            AND EXISTS (SELECT 1 FROM managed_lance_blob_retirable a WHERE a.fingerprint=NEW.fingerprint
                AND a.run_id=NEW.retirement_run AND a.dry_run='false') THEN
            RETURN NEW;
        END IF;
        IF OLD.retired_at IS NOT NULL AND OLD.confirmed_at IS NULL AND NEW.confirmed_at IS NOT NULL
            AND OLD.retirement_run=NEW.retirement_run AND OLD.retired_at=NEW.retired_at
            AND (NOT managed_lance_blob_has_extent_lineage(NEW.fingerprint)
                 OR managed_lance_blob_aborted_extent_pack_proof(NEW.fingerprint))
            AND EXISTS (SELECT 1 FROM managed_lance_blob_absences WHERE fingerprint=NEW.fingerprint)
            AND NOT EXISTS (SELECT 1 FROM managed_lance_blob_expirable_members m
                LEFT JOIN managed_lance_blob_absences a USING(fingerprint,ordinal)
                WHERE m.fingerprint=NEW.fingerprint AND a.ordinal IS NULL) THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'Blob retirement is irreversible and requires drained readers and exact absence';
END;
$$;
