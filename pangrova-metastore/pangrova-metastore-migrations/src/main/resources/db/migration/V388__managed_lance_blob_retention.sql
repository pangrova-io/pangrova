-- Start the retention clock at a durable terminal transition, never at upload,
-- lease expiry or a client-supplied SDK timestamp. Older publications have no
-- such witness and remain protected.
CREATE TABLE managed_lance_blob_retention (
    fingerprint TEXT PRIMARY KEY REFERENCES managed_lance_blob_stages(fingerprint),
    terminal_state TEXT NOT NULL CHECK (terminal_state IN ('ACCEPTED','ABORTED')),
    terminal_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    retired_at TIMESTAMPTZ,
    retirement_run UUID,
    confirmed_at TIMESTAMPTZ,
    CHECK ((retirement_run IS NULL) = (retired_at IS NULL)),
    CHECK (confirmed_at IS NULL OR retired_at IS NOT NULL)
);
CREATE INDEX managed_lance_blob_retention_pending
    ON managed_lance_blob_retention(terminal_at,fingerprint) WHERE confirmed_at IS NULL;
CREATE INDEX managed_lance_blob_pending_parent ON managed_source_publications(inherited_membership)
    WHERE inherited_membership IS NOT NULL AND state IN ('PREPARING','PREPARED');
CREATE INDEX managed_lance_blob_retained_path ON managed_source_exact_closure_members(receipt_fingerprint,relative_path);
CREATE INDEX managed_lance_blob_object_revision ON managed_source_exact_closure_receipts(scope_sha256,object_key,version_id)
    WHERE provider='S3';

CREATE FUNCTION archive_managed_lance_blob() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IN ('ACCEPTED','ABORTED') AND NEW.state<>OLD.state
        AND starts_with(NEW.dataset_uri,'s3://') AND NEW.exact_receipt_protocol=3
        AND EXISTS (SELECT 1 FROM managed_lance_blob_stages WHERE fingerprint=NEW.fingerprint) THEN
        INSERT INTO managed_lance_blob_retention(fingerprint,terminal_state) VALUES (NEW.fingerprint,NEW.state);
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER archive_managed_lance_blob AFTER UPDATE OF state ON managed_source_publications
    FOR EACH ROW EXECUTE FUNCTION archive_managed_lance_blob();

-- The original member row is already immutable and owns provider, scope,
-- key, version, length, role and byte digest. Do not duplicate or reassign it.
CREATE TABLE managed_lance_blob_absences (
    fingerprint TEXT NOT NULL REFERENCES managed_lance_blob_retention(fingerprint),
    ordinal INTEGER NOT NULL,
    observed_run UUID NOT NULL,
    observation TEXT NOT NULL CHECK(observation IN ('ALREADY_ABSENT','AFTER_DELETE_REQUEST')),
    absence_reason TEXT NOT NULL CHECK(absence_reason IN ('NO_SUCH_KEY','NO_SUCH_VERSION')),
    observed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(fingerprint,ordinal),
    FOREIGN KEY(fingerprint,ordinal) REFERENCES managed_lance_blob_stage_members(fingerprint,ordinal)
);

-- The claim and both admission paths serialize on the same terminal row.
-- A blocked admission must see the new tombstone before writing a root.
CREATE FUNCTION guard_managed_lance_blob_reader() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE retired TIMESTAMPTZ; membership TEXT;
BEGIN
    IF TG_TABLE_NAME='managed_source_publications' THEN
        membership:=NEW.inherited_membership;
    ELSE
        membership:=NEW.fingerprint;
    END IF;
    SELECT retired_at INTO retired FROM managed_lance_blob_retention
        WHERE fingerprint=membership FOR SHARE;
    IF retired IS NOT NULL THEN
        RAISE EXCEPTION 'Expired Blob snapshot cannot acquire a new reader';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_managed_lance_blob_parent BEFORE INSERT OR UPDATE OF inherited_membership
    ON managed_source_publications FOR EACH ROW WHEN (NEW.inherited_membership IS NOT NULL
        AND NEW.state IN ('PREPARING','PREPARED'))
    EXECUTE FUNCTION guard_managed_lance_blob_reader();
CREATE TRIGGER guard_managed_lance_blob_pin BEFORE INSERT OR UPDATE OF fingerprint,released_at
    ON managed_source_retained_snapshot_pins FOR EACH ROW WHEN (NEW.released_at IS NULL)
    EXECUTE FUNCTION guard_managed_lance_blob_reader();
CREATE TRIGGER guard_managed_lance_blob_task BEFORE INSERT OR UPDATE OF fingerprint,execution_drained_at
    ON managed_source_task_read_roots FOR EACH ROW WHEN (NEW.execution_drained_at IS NULL)
    EXECUTE FUNCTION guard_managed_lance_blob_reader();

-- A completed Blob APPEND inherits every physical DATA and MEDIA dependency.
-- Its older manifest and transaction may expire but the inherited members may
-- not. Aborted candidates can only retire their own original, verified slots.
CREATE VIEW managed_lance_blob_expirable_members AS
SELECT t.fingerprint,m.ordinal,m.relative_path,m.provider,m.scope_sha256,m.object_key,m.version_id,
       m.bytes,m.sha256,m.role
FROM managed_lance_blob_retention t JOIN managed_lance_blob_stage_members m USING(fingerprint)
WHERE m.state='VERIFIED' AND m.provider='S3' AND m.version_id IS NOT NULL
    AND (t.terminal_state='ABORTED' OR m.role IN ('MANIFEST','TRANSACTION'))
    AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members held
        WHERE held.receipt_fingerprint=m.fingerprint AND held.relative_path=m.relative_path
            AND held.fingerprint<>m.fingerprint)
    AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts other
        WHERE other.fingerprint<>m.fingerprint AND other.provider=m.provider
            AND other.scope_sha256=m.scope_sha256 AND other.object_key=m.object_key
            AND other.version_id=m.version_id);

-- Both the Java selector and the transition triggers use this exact proof.
-- Ownership, drain and the live head are independent of the age of a stage.
CREATE VIEW managed_lance_blob_retirable AS
SELECT t.fingerprint,head.fingerprint AS live_fingerprint,r.run_id,
       CASE WHEN p.state='ACCEPTED' THEN 2 ELSE b.member_count END AS expected,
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
WHERE z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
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
        =CASE WHEN p.state='ACCEPTED' THEN 2 ELSE b.member_count END;

CREATE FUNCTION guard_managed_lance_blob_retirement() RETURNS trigger LANGUAGE plpgsql AS $$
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
CREATE TRIGGER guard_managed_lance_blob_retirement BEFORE INSERT OR UPDATE OR DELETE
    ON managed_lance_blob_retention FOR EACH ROW EXECUTE FUNCTION guard_managed_lance_blob_retirement();

CREATE FUNCTION guard_managed_lance_blob_absence() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' AND EXISTS (
        SELECT 1 FROM managed_lance_blob_retention t
        JOIN managed_lance_blob_expirable_members m USING(fingerprint)
        JOIN managed_lance_blob_retirable a USING(fingerprint)
        WHERE a.run_id=NEW.observed_run AND a.dry_run='false' AND t.fingerprint=NEW.fingerprint
            AND t.retired_at IS NOT NULL AND t.confirmed_at IS NULL
            AND m.ordinal=NEW.ordinal) THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'Blob absence requires the original retired object';
END;
$$;
CREATE TRIGGER guard_managed_lance_blob_absence BEFORE INSERT OR UPDATE OR DELETE
    ON managed_lance_blob_absences FOR EACH ROW EXECUTE FUNCTION guard_managed_lance_blob_absence();
CREATE TRIGGER retain_managed_lance_blob_retention_truncate BEFORE TRUNCATE
    ON managed_lance_blob_retention FOR EACH STATEMENT EXECUTE FUNCTION retain_managed_source_exact_closure_evidence();
CREATE TRIGGER retain_managed_lance_blob_absence_truncate BEFORE TRUNCATE
    ON managed_lance_blob_absences FOR EACH STATEMENT EXECUTE FUNCTION retain_managed_source_exact_closure_evidence();
