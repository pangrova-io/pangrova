-- The original complete maintenance run owns its final immutable metadata, not
-- any Worker that has already drained or an unrelated schema/row mutation.
-- Reuse V192/V245/V306 owner and physical receipt tables and their four states.
ALTER TABLE iceberg_object_owners
    ADD COLUMN maintenance_publication_fingerprint TEXT UNIQUE REFERENCES managed_source_publications(fingerprint),
    DROP CONSTRAINT physical_object_owner_domain,
    DROP CONSTRAINT physical_object_owner_identity,
    ADD CONSTRAINT physical_object_owner_domain CHECK (
        num_nonnulls(write_fingerprint,compaction_fingerprint,maintenance_issuance_event,
                     maintenance_publication_fingerprint)=1),
    ADD CONSTRAINT physical_object_owner_identity CHECK (
        (maintenance_issuance_event IS NULL AND maintenance_publication_fingerprint IS NULL
            AND maintenance_scope_sha256 IS NULL AND fingerprint=COALESCE(write_fingerprint,compaction_fingerprint))
        OR (maintenance_issuance_event IS NOT NULL AND maintenance_scope_sha256 IS NOT NULL
            AND maintenance_scope_sha256 ~ '^[0-9a-f]{64}$')
        OR (maintenance_publication_fingerprint IS NOT NULL AND maintenance_scope_sha256 IS NOT NULL
            AND maintenance_scope_sha256 ~ '^[0-9a-f]{64}$' AND fingerprint=maintenance_publication_fingerprint));

CREATE FUNCTION require_live_maintenance_publication_object_owner(owner_fingerprint TEXT, require_complete BOOLEAN)
RETURNS managed_source_publications LANGUAGE plpgsql AS $$
DECLARE original managed_source_publications%ROWTYPE;
BEGIN
    SELECT p.* INTO original FROM managed_source_publications p
      JOIN table_control_maintenance_run r ON r.run_id=p.execution_id::uuid
      JOIN table_control_registry z ON z.table_id=r.table_id
      JOIN table_control_name_reservation n ON n.table_id=z.table_id
      JOIN catalog_definitions d ON d.name=z.catalog_name
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
      JOIN execution_anchor x ON x.execution_id=p.execution_id
      JOIN managed_source_heads h ON h.catalog_name=p.catalog_name AND h.catalog_incarnation=p.catalog_incarnation
          AND h.tenant_id=p.tenant_id AND h.schema_name=p.schema_name AND h.table_name=p.table_name
      JOIN managed_source_publications b ON b.fingerprint=p.inherited_membership
      JOIN managed_source_exact_closure_intents ci ON ci.fingerprint=p.fingerprint
      WHERE p.fingerprint=owner_fingerprint AND p.state IN ('PREPARING','PREPARED')
        AND p.published_version=p.base_version+1 AND p.base_version>0
        AND p.manifest_relative_path='_pangrova/prepared/'||p.fingerprint||'.manifest'
        AND ci.base_membership=p.inherited_membership AND ci.scope_sha256=p.exact_revision_scope_sha256
        AND b.state='ACCEPTED' AND b.published_version=p.base_version AND b.dataset_uri=p.dataset_uri
        AND b.table_id=p.table_id AND b.exact_revision_scope_sha256=p.exact_revision_scope_sha256
        AND h.table_id=p.table_id AND h.dataset_uri=p.dataset_uri AND h.generation=p.generation
        AND h.revision=p.base_revision AND h.visible_version=p.base_version AND h.schema_sha256=p.schema_sha256
        AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format_table_uuid=p.table_id
        AND z.format_location=p.dataset_uri AND z.catalog_name=p.catalog_name
        AND z.catalog_incarnation_id=p.catalog_incarnation AND z.catalog_revision=p.catalog_revision
        AND z.schema_name=p.schema_name AND z.table_name=p.table_name
        AND n.catalog_name=z.catalog_name AND n.schema_name=z.schema_name AND n.table_name=z.table_name
        AND d.state='ACTIVE' AND d.incarnation_id=z.catalog_incarnation_id AND d.revision=z.catalog_revision
        AND r.state='RUNNING' AND r.operation IN ('COMPACT','OPTIMIZE') AND r.version_before=z.version_token
        AND r.details->>'maintenance_tenant'=p.tenant_id AND r.details->>'compaction_execution'='WORKER'
        AND r.details->>'lease_holder'=l.holder_id AND r.details->>'lease_epoch'=l.epoch::text
        AND r.details->>'compaction_owner_id'=p.intent_owner_id
        AND r.details->>'compaction_owner_incarnation'=p.intent_owner_incarnation
        AND r.details->>'compaction_execution_fence'=p.intent_owner_token::text
        AND x.owner_id=p.intent_owner_id AND x.owner_incarnation=p.intent_owner_incarnation
        AND x.fencing_token=p.intent_owner_token AND x.recovery_drain_state<>2

      FOR SHARE OF p,r,z,n,d,l,x,h,b,ci;
    IF NOT FOUND OR NOT EXISTS (
        SELECT 1 FROM table_control_maintenance_run r
        JOIN execution_anchor x ON x.execution_id=r.run_id::text
        JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
        WHERE r.run_id=original.execution_id::uuid AND l.expires_at>clock_timestamp()
          AND x.expires_at>clock_timestamp()
          AND to_timestamp((r.details->>'compaction_deadline_ms')::bigint / 1000.0)>clock_timestamp()
    ) THEN RAISE EXCEPTION 'Final physical metadata requires the current original settled maintenance publication'; END IF;
    IF require_complete AND NOT EXISTS (
        SELECT 1 FROM table_control_maintenance_run r WHERE r.run_id=original.execution_id::uuid
        AND EXISTS (SELECT 1 FROM compaction_pages c WHERE c.run_id=r.run_id)
        AND NOT EXISTS (SELECT 1 FROM compaction_pages c WHERE c.run_id=r.run_id AND c.settled_at IS NULL)
        AND EXISTS (SELECT 1 FROM compaction_group_attempts g WHERE g.run_id=r.run_id)
        AND NOT EXISTS (
            SELECT 1 FROM compaction_group_attempts g
            LEFT JOIN compaction_group_worker_issuances i USING(run_id,page_ordinal,group_ordinal)
            LEFT JOIN iceberg_object_owners o ON o.maintenance_issuance_event=i.issuance_event_id
                AND o.fingerprint=i.attempt_sha256
            WHERE g.run_id=r.run_id AND (g.settled_at IS NULL OR i.drained_at IS NULL
                OR i.issuance_event_id IS DISTINCT FROM g.attempt_id OR o.fingerprint IS NULL))
    ) THEN RAISE EXCEPTION 'Final physical metadata requires every original Worker stage settled'; END IF;
    RETURN original;
END $$;

CREATE FUNCTION guard_maintenance_publication_object_owner() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE original managed_source_publications%ROWTYPE;
BEGIN
    IF NEW.maintenance_publication_fingerprint IS NOT NULL THEN
        original:=require_live_maintenance_publication_object_owner(NEW.maintenance_publication_fingerprint,true);
        IF NEW.maintenance_scope_sha256 IS DISTINCT FROM original.exact_revision_scope_sha256 THEN
            RAISE EXCEPTION 'Final maintenance metadata differs from its original exact scope';
        END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER maintenance_publication_object_owner_insert BEFORE INSERT ON iceberg_object_owners
    FOR EACH ROW EXECUTE FUNCTION guard_maintenance_publication_object_owner();

-- The original V306 Worker branch and its transition checks remain in effect.
CREATE OR REPLACE FUNCTION guard_maintenance_object_slot() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_row iceberg_object_owners%ROWTYPE;
        original table_control_registry%ROWTYPE;
        publication managed_source_publications%ROWTYPE;
        run_table uuid;
BEGIN
    SELECT * INTO owner_row FROM iceberg_object_owners WHERE fingerprint=NEW.fingerprint FOR SHARE;
    IF NOT FOUND OR num_nonnulls(owner_row.maintenance_issuance_event,owner_row.maintenance_publication_fingerprint)<>1 THEN
        RAISE EXCEPTION 'Expected an original maintenance object owner';
    END IF;
    IF owner_row.maintenance_issuance_event IS NOT NULL THEN
        original:=require_live_maintenance_object_stage(owner_row.maintenance_issuance_event, NEW.fingerprint);
        IF NEW.format_table_uuid IS NOT NULL OR NEW.base_snapshot IS NOT NULL OR NEW.issued_event IS NOT NULL
            OR NEW.control_table_id<>original.table_id OR NEW.catalog_name<>original.catalog_name
            OR NEW.catalog_incarnation<>original.catalog_incarnation_id OR NEW.catalog_revision<>original.catalog_revision
            OR NEW.schema_name<>original.schema_name OR NEW.table_name<>original.table_name
            OR NEW.table_root<>original.format_location OR NEW.storage_scope<>owner_row.maintenance_scope_sha256
            OR NEW.provider<>upper(split_part(NEW.table_root,'://',1))
            OR left(NEW.uri,length(NEW.table_root)+1)<>NEW.table_root||'/'
            OR NEW.object_key<>regexp_replace(NEW.uri,'^[a-z0-9]+://[^/]+/','')
            OR NOT EXISTS (
                SELECT 1 FROM compaction_group_worker_issuances i
                JOIN table_control_maintenance_run r ON r.run_id=i.run_id
                WHERE i.issuance_event_id=owner_row.maintenance_issuance_event
                  AND NEW.execution_id=i.run_id::text AND NEW.tenant_id=r.details->>'maintenance_tenant')
        THEN RAISE EXCEPTION 'Physical slot differs from its original maintenance scope'; END IF;
    ELSE
        publication:=require_live_maintenance_publication_object_owner(owner_row.maintenance_publication_fingerprint,false);
        SELECT table_id INTO run_table FROM table_control_maintenance_run WHERE run_id=publication.execution_id::uuid;
        IF NEW.format_table_uuid IS NOT NULL OR NEW.base_snapshot IS NOT NULL OR NEW.issued_event IS NOT NULL
            OR NEW.control_table_id<>run_table OR NEW.execution_id<>publication.execution_id
            OR NEW.tenant_id<>publication.tenant_id OR NEW.catalog_name<>publication.catalog_name
            OR NEW.catalog_incarnation<>publication.catalog_incarnation OR NEW.catalog_revision<>publication.catalog_revision
            OR NEW.schema_name<>publication.schema_name OR NEW.table_name<>publication.table_name
            OR NEW.table_root<>publication.dataset_uri OR NEW.storage_scope<>publication.exact_revision_scope_sha256
            OR NEW.provider<>upper(split_part(NEW.table_root,'://',1))
            OR NEW.object_key<>regexp_replace(NEW.uri,'^[a-z0-9]+://[^/]+/','')
            OR NEW.uri NOT IN (publication.dataset_uri||'/'||publication.manifest_relative_path,
                publication.dataset_uri||'/_transactions/'||publication.base_version::text||'-'||
                    publication.execution_id||'.txn') OR NEW.bytes NOT BETWEEN 1 AND 8388608
            OR (TG_OP='INSERT' AND publication.state<>'PREPARING') THEN
            RAISE EXCEPTION 'Final metadata slot differs from its original maintenance publication';
        END IF;
    END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.state<>'RESERVED' OR NEW.object_version IS NOT NULL THEN
            RAISE EXCEPTION 'Original maintenance output must be reserved before physical submission';
        END IF;
    ELSIF (to_jsonb(NEW)-ARRAY['state','object_version'])
          IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['state','object_version'])
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED')
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND NEW.object_version=OLD.object_version))
    THEN RAISE EXCEPTION 'Invalid original maintenance physical slot transition'; END IF;
    RETURN NEW;
END $$;
-- Exactly the two immutable final objects are reserved as one inventory.
CREATE FUNCTION require_maintenance_publication_inventory() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE original RECORD;
        reserved RECORD;
BEGIN
    FOR original IN SELECT DISTINCT s.fingerprint,(r.details->>'compaction_working_bytes')::numeric AS byte_limit
        FROM inserted_final_slots s JOIN iceberg_object_owners o USING(fingerprint)
        JOIN managed_source_publications p ON p.fingerprint=o.maintenance_publication_fingerprint
        JOIN table_control_maintenance_run r ON r.run_id=p.execution_id::uuid
    LOOP
        PERFORM 1 FROM iceberg_object_owners WHERE fingerprint=original.fingerprint FOR UPDATE;
        SELECT count(*) AS files,count(DISTINCT uri) AS paths,COALESCE(sum(bytes),0) AS bytes INTO reserved
            FROM write_commit_reserved_objects WHERE fingerprint=original.fingerprint;
        IF reserved.files<>2 OR reserved.paths<>2 OR reserved.bytes>LEAST(original.byte_limit,16777216) THEN
            RAISE EXCEPTION 'Final maintenance metadata requires the original complete bounded two-object inventory';
        END IF;
    END LOOP;
    RETURN NULL;
END $$;
CREATE TRIGGER maintenance_publication_inventory AFTER INSERT ON write_commit_reserved_objects
    REFERENCING NEW TABLE AS inserted_final_slots
    FOR EACH STATEMENT EXECUTE FUNCTION require_maintenance_publication_inventory();

-- If this domain eventually accepts a source candidate, both final receipts
-- must still be verified and the actual accepted manifest must match its exact
-- original version, bytes and SHA. Existing ordinary publication guards stay.
CREATE FUNCTION require_verified_maintenance_publication_outputs() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state='ACCEPTED' AND OLD.state<>'ACCEPTED' AND EXISTS (
        SELECT 1 FROM iceberg_object_owners o WHERE o.maintenance_publication_fingerprint=NEW.fingerprint)
        AND ((SELECT count(*) FROM write_commit_reserved_objects s WHERE s.fingerprint=NEW.fingerprint
                AND s.state='VERIFIED')<>2 OR NOT EXISTS (
            SELECT 1 FROM write_commit_reserved_objects s
            JOIN managed_source_exact_closure_receipts m ON m.fingerprint=s.fingerprint
                  AND m.relative_path=NEW.manifest_relative_path
            WHERE s.fingerprint=NEW.fingerprint AND s.state='VERIFIED'
                AND s.uri=NEW.dataset_uri||'/'||NEW.manifest_relative_path
                AND (m.provider,m.scope_sha256,m.object_key,m.version_id,m.size_bytes,m.content_sha256)
                    = (s.provider,s.storage_scope,s.object_key,s.object_version,s.bytes,encode(s.sha256,'hex'))
                AND NEW.manifest_sha256=s.sha256 AND NEW.manifest_size=s.bytes)) THEN
        RAISE EXCEPTION 'Maintenance acceptance requires both original final metadata revisions';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER require_verified_maintenance_publication_outputs_before_accept BEFORE UPDATE OF state
    ON managed_source_publications FOR EACH ROW EXECUTE FUNCTION require_verified_maintenance_publication_outputs();
