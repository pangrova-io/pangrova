-- Ordinary stable-row mutations retain the same accepted parent and final
-- owner as APPEND. Only a positive-version S3 publication is eligible.
CREATE OR REPLACE FUNCTION require_current_ordinary_final_owner(owner_fingerprint TEXT)
RETURNS managed_source_publications LANGUAGE plpgsql AS $$
DECLARE original managed_source_publications%ROWTYPE;
BEGIN
    SELECT p.* INTO original FROM managed_source_publications p
      JOIN managed_source_exact_closure_intents ci ON ci.fingerprint=p.fingerprint
      JOIN write_commit_journal w ON w.query_id=p.execution_id AND w.commit_fingerprint=p.fingerprint
      JOIN execution_anchor x ON x.execution_id=p.execution_id
      JOIN managed_source_heads h ON h.catalog_name=p.catalog_name AND h.catalog_incarnation=p.catalog_incarnation
          AND h.tenant_id=p.tenant_id AND h.schema_name=p.schema_name AND h.table_name=p.table_name
      JOIN table_control_registry z ON z.catalog_name=p.catalog_name AND z.catalog_incarnation_id=p.catalog_incarnation
          AND z.catalog_revision=p.catalog_revision AND z.schema_name=p.schema_name AND z.table_name=p.table_name
      JOIN table_control_name_reservation n ON n.table_id=z.table_id
      JOIN catalog_definitions d ON d.name=p.catalog_name AND d.incarnation_id=p.catalog_incarnation
          AND d.revision=p.catalog_revision
      WHERE p.fingerprint=owner_fingerprint AND p.state IN ('PREPARING','PREPARED')
        AND p.published_version=p.base_version+1
        AND ((p.base_version=0 AND ci.base_membership IS NULL AND p.inherited_membership IS NULL)
            OR (p.base_version>0 AND EXISTS (
                SELECT 1 FROM managed_source_publications b
                JOIN managed_source_exact_closure_seals bs ON bs.fingerprint=b.fingerprint
                WHERE b.fingerprint=ci.base_membership AND b.state='ACCEPTED'
                  AND b.published_version=p.base_version AND b.published_version=b.base_version+1
                  AND b.catalog_name=p.catalog_name AND b.catalog_incarnation=p.catalog_incarnation
                  AND b.catalog_revision=p.catalog_revision AND b.tenant_id=p.tenant_id
                  AND b.table_id=p.table_id AND b.dataset_uri=p.dataset_uri AND b.generation=p.generation
                  AND (EXISTS (SELECT 1 FROM iceberg_object_owners bo
                      WHERE bo.ordinary_publication_fingerprint=b.fingerprint AND bo.fingerprint=b.fingerprint)
                      OR ordinary_append_mutation_parent(b))
                  AND b.schema_sha256=p.schema_sha256 AND b.exact_receipt_protocol=3
                  AND b.exact_revision_scope_sha256=p.exact_revision_scope_sha256
            )))
        AND (p.dataset_uri LIKE 'oss://%' OR p.dataset_uri LIKE 's3://%') AND p.exact_receipt_protocol=3
        AND p.manifest_relative_path='_pangrova/prepared/'||p.fingerprint||'.manifest'
        AND ci.scope_sha256=p.exact_revision_scope_sha256
        AND ((w.write_mode='INSERT' AND ci.base_membership IS NOT DISTINCT FROM p.inherited_membership)
            OR (w.write_mode IN ('UPDATE','MERGE') AND p.base_version>0 AND p.dataset_uri LIKE 's3://%'
                AND ci.base_membership=p.inherited_membership)
            OR (w.write_mode='OVERWRITE' AND p.inherited_membership IS NULL
                AND (p.dataset_uri LIKE 's3://%'
                    OR (p.dataset_uri LIKE 'oss://%' AND p.base_version>0 AND ci.base_membership IS NOT NULL))))
        AND h.table_id=p.table_id AND h.dataset_uri=p.dataset_uri AND h.generation=p.generation
        AND h.revision=p.base_revision AND h.visible_version=p.base_version AND h.schema_sha256=p.schema_sha256
        AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
        AND z.format_table_uuid=p.table_id AND z.format_location=p.dataset_uri
        AND n.catalog_name=z.catalog_name AND n.schema_name=z.schema_name AND n.table_name=z.table_name
        AND d.state='ACTIVE' AND d.provider='lance'
        AND w.tenant_id=p.tenant_id AND w.catalog_name=p.catalog_name AND w.table_name=p.schema_name||'.'||p.table_name
        AND w.base_snapshot_id=p.base_version AND w.state='PENDING' AND w.publication_started
        AND w.published_version IS NULL AND w.owner_id=p.intent_owner_id
        AND w.owner_incarnation=p.intent_owner_incarnation AND w.execution_fencing_token=p.intent_owner_token
        AND x.expires_at>clock_timestamp() AND x.recovery_drain_state<>2
        AND (x.fencing_token>w.execution_fencing_token OR
            (x.fencing_token=w.execution_fencing_token AND x.owner_id=w.owner_id
                AND x.owner_incarnation=w.owner_incarnation))
        AND EXISTS (
            SELECT 1 FROM iceberg_object_owners o
            JOIN physical_write_issuance_inventory i ON i.event_id=o.worker_write_issuance_event
            JOIN write_commit_reserved_objects txn ON txn.fingerprint=o.fingerprint
                AND txn.ordinary_slot_role IN ('TRANSACTION','EMPTY_TRANSACTION') AND txn.state='VERIFIED'
            LEFT JOIN write_commit_reserved_objects data ON data.fingerprint=o.fingerprint
                AND data.ordinary_slot_role='DATA'
            WHERE i.query_id=p.execution_id
                AND (p.dataset_uri LIKE 'oss://%' OR (i.physical_write_allocation ? 'ordinaryTransaction'
                    AND ordinary_transaction_extent_valid(i.physical_write_allocation)))
                AND txn.provider=upper(split_part(p.dataset_uri,'://',1))
                AND (i.physical_write_allocation->>'baseSnapshotId')=p.base_version::text
                AND o.worker_write_scope_sha256=p.exact_revision_scope_sha256
                AND txn.control_table_id=z.table_id AND txn.storage_scope=p.exact_revision_scope_sha256
                AND ((txn.ordinary_slot_role='TRANSACTION' AND data.state='VERIFIED'
                      AND data.control_table_id=z.table_id AND data.storage_scope=txn.storage_scope
                      AND data.provider=txn.provider
                      AND NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects bad
                          WHERE bad.fingerprint=o.fingerprint AND bad.ordinary_slot_role='DATA'
                            AND (bad.state<>'VERIFIED' OR bad.control_table_id<>z.table_id
                              OR bad.storage_scope<>txn.storage_scope OR bad.provider<>txn.provider)))
                     OR (txn.ordinary_slot_role='EMPTY_TRANSACTION' AND data.fingerprint IS NULL))
                AND (i.retired OR EXISTS (
                    SELECT 1 FROM task_state_journal t WHERE t.query_id=i.query_id AND t.task_id=i.task_id
                        AND t.worker_id=i.worker_id AND t.coordinator_id=i.coordinator_id
                        AND t.owner_incarnation=i.owner_incarnation AND t.owner_fencing_token=i.owner_fencing_token
                        AND t.state='FINISHED' AND t.report_sequence>0)))
        FOR SHARE OF p,ci,w,x,h,z,n,d;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Final ordinary metadata requires its original pending publication and terminal slots';
    END IF;
    RETURN original;
END $$;

-- The SDK returns the sorted DATA objects fully superseded by this transaction.
-- Keep this bounded list on the existing joined ACK. Recovering the original
-- digest after the Worker exits must never require a new SDK invocation.
ALTER TABLE managed_source_prepare_invocations ADD COLUMN removed_data_paths TEXT[] NOT NULL DEFAULT '{}'
    CHECK (removed_data_paths='{}' OR (state='DRAINED' AND frozen_stage_observed_sha256 IS NULL
        AND array_ndims(removed_data_paths)=1 AND array_lower(removed_data_paths,1)=1
        AND cardinality(removed_data_paths) BETWEEN 1 AND 256
        AND array_position(removed_data_paths,NULL) IS NULL));

DO $migration$
DECLARE owner_schema TEXT := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE OR REPLACE FUNCTION %1$I.retain_managed_source_exact_closure_ack() RETURNS trigger LANGUAGE plpgsql AS $body$
BEGIN
    IF EXISTS (SELECT 1 FROM %1$I.managed_source_exact_closure_intents i WHERE i.fingerprint=OLD.fingerprint)
        AND ((OLD.state='DRAINED' AND NEW IS DISTINCT FROM OLD)
            OR (to_jsonb(NEW)-'state'-'response_sha256'-'drained_at'-'frozen_stage_observed_sha256'-'removed_data_paths')
                IS DISTINCT FROM
               (to_jsonb(OLD)-'state'-'response_sha256'-'drained_at'-'frozen_stage_observed_sha256'-'removed_data_paths'))
        THEN RAISE EXCEPTION 'Original exact closure ACK is immutable';
    END IF;
    RETURN NEW;
END;
$body$
$definition$,owner_schema);

    EXECUTE format($definition$
CREATE FUNCTION %1$I.require_ordinary_lance_removed_data() RETURNS trigger LANGUAGE plpgsql AS $body$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.removed_data_paths<>'{}' THEN
            RAISE EXCEPTION 'Removed DATA requires its original issued invocation';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.removed_data_paths IS NOT DISTINCT FROM OLD.removed_data_paths THEN RETURN NEW; END IF;
    IF OLD.state<>'ISSUED' OR NEW.state<>'DRAINED' OR NOT EXISTS (
        SELECT 1 FROM %1$I.managed_source_publications p
        JOIN %1$I.managed_source_exact_closure_intents c ON c.fingerprint=p.fingerprint
            AND c.base_membership=p.inherited_membership
        JOIN %1$I.write_commit_journal w ON w.query_id=p.execution_id AND w.commit_fingerprint=p.fingerprint
        JOIN %1$I.iceberg_object_owners o ON o.ordinary_publication_fingerprint=p.fingerprint
            AND o.fingerprint=p.fingerprint
        WHERE p.fingerprint=OLD.fingerprint AND p.execution_id=OLD.execution_id AND p.state='PREPARING'
            AND p.base_version>0 AND p.dataset_uri LIKE 's3://%%' AND p.exact_receipt_protocol=3
            AND w.write_mode IN ('UPDATE','MERGE') AND w.state='PENDING' AND w.publication_started
            AND NEW.removed_data_paths=ARRAY(
                SELECT m.relative_path FROM %1$I.managed_source_exact_closure_members m
                WHERE m.fingerprint=c.base_membership AND m.relative_path=ANY(NEW.removed_data_paths)
                    AND m.relative_path LIKE 'data/%%.lance'
                ORDER BY m.relative_path COLLATE "C")
    ) THEN RAISE EXCEPTION 'Removed DATA differs from its original ordinary mutation parent'; END IF;
    RETURN NEW;
END;
$body$
$definition$,owner_schema);

    EXECUTE format($definition$
CREATE FUNCTION %1$I.require_ordinary_lance_mutation_members() RETURNS trigger LANGUAGE plpgsql AS $body$
BEGIN
    IF EXISTS (
        SELECT 1 FROM %1$I.managed_source_prepare_invocations i
        JOIN %1$I.managed_source_publications p ON p.fingerprint=i.fingerprint
        JOIN %1$I.write_commit_journal w ON w.query_id=p.execution_id AND w.commit_fingerprint=p.fingerprint
        JOIN %1$I.managed_source_exact_closure_members parent ON parent.fingerprint=p.inherited_membership
        LEFT JOIN %1$I.managed_source_exact_closure_members child ON child.fingerprint=p.fingerprint
            AND child.relative_path=parent.relative_path
        WHERE i.invocation_id=NEW.invocation_id AND i.fingerprint=NEW.fingerprint
            AND w.write_mode IN ('UPDATE','MERGE')
            AND CASE WHEN parent.relative_path=ANY(i.removed_data_paths)
                THEN child.relative_path IS NOT NULL
                ELSE child.receipt_fingerprint IS DISTINCT FROM parent.receipt_fingerprint END
    ) THEN RAISE EXCEPTION 'Ordinary mutation seal differs from the retained parent DATA receipts'; END IF;
    RETURN NEW;
END;
$body$
$definition$,owner_schema);
END;
$migration$;

CREATE TRIGGER require_ordinary_lance_removed_data BEFORE INSERT OR UPDATE ON managed_source_prepare_invocations
    FOR EACH ROW EXECUTE FUNCTION require_ordinary_lance_removed_data();
CREATE TRIGGER require_ordinary_lance_mutation_members BEFORE INSERT ON managed_source_exact_closure_seals
    FOR EACH ROW EXECUTE FUNCTION require_ordinary_lance_mutation_members();
