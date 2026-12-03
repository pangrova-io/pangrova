-- The same immutable Stage child intent now has a private exact row projection state.
-- This does not admit a query, write, physical publication or accepted table member.
ALTER TABLE stage_import_write_bindings
    ADD COLUMN publication_mode TEXT NOT NULL DEFAULT 'GOVERNED_CONTENT',
    ADD COLUMN exact_key_generation UUID,
    ADD COLUMN exact_row_locators JSONB,
    ADD CONSTRAINT stage_write_intent_mode CHECK (
        (publication_mode='GOVERNED_CONTENT' AND exact_key_generation IS NULL AND exact_row_locators IS NULL)
        OR (publication_mode='EXACT_VERSIONED' AND exact_key_generation IS NOT NULL
            AND exact_row_locators IS NOT NULL AND jsonb_typeof(exact_row_locators)='array'));

-- Keep the existing governed-only entry guard. The new exact branch has its own positive evidence
-- validation and remains an unpublished private intent, not a governed or qualified child.
DROP TRIGGER reject_stage_exact_publication_legacy_child ON stage_import_write_bindings;
CREATE TRIGGER reject_stage_exact_publication_legacy_child BEFORE INSERT ON stage_import_write_bindings
    FOR EACH ROW WHEN (NEW.publication_mode='GOVERNED_CONTENT')
    EXECUTE FUNCTION reject_stage_exact_publication_legacy_completion();

CREATE FUNCTION require_stage_exact_row_intent() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE manifest stage_import_manifests%ROWTYPE;
DECLARE expected INTEGER;
DECLARE matched INTEGER;
BEGIN
    SELECT * INTO manifest FROM stage_import_manifests WHERE import_id=NEW.import_id FOR UPDATE;
    IF NOT FOUND OR manifest.aborted OR manifest.snapshot_version IS NOT NULL THEN
        RAISE EXCEPTION 'Private Stage exact row intent requires an open immutable manifest';
    END IF;
    -- Serialize against normal child admission by that exact execution identity, not across tenants/jobs.
    PERFORM pg_advisory_xact_lock(207578820,hashtext(NEW.child_execution_id));
    IF EXISTS(SELECT 1 FROM execution_anchor WHERE execution_id=NEW.child_execution_id)
        OR EXISTS(SELECT 1 FROM query_state_journal WHERE query_id=NEW.child_execution_id)
        OR EXISTS(SELECT 1 FROM write_commit_journal WHERE query_id=NEW.child_execution_id)
        OR EXISTS(SELECT 1 FROM write_commit_receipts WHERE query_id=NEW.child_execution_id)
        OR EXISTS(SELECT 1 FROM managed_source_publications WHERE execution_id=NEW.child_execution_id)
        OR EXISTS(SELECT 1 FROM stage_import_copy_admissions
                  WHERE import_id=NEW.import_id AND closed_result_sha256 IS NULL) THEN
        RAISE EXCEPTION 'Private Stage exact row intent requires no existing child or unresolved copy';
    END IF;
    SELECT count(*) INTO expected FROM stage_import_manifest_sources WHERE import_id=NEW.import_id;
    IF expected<=0 OR expected>4096 OR jsonb_array_length(NEW.exact_row_locators)<>expected
        OR NEW.binding_json->>'childExecutionId' IS DISTINCT FROM NEW.child_execution_id
        OR NEW.binding_json->>'destinationTableId' IS DISTINCT FROM manifest.table_id
        OR NEW.binding_json->'expectedRows' IS DISTINCT FROM to_jsonb(expected) THEN
        RAISE EXCEPTION 'Private Stage exact row intent must cover its immutable manifest';
    END IF;
    WITH ordered_sources AS (
        SELECT source.source_sha256, entry.ordinal
        FROM jsonb_array_elements(manifest.manifest_json->'sources') WITH ORDINALITY AS entry(value,ordinal)
        JOIN stage_import_manifest_sources source ON source.import_id=NEW.import_id
            AND source.relative_path=entry.value->>'relativePath'
    ), positive AS (
        SELECT DISTINCT a.source_sha256,j.selected_publication_id,p.blob_tenant_scope,p.content_sha256
        FROM stage_import_copy_admissions a
        JOIN stage_import_copy_receipts p ON p.import_id=a.import_id AND p.source_sha256=a.source_sha256
        JOIN stage_import_exact_joined_selections j ON j.nonce_sha256=a.nonce_sha256
            AND j.closed_result_sha256=a.closed_result_sha256
        WHERE a.import_id=NEW.import_id AND a.execution_id=manifest.execution_id
            AND a.manifest_sha256=manifest.manifest_sha256 AND a.closed_kind='RESULT'
            AND a.closed_succeeded AND a.redeemed
            AND a.closed_result_sha256=encode(sha256(a.closed_result_bytes),'hex')
            AND stage_exact_joined_selection_matches(j.nonce_sha256,j.candidate_publication_id,
                j.selected_publication_id)
    ), locator_identity AS (
        SELECT ordered.ordinal,ordered.source_sha256,
            'pangrova-blob://exact/'||positive.blob_tenant_scope||'/'||
                positive.selected_publication_id||'/'||NEW.exact_key_generation||'/' AS prefix,
            '/'||positive.content_sha256 AS suffix
        FROM ordered_sources ordered JOIN positive USING(source_sha256)
    )
    SELECT count(*) INTO matched FROM locator_identity expected_identity
    JOIN jsonb_array_elements(NEW.exact_row_locators) WITH ORDINALITY AS item(value,ordinal)
        ON item.ordinal=expected_identity.ordinal
    WHERE jsonb_typeof(item.value)='object'
        AND item.value ?& ARRAY['sourceSha256','uri']
        AND item.value - ARRAY['sourceSha256','uri'] = '{}'::jsonb
        AND jsonb_typeof(item.value->'sourceSha256')='string' AND jsonb_typeof(item.value->'uri')='string'
        AND item.value->>'sourceSha256'=expected_identity.source_sha256
        AND left(item.value->>'uri',length(expected_identity.prefix))=expected_identity.prefix
        AND right(item.value->>'uri',length(expected_identity.suffix))=expected_identity.suffix
        AND length(item.value->>'uri')=length(expected_identity.prefix)+64+length(expected_identity.suffix)
        AND substring(item.value->>'uri' FROM length(expected_identity.prefix)+1 FOR 64) ~ '^[a-f0-9]{64}$';
    IF matched<>expected THEN
        RAISE EXCEPTION 'Private Stage exact row intent lacks retained original selection for every locator';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_stage_exact_row_intent BEFORE INSERT ON stage_import_write_bindings
    FOR EACH ROW WHEN (NEW.publication_mode='EXACT_VERSIONED')
    EXECUTE FUNCTION require_stage_exact_row_intent();

-- Keep the actual child-admission gate closed in the database. The private intent freezes one
-- proposed identity but grants no execution, SQL acceptance, redo or format publication.
CREATE FUNCTION reject_unqualified_stage_exact_child() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE child TEXT;
BEGIN
    IF TG_TABLE_NAME IN ('execution_anchor','managed_source_publications') THEN
        child := NEW.execution_id;
    ELSE
        child := NEW.query_id;
    END IF;
    PERFORM pg_advisory_xact_lock(207578820,hashtext(child));
    IF EXISTS(SELECT 1 FROM stage_import_write_bindings WHERE child_execution_id=child
                  AND publication_mode='EXACT_VERSIONED') THEN
        RAISE EXCEPTION 'Private exact Stage intent has no qualified child admission';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER reject_unqualified_stage_exact_anchor BEFORE INSERT ON execution_anchor
    FOR EACH ROW EXECUTE FUNCTION reject_unqualified_stage_exact_child();
CREATE TRIGGER reject_unqualified_stage_exact_query BEFORE INSERT ON query_state_journal
    FOR EACH ROW EXECUTE FUNCTION reject_unqualified_stage_exact_child();
CREATE TRIGGER reject_unqualified_stage_exact_redo BEFORE INSERT ON write_commit_journal
    FOR EACH ROW EXECUTE FUNCTION reject_unqualified_stage_exact_child();
CREATE TRIGGER reject_unqualified_stage_exact_receipt BEFORE INSERT ON write_commit_receipts
    FOR EACH ROW EXECUTE FUNCTION reject_unqualified_stage_exact_child();
CREATE TRIGGER reject_unqualified_stage_exact_publication BEFORE INSERT ON managed_source_publications
    FOR EACH ROW EXECUTE FUNCTION reject_unqualified_stage_exact_child();
