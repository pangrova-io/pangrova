-- Generalize the existing immutable mutation owner, not a parallel
-- publication or output table. Schema operations retain their original
-- evidence, while bounded stable-ID deletion preserves the schema.
DO $$
DECLARE
    schema_check text;
BEGIN
    SELECT conname INTO STRICT schema_check FROM pg_constraint
    WHERE conrelid='managed_source_schema_evolution_intents'::regclass
      AND contype='c' AND pg_get_constraintdef(oid) LIKE '%target_schema_sha256%base_schema_sha256%';
    EXECUTE format('ALTER TABLE managed_source_schema_evolution_intents DROP CONSTRAINT %I', schema_check);
END;
$$;
ALTER TABLE managed_source_schema_evolution_intents
    DROP CONSTRAINT managed_source_schema_evolution_change_shape,
    ALTER COLUMN field_id DROP NOT NULL,
    ALTER COLUMN source_name DROP NOT NULL,
    ADD COLUMN target_row_count BIGINT,
    ADD COLUMN selected_row_ids BIGINT[],
    ADD CONSTRAINT managed_source_mutation_target_schema_length CHECK(octet_length(target_schema_sha256)=32),
    ADD CONSTRAINT managed_source_mutation_change_shape CHECK(
        (operation='RENAME_COLUMN' AND target_schema_sha256<>base_schema_sha256
            AND field_id IS NOT NULL AND source_name IS NOT NULL
            AND target_name IS NOT NULL AND target_name<>source_name
            AND selected_row_ids IS NULL AND target_row_count IS NULL)
        OR (operation='DROP_COLUMN' AND target_schema_sha256<>base_schema_sha256
            AND field_id IS NOT NULL AND source_name IS NOT NULL AND lower(source_name)<>'_pangrova_logical_row_id'
            AND target_name IS NULL AND selected_row_ids IS NULL AND target_row_count IS NULL)
        OR (operation='DELETE_ROWS' AND target_schema_sha256=base_schema_sha256
            AND field_id IS NULL AND source_name IS NULL AND target_name IS NULL
            AND selected_row_ids IS NOT NULL AND cardinality(selected_row_ids) BETWEEN 1 AND 4096
            AND array_ndims(selected_row_ids)=1 AND array_lower(selected_row_ids,1)=1
            AND array_position(selected_row_ids,NULL) IS NULL AND target_row_count IS NOT NULL
            AND target_row_count>=0 AND target_row_count=row_count-cardinality(selected_row_ids))
    );

ALTER TABLE managed_source_schema_evolution_intents RENAME TO managed_source_mutation_intents;
ALTER TABLE managed_source_schema_mutation_preparations RENAME TO managed_source_mutation_preparations;

CREATE OR REPLACE FUNCTION require_managed_source_schema_evolution_base() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    current_head managed_source_heads%ROWTYPE;
    accepted_base managed_source_publications%ROWTYPE;
BEGIN
    IF NEW.operation='DELETE_ROWS' AND (SELECT count(DISTINCT id)
        FROM unnest(NEW.selected_row_ids) id)<>cardinality(NEW.selected_row_ids) THEN
        RAISE EXCEPTION 'Row deletion requires distinct stable IDs';
    END IF;
    -- Same lock ordering as source reservation: execution owner, head, accepted membership.
    IF NOT EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=NEW.execution_id
        AND a.owner_id=NEW.owner_id AND a.owner_incarnation=NEW.owner_incarnation
        AND a.fencing_token=NEW.owner_token AND a.expires_at>clock_timestamp()) THEN
        RAISE EXCEPTION 'Source mutation intent requires its current execution owner';
    END IF;
    SELECT * INTO current_head FROM managed_source_heads h
        WHERE h.catalog_name=NEW.catalog_name AND h.catalog_incarnation=NEW.catalog_incarnation
          AND h.tenant_id=NEW.tenant_id AND h.schema_name=NEW.schema_name AND h.table_name=NEW.table_name
        FOR UPDATE;
    IF NOT FOUND OR current_head.table_id<>NEW.table_id OR current_head.dataset_uri<>NEW.dataset_uri
      OR current_head.generation<>NEW.generation OR current_head.revision<>NEW.base_revision
      OR current_head.visible_version<>NEW.base_version OR current_head.schema_sha256<>NEW.base_schema_sha256
      OR current_head.row_count<>NEW.row_count OR current_head.payload=NEW.target_payload
      OR sha256(current_head.payload)<>NEW.base_payload_sha256 THEN
        RAISE EXCEPTION 'Source mutation intent requires the exact current source head';
    END IF;
    SELECT * INTO accepted_base FROM managed_source_publications p
        WHERE p.fingerprint=NEW.base_membership_id AND p.state='ACCEPTED'
        FOR SHARE;
    IF NOT FOUND OR accepted_base.catalog_name<>NEW.catalog_name
      OR accepted_base.catalog_incarnation<>NEW.catalog_incarnation
      OR accepted_base.catalog_revision<>NEW.base_origin_catalog_revision
      OR accepted_base.tenant_id<>NEW.tenant_id OR accepted_base.schema_name<>NEW.schema_name
      OR accepted_base.table_name<>NEW.table_name OR accepted_base.table_id<>NEW.table_id
      OR accepted_base.dataset_uri<>NEW.dataset_uri OR accepted_base.generation<>NEW.generation
      OR accepted_base.published_version<>NEW.base_version OR accepted_base.base_revision+1<>NEW.base_revision
      OR accepted_base.schema_sha256<>NEW.base_schema_sha256
      OR accepted_base.manifest_sha256 IS DISTINCT FROM NEW.base_manifest_sha256
      OR accepted_base.manifest_size IS DISTINCT FROM NEW.base_manifest_size
      OR accepted_base.naming_scheme IS DISTINCT FROM NEW.base_naming_scheme
      OR COALESCE(accepted_base.exact_revision_scope_sha256,'')<>NEW.base_revision_scope_sha256
      OR accepted_base.row_count IS DISTINCT FROM NEW.row_count
      OR accepted_base.payload IS DISTINCT FROM current_head.payload THEN
        RAISE EXCEPTION 'Source mutation intent requires the exact accepted base membership';
    END IF;
    IF EXISTS (SELECT 1 FROM managed_source_publications p
        WHERE p.catalog_name=NEW.catalog_name AND p.catalog_incarnation=NEW.catalog_incarnation
          AND p.tenant_id=NEW.tenant_id AND p.table_id=NEW.table_id AND p.generation=NEW.generation
          AND p.state IN ('PREPARING','PREPARED')) THEN
        RAISE EXCEPTION 'Source mutation intent cannot cross an unpublished source candidate';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION verify_managed_source_schema_mutation_preparation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    p managed_source_publications%ROWTYPE;
    i managed_source_mutation_intents%ROWTYPE;
    issued managed_source_prepare_invocations%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original source mutation evidence is immutable'; END IF;
    IF TG_OP='UPDATE' THEN
        IF (to_jsonb(NEW)-ARRAY['response_bytes','response_sha256','transaction_relative_path',
                'transaction_provider','transaction_scope_sha256','transaction_object_key','transaction_version_id',
                'transaction_size','transaction_sha256'])
              IS DISTINCT FROM
           (to_jsonb(OLD)-ARRAY['response_bytes','response_sha256','transaction_relative_path',
                'transaction_provider','transaction_scope_sha256','transaction_object_key','transaction_version_id',
                'transaction_size','transaction_sha256'])
           OR (OLD.response_bytes IS NOT NULL AND ROW(NEW.response_bytes,NEW.response_sha256)
                 IS DISTINCT FROM ROW(OLD.response_bytes,OLD.response_sha256))
           OR (OLD.transaction_relative_path IS NOT NULL AND ROW(NEW.transaction_relative_path,NEW.transaction_provider,
                 NEW.transaction_scope_sha256,NEW.transaction_object_key,NEW.transaction_version_id,
                 NEW.transaction_size,NEW.transaction_sha256)
                 IS DISTINCT FROM ROW(OLD.transaction_relative_path,OLD.transaction_provider,
                 OLD.transaction_scope_sha256,OLD.transaction_object_key,OLD.transaction_version_id,
                 OLD.transaction_size,OLD.transaction_sha256)) THEN
            RAISE EXCEPTION 'Original source mutation evidence is immutable';
        END IF;
    END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    SELECT * INTO i FROM managed_source_mutation_intents WHERE execution_id=NEW.execution_id;
    SELECT * INTO issued FROM managed_source_prepare_invocations WHERE invocation_id=NEW.invocation_id FOR SHARE;
    IF p.execution_id IS DISTINCT FROM i.execution_id OR p.inherited_membership IS DISTINCT FROM i.base_membership_id
        OR p.catalog_name<>i.catalog_name OR p.catalog_incarnation<>i.catalog_incarnation
        OR p.catalog_revision<>i.catalog_revision OR p.tenant_id<>i.tenant_id OR p.table_id<>i.table_id
        OR p.dataset_uri<>i.dataset_uri OR p.generation<>i.generation OR p.base_revision<>i.base_revision
        OR p.base_version<>i.base_version OR p.published_version<>i.target_version
        OR p.exact_revision_scope_sha256 IS DISTINCT FROM i.base_revision_scope_sha256
        OR p.manifest_relative_path <> '_pangrova/prepared/'||p.fingerprint||'.manifest'
        OR NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_intents c
            WHERE c.fingerprint=p.fingerprint AND c.base_membership=i.base_membership_id)
        OR issued.execution_id<>i.execution_id OR issued.fingerprint<>p.fingerprint OR issued.page_index<>0
        OR issued.after_path<>'' OR issued.request_sha256<>NEW.request_sha256 THEN
        RAISE EXCEPTION 'Source mutation requires the exact reserved source and original issued request';
    END IF;
    IF TG_OP='INSERT' AND (p.state<>'PREPARING' OR issued.state<>'ISSUED'
        OR NEW.response_bytes IS NOT NULL OR NEW.transaction_relative_path IS NOT NULL) THEN
        RAISE EXCEPTION 'Source mutation issuance cannot contain later evidence';
    END IF;
    IF NEW.response_bytes IS NOT NULL AND
        (issued.state<>'DRAINED' OR issued.response_sha256 IS DISTINCT FROM NEW.response_sha256) THEN
        RAISE EXCEPTION 'Mutation response must match the original joined producer receipt';
    END IF;
    IF NEW.transaction_relative_path IS NOT NULL AND
        (NEW.transaction_scope_sha256<>p.exact_revision_scope_sha256
        OR NEW.transaction_provider<>upper(split_part(p.dataset_uri,'://',1))
        OR NEW.transaction_object_key<>regexp_replace(p.dataset_uri,'^[a-z0-9]+://[^/]+/','')
             ||'/'||NEW.transaction_relative_path) THEN
        RAISE EXCEPTION 'Source mutation transaction must retain its exact storage revision';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION guard_managed_source_mutation_output() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
        m managed_source_mutation_preparations%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original mutation output is retained'; END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    SELECT * INTO m FROM managed_source_mutation_preparations WHERE fingerprint=NEW.fingerprint;
    IF m.response_bytes IS NULL
        OR NEW.scope_sha256<>p.exact_revision_scope_sha256
        OR NEW.provider<>upper(split_part(p.dataset_uri,'://',1))
        OR NEW.object_key<>regexp_replace(p.dataset_uri,'^[a-z0-9]+://[^/]+/','')||'/'||NEW.relative_path
        OR (NEW.kind='MANIFEST' AND NEW.relative_path<>p.manifest_relative_path)
        OR (NEW.kind='TRANSACTION' AND NEW.relative_path<>
            '_transactions/'||p.base_version::text||'-'||m.transaction_uuid::text||'.txn') THEN
        RAISE EXCEPTION 'Mutation output must retain the original joined candidate identity';
    END IF;
    IF TG_OP='INSERT' THEN
        IF p.state<>'PREPARING' OR NEW.state<>'RESERVED' THEN
            RAISE EXCEPTION 'Original mutation output must be reserved before PUT';
        END IF;
    ELSIF (to_jsonb(NEW)-ARRAY['state','version_id'])
          IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['state','version_id'])
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED' AND p.state='PREPARING')
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND OLD.version_id=NEW.version_id)) THEN
        RAISE EXCEPTION 'Invalid original mutation output progress';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION require_verified_schema_mutation_outputs() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state='ACCEPTED' AND OLD.state<>'ACCEPTED'
        AND EXISTS(SELECT 1 FROM managed_source_mutation_preparations m WHERE m.fingerprint=NEW.fingerprint)
        AND (NOT EXISTS (
            SELECT 1 FROM managed_source_mutation_outputs o
            JOIN managed_source_exact_closure_receipts r
              ON r.fingerprint=o.fingerprint AND r.relative_path=o.relative_path
            WHERE o.fingerprint=NEW.fingerprint AND o.state='VERIFIED' AND o.kind='MANIFEST'
              AND (r.provider,r.scope_sha256,r.object_key,r.version_id,r.size_bytes,r.content_sha256)
                  = (o.provider,o.scope_sha256,o.object_key,o.version_id,o.bytes,o.sha256))
          OR NOT EXISTS (
            SELECT 1 FROM managed_source_mutation_outputs o
            JOIN managed_source_mutation_preparations m USING(fingerprint)
            WHERE o.fingerprint=NEW.fingerprint AND o.state='VERIFIED' AND o.kind='TRANSACTION'
              AND (m.transaction_relative_path,m.transaction_provider,m.transaction_scope_sha256,
                   m.transaction_object_key,m.transaction_version_id,m.transaction_size,m.transaction_sha256)
                  = (o.relative_path,o.provider,o.scope_sha256,o.object_key,o.version_id,o.bytes,o.sha256))) THEN
        RAISE EXCEPTION 'Mutation acceptance requires both original verified output reservations';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION require_schema_mutation_adoption() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    m managed_source_mutation_preparations%ROWTYPE;
    i managed_source_mutation_intents%ROWTYPE;
BEGIN
    IF NEW.state<>'ACCEPTED' OR OLD.state='ACCEPTED' THEN RETURN NEW; END IF;
    SELECT * INTO m FROM managed_source_mutation_preparations WHERE fingerprint=NEW.fingerprint;
    IF NOT FOUND THEN
        IF EXISTS(SELECT 1 FROM managed_source_mutation_intents si
             WHERE si.execution_id=NEW.execution_id) THEN
            RAISE EXCEPTION 'Schema mutation lacks its original durable preparation';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO i FROM managed_source_mutation_intents WHERE execution_id=m.execution_id;
    IF i.operation='DELETE_ROWS' OR m.transaction_relative_path IS NULL OR m.response_bytes IS NULL
        OR NEW.schema_sha256<>i.target_schema_sha256 OR NEW.payload<>i.target_payload
        OR NEW.row_count<>i.row_count OR NEW.published_version<>i.target_version
        OR NOT EXISTS(SELECT 1 FROM managed_source_exact_closure_seals s
            WHERE s.fingerprint=m.fingerprint AND s.invocation_id=m.invocation_id
                AND s.response_sha256=m.response_sha256) THEN
        RAISE EXCEPTION 'Schema mutation acceptance requires its exact joined candidate and adoption evidence';
    END IF;
    RETURN NEW;
END;
$$;
