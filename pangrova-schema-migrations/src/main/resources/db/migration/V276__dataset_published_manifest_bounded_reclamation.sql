-- Released snapshots are terminal, but their physical locator metadata can be reclaimed gradually.
-- This changes no source pin or reader admission condition.
ALTER TABLE dataset_physical_split_manifests
    DROP CONSTRAINT dataset_physical_manifest_visibility,
    ADD COLUMN reclaim_steps BIGINT NOT NULL DEFAULT 0 CHECK (reclaim_steps>=0),
    ADD CONSTRAINT dataset_physical_manifest_visibility CHECK (
        (publication_state='SEALED' AND intake_build_id IS NULL AND sealed_at IS NOT NULL AND reclaim_steps=0)
        OR (publication_state='PREPARING' AND intake_build_id IS NOT NULL AND sealed_at IS NULL
            AND page_count=0 AND reclaim_steps=0)
        OR (publication_state='RECLAIMING' AND intake_build_id IS NULL AND sealed_at IS NOT NULL)
    );
CREATE INDEX dataset_physical_manifest_retired_reclamation
    ON dataset_physical_split_manifests(reclaim_steps,sealed_at,tenant_id,catalog_name,
        schema_name,dataset_name,version) WHERE publication_state='RECLAIMING';

-- The ordinary release protocol makes this exact state terminal only after every reader has drained.
-- The reaper does not take a lock on the lifecycle parent while holding a reclamation row.
CREATE FUNCTION dataset_require_physical_retired_owner(p_tenant VARCHAR,p_catalog VARCHAR,
        p_schema VARCHAR,p_dataset VARCHAR,p_version BIGINT) RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM training_dataset_lifecycle d WHERE
            (d.tenant_id,d.catalog_name,d.schema_name,d.dataset_name,d.version)=
            (p_tenant,p_catalog,p_schema,p_dataset,p_version) AND d.pin_state='RELEASED'
            AND NOT EXISTS (SELECT 1 FROM training_dataset_read_leases r WHERE
                (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)=
                (p_tenant,p_catalog,p_schema,p_dataset,p_version) AND r.state<>'DRAINED')
    ) THEN
        RAISE EXCEPTION 'Physical Dataset metadata retains its exact source owner or active readers';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION dataset_guard_physical_manifest() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent training_dataset_lifecycle%ROWTYPE;
DECLARE intake dataset_physical_manifest_intakes%ROWTYPE;
BEGIN
    IF TG_OP='UPDATE' THEN
        IF TG_TABLE_NAME<>'dataset_physical_split_manifests' THEN
            RAISE EXCEPTION 'Physical Dataset manifest receipts are immutable';
        END IF;
        IF (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,
                OLD.plan_sha256,OLD.logical_manifest_sha256,OLD.storage_scope_sha256,OLD.member_count)
                IS DISTINCT FROM
               (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,
                NEW.plan_sha256,NEW.logical_manifest_sha256,NEW.storage_scope_sha256,NEW.member_count) THEN
            RAISE EXCEPTION 'Physical Dataset manifest receipts are immutable';
        END IF;
        IF (OLD.publication_state='SEALED' AND NEW.publication_state='RECLAIMING' AND NEW.reclaim_steps=0)
            OR (OLD.publication_state='RECLAIMING' AND NEW.publication_state='RECLAIMING'
                AND NEW.reclaim_steps=OLD.reclaim_steps+1) THEN
            IF NEW.sealed_at IS DISTINCT FROM OLD.sealed_at OR NEW.page_count<>OLD.page_count THEN
                RAISE EXCEPTION 'Physical Dataset retired manifest receipts are immutable';
            END IF;
            PERFORM dataset_require_physical_retired_owner(OLD.tenant_id,OLD.catalog_name,
                OLD.schema_name,OLD.dataset_name,OLD.version);
            RETURN NEW;
        END IF;
        IF OLD.publication_state<>'PREPARING' OR NEW.publication_state<>'SEALED' THEN
            RAISE EXCEPTION 'Physical Dataset manifest receipts are immutable';
        END IF;
        SELECT * INTO intake FROM dataset_physical_manifest_intakes
            WHERE build_id=OLD.intake_build_id FOR UPDATE;
        IF NOT FOUND OR intake.reclaiming OR NOT intake.frozen OR intake.member_count<>NEW.member_count
            OR intake.prepared_member_count<>NEW.member_count
            OR intake.prepared_page_count<>NEW.page_count
            OR NEW.sealed_at>=intake.lease_until THEN
            RAISE EXCEPTION 'Physical Dataset prepared manifest is incomplete';
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN
        -- An inactive intake is marked reclaiming by its exact owner or reaper.
        -- Its unpublished page/header inventory is not protected by a reader lease.
        IF EXISTS (
            SELECT 1 FROM dataset_physical_split_manifests m
            WHERE (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version,m.plan_sha256)=
                (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,OLD.plan_sha256)
            AND m.publication_state='PREPARING' AND NOT EXISTS (
                SELECT 1 FROM dataset_physical_manifest_intakes i
                WHERE i.build_id=m.intake_build_id AND NOT i.reclaiming)
        ) THEN
            RETURN OLD;
        END IF;
        PERFORM dataset_require_physical_retired_owner(OLD.tenant_id,OLD.catalog_name,
            OLD.schema_name,OLD.dataset_name,OLD.version);
        IF NOT EXISTS (
            SELECT 1 FROM dataset_physical_split_manifests m WHERE
                (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version,m.plan_sha256)=
                (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,OLD.plan_sha256)
                AND m.publication_state='RECLAIMING'
        ) THEN
            RAISE EXCEPTION 'Physical Dataset retired root has not entered reclamation';
        END IF;
        IF TG_TABLE_NAME='dataset_physical_split_manifests' AND EXISTS (
            SELECT 1 FROM dataset_physical_split_pages p WHERE
                (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.plan_sha256)=
                (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,OLD.plan_sha256)
        ) THEN
            RAISE EXCEPTION 'Physical Dataset retired root has not drained its pages';
        END IF;
        RETURN OLD;
    END IF;
    SELECT * INTO parent FROM training_dataset_lifecycle WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
    IF parent.state IS DISTINCT FROM 'PUBLISHED' OR parent.pin_state IS DISTINCT FROM 'PINNED'
        OR parent.read_strategy IS DISTINCT FROM 'SNAPSHOT'
        OR (SELECT count(*) FROM dataset_source_retention_members WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version))<>1
        OR NOT EXISTS (SELECT 1 FROM dataset_source_retention_members m WHERE
            (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND m.ordinal=0 AND m.pin_state='PINNED' AND m.pin_owner=parent.pin_owner
            AND m.source_identity=parent.snapshot_source_identity AND m.source_id=parent.source_id
            AND m.source_snapshot=parent.source_snapshot AND m.source_location=parent.source_location
            AND m.source_catalog_sha256=parent.source_catalog_sha256) THEN
        RAISE EXCEPTION 'Physical manifest requires the live published scalar Dataset owner';
    END IF;
    IF TG_TABLE_NAME='dataset_physical_split_manifests' THEN
        IF NEW.logical_manifest_sha256 IS DISTINCT FROM parent.snapshot_manifest_sha256
            OR NEW.sealed_at>=parent.retention_until THEN
            RAISE EXCEPTION 'Physical manifest differs from the immutable logical publication';
        END IF;
        IF TG_OP='INSERT' AND NEW.publication_state='RECLAIMING' THEN
            RAISE EXCEPTION 'Physical Dataset retired metadata must originate from a published seal';
        END IF;
        IF TG_OP='INSERT' AND NEW.publication_state='PREPARING' THEN
            SELECT * INTO intake FROM dataset_physical_manifest_intakes
                WHERE build_id=NEW.intake_build_id FOR UPDATE;
            IF NOT FOUND OR intake.reclaiming OR NOT intake.frozen OR intake.prepared_member_count<>0
                OR (intake.tenant_id,intake.catalog_name,intake.schema_name,intake.dataset_name,intake.version,
                    intake.logical_manifest_sha256,intake.storage_scope_sha256,intake.member_count)
                    IS DISTINCT FROM
                   (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,
                    NEW.logical_manifest_sha256,NEW.storage_scope_sha256,NEW.member_count) THEN
                RAISE EXCEPTION 'Physical Dataset preparation differs from the frozen intake';
            END IF;
        END IF;
    END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION dataset_guard_physical_page_insert() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE root dataset_physical_split_manifests%ROWTYPE;
DECLARE intake dataset_physical_manifest_intakes%ROWTYPE;
DECLARE selected_count INTEGER;
DECLARE selected_last VARCHAR(64);
BEGIN
    SELECT * INTO root FROM dataset_physical_split_manifests WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF NOT FOUND THEN
        -- Bounded legacy pre-sealed page input still uses the deferred complete-header guard.
        RETURN NEW;
    END IF;
    IF root.publication_state<>'PREPARING' THEN
        RAISE EXCEPTION 'Physical Dataset manifest is already sealed';
    END IF;
    SELECT * INTO intake FROM dataset_physical_manifest_intakes
        WHERE build_id=root.intake_build_id FOR UPDATE;
    IF NOT FOUND OR intake.reclaiming OR NOT intake.frozen OR NEW.plan_sha256<>root.plan_sha256
        OR NEW.ordinal<>intake.prepared_page_count
        OR NEW.previous_member_id<>intake.prepared_last_member_id
        OR NEW.member_count>intake.member_count-intake.prepared_member_count THEN
        RAISE EXCEPTION 'Physical Dataset page differs from its exact preparation progress';
    END IF;
    -- The index narrows proof to one page plus one row, never a whole-generation scan.
    SELECT count(*),max(member_id) INTO selected_count,selected_last FROM (
        SELECT member_id FROM dataset_physical_manifest_intake_members
        WHERE build_id=intake.build_id AND member_id>NEW.previous_member_id COLLATE "C"
            AND member_id<=NEW.last_member_id COLLATE "C"
        ORDER BY member_id LIMIT 257
    ) selected;
    IF selected_count<>NEW.member_count OR selected_last IS DISTINCT FROM NEW.last_member_id THEN
        RAISE EXCEPTION 'Physical Dataset page does not cover its complete intake range';
    END IF;
    UPDATE dataset_physical_manifest_intakes SET prepared_page_count=prepared_page_count+1,
        prepared_member_count=prepared_member_count+NEW.member_count, prepared_last_member_id=NEW.last_member_id
        WHERE build_id=intake.build_id;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION dataset_reclaim_physical_manifest() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.pin_state='RELEASED' AND OLD.pin_state IS DISTINCT FROM NEW.pin_state THEN
        UPDATE dataset_physical_split_manifests SET publication_state='RECLAIMING' WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND publication_state='SEALED';
    END IF;
    RETURN NEW;
END $$;
