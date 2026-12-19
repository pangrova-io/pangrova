-- Keep the exact physical locator. Two different original scan occurrences may
-- legitimately read the same retained object; uniqueness remains exact within an occurrence.
ALTER TABLE dataset_physical_manifest_intake_members
    ADD COLUMN occurrence_id INTEGER NOT NULL DEFAULT 0 CHECK (occurrence_id >= 0 AND occurrence_id < 16);
ALTER TABLE dataset_physical_manifest_intake_members
    DROP CONSTRAINT dataset_physical_intake_locator_unique,
    ADD CONSTRAINT dataset_physical_intake_locator_unique
    UNIQUE (build_id,occurrence_id,locator_domain,locator_key,locator_revision);
ALTER TABLE dataset_physical_manifest_intake_members ALTER COLUMN occurrence_id DROP DEFAULT;

-- A vector uses the existing complete retained publication transaction, never scalar admission.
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
        OR parent.read_strategy IS DISTINCT FROM 'SNAPSHOT' THEN
        RAISE EXCEPTION 'Physical manifest requires the live published Dataset owner';
    END IF;
    IF parent.public_snapshot_vector THEN
        -- Reuse every established source/pin/accepted-Paimon and logical vector invariant.
        PERFORM dataset_require_member_projection(parent);
        IF parent.snapshot_member_vector IS NULL
            OR parent.snapshot_member_vector IS DISTINCT FROM dataset_snapshot_member_vector(parent) THEN
            RAISE EXCEPTION 'Physical manifest requires the complete live published source vector';
        END IF;
        IF TG_OP='INSERT' THEN
            IF TG_TABLE_NAME='dataset_physical_split_manifests' THEN
                IF NEW.publication_state<>'PREPARING' THEN
                    RAISE EXCEPTION 'Physical vector requires its original frozen intake';
                END IF;
            ELSIF NOT EXISTS (
                SELECT 1 FROM dataset_physical_split_manifests m WHERE
                    (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version,m.plan_sha256)=
                    (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,NEW.plan_sha256)
                    AND m.publication_state='PREPARING') THEN
                RAISE EXCEPTION 'Physical vector page requires its original prepared root';
            END IF;
        END IF;
    ELSE
        IF (SELECT count(*) FROM dataset_source_retention_members WHERE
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
