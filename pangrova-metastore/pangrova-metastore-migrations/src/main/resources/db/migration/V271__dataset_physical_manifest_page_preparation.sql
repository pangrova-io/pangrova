-- A frozen intake can commit bounded V253 pages independently, without exposing them.
-- The existing manifest row is the single visibility boundary, not a second page inventory.
ALTER TABLE dataset_physical_manifest_intakes
    ADD COLUMN prepared_page_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN prepared_member_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN prepared_last_member_id VARCHAR(64) COLLATE "C" NOT NULL DEFAULT '',
    ADD CONSTRAINT dataset_physical_intake_page_progress CHECK (
        prepared_page_count BETWEEN 0 AND prepared_member_count
        AND prepared_member_count BETWEEN 0 AND member_count
        AND ((prepared_page_count=0 AND prepared_last_member_id='')
             OR (prepared_page_count>0 AND prepared_last_member_id ~ '^[0-9a-f]{64}$'))
    );

ALTER TABLE dataset_physical_split_manifests
    ALTER COLUMN sealed_at DROP NOT NULL,
    ADD COLUMN publication_state VARCHAR(12) NOT NULL DEFAULT 'SEALED',
    ADD COLUMN intake_build_id VARCHAR(36) UNIQUE REFERENCES dataset_physical_manifest_intakes(build_id)
        DEFERRABLE INITIALLY DEFERRED,
    ADD CONSTRAINT dataset_physical_manifest_visibility CHECK (
        (publication_state='SEALED' AND intake_build_id IS NULL AND sealed_at IS NOT NULL)
        OR (publication_state='PREPARING' AND intake_build_id IS NOT NULL AND sealed_at IS NULL AND page_count=0)
    );

CREATE OR REPLACE FUNCTION dataset_guard_physical_manifest() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent training_dataset_lifecycle%ROWTYPE;
DECLARE intake dataset_physical_manifest_intakes%ROWTYPE;
BEGIN
    IF TG_OP='UPDATE' THEN
        IF TG_TABLE_NAME<>'dataset_physical_split_manifests' THEN
            RAISE EXCEPTION 'Physical Dataset manifest receipts are immutable';
        END IF;
        IF OLD.publication_state<>'PREPARING' OR NEW.publication_state<>'SEALED'
            OR (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,
                OLD.plan_sha256,OLD.logical_manifest_sha256,OLD.storage_scope_sha256,OLD.member_count)
                IS DISTINCT FROM
               (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,
                NEW.plan_sha256,NEW.logical_manifest_sha256,NEW.storage_scope_sha256,NEW.member_count) THEN
            RAISE EXCEPTION 'Physical Dataset manifest receipts are immutable';
        END IF;
        SELECT * INTO intake FROM dataset_physical_manifest_intakes
            WHERE build_id=OLD.intake_build_id FOR UPDATE;
        IF NOT FOUND OR NOT intake.frozen OR intake.member_count<>NEW.member_count
            OR intake.prepared_member_count<>NEW.member_count
            OR intake.prepared_page_count<>NEW.page_count
            OR NEW.sealed_at>=intake.lease_until THEN
            RAISE EXCEPTION 'Physical Dataset prepared manifest is incomplete';
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN
        -- An expired intake has already been removed by its exact owner or reaper.
        -- Its unpublished page/header inventory is not protected by a reader lease.
        IF EXISTS (
            SELECT 1 FROM dataset_physical_split_manifests m
            WHERE (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version,m.plan_sha256)=
                (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,OLD.plan_sha256)
            AND m.publication_state='PREPARING' AND NOT EXISTS (
                SELECT 1 FROM dataset_physical_manifest_intakes i WHERE i.build_id=m.intake_build_id)
        ) THEN
            RETURN OLD;
        END IF;
        SELECT * INTO parent FROM training_dataset_lifecycle WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version);
        IF parent.pin_state IS DISTINCT FROM 'RELEASED' THEN
            RAISE EXCEPTION 'Physical Dataset metadata retains its exact source owner';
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
        IF TG_OP='INSERT' AND NEW.publication_state='PREPARING' THEN
            SELECT * INTO intake FROM dataset_physical_manifest_intakes
                WHERE build_id=NEW.intake_build_id FOR UPDATE;
            IF NOT FOUND OR NOT intake.frozen OR intake.prepared_member_count<>0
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
    IF root.publication_state='SEALED' THEN
        RAISE EXCEPTION 'Physical Dataset manifest is already sealed';
    END IF;
    SELECT * INTO intake FROM dataset_physical_manifest_intakes
        WHERE build_id=root.intake_build_id FOR UPDATE;
    IF NOT FOUND OR NOT intake.frozen OR NEW.plan_sha256<>root.plan_sha256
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

CREATE OR REPLACE FUNCTION dataset_assert_physical_manifest_complete() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE pages INTEGER; members BIGINT; last_ordinal INTEGER;
BEGIN
    IF NEW.publication_state='PREPARING' THEN
        -- Every later page transaction contributes an atomic bounded continuity proof.
        RETURN NEW;
    END IF;
    SELECT count(*),coalesce(sum(member_count),0),coalesce(max(ordinal),-1)
      INTO pages,members,last_ordinal FROM dataset_physical_split_pages WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,NEW.plan_sha256);
    IF pages<>NEW.page_count OR members<>NEW.member_count OR last_ordinal<>pages-1 THEN
        RAISE EXCEPTION 'Physical Dataset manifest is incomplete';
    END IF;
    IF EXISTS (SELECT 1 FROM dataset_physical_split_pages p
        LEFT JOIN dataset_physical_split_pages prev ON
            (prev.tenant_id,prev.catalog_name,prev.schema_name,prev.dataset_name,prev.version)=
            (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version) AND prev.ordinal=p.ordinal-1
        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
        AND p.ordinal>0 AND p.previous_member_id IS DISTINCT FROM prev.last_member_id) THEN
        RAISE EXCEPTION 'Physical Dataset manifest page chain is incomplete';
    END IF;
    RETURN NEW;
END $$;

-- The root FK is deferred: cleanup first proves that the exact private build no longer exists,
-- then removes only its unsealed inventory. A published/SEALED root has severed this reference.
CREATE FUNCTION dataset_reclaim_prepared_physical_pages() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM dataset_physical_split_pages p USING dataset_physical_split_manifests m WHERE
        (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.plan_sha256)=
        (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version,m.plan_sha256)
        AND m.publication_state='PREPARING' AND m.intake_build_id=OLD.build_id;
    DELETE FROM dataset_physical_split_manifests
        WHERE publication_state='PREPARING' AND intake_build_id=OLD.build_id;
    RETURN OLD;
END $$;
CREATE TRIGGER dataset_physical_manifest_intake_prepared_reclaim
    AFTER DELETE ON dataset_physical_manifest_intakes
    FOR EACH ROW EXECUTE FUNCTION dataset_reclaim_prepared_physical_pages();
