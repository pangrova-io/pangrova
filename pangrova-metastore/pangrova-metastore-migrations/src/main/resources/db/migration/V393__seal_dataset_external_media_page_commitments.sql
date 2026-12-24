-- Attach immutable ordinal page commitments to the existing root without changing its canonical SHA.
-- A read may now verify only the selected page instead of reloading an entire media manifest.
ALTER TABLE training_dataset_external_media_roots ADD COLUMN page_sha256s TEXT[];
ALTER TABLE training_dataset_external_media_roots DISABLE TRIGGER guard_dataset_external_media_root;
UPDATE training_dataset_external_media_roots r
SET page_sha256s = (SELECT array_agg(p.page_sha256::text ORDER BY p.ordinal)
       FROM training_dataset_external_media_pages p
       WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
           = (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version));
ALTER TABLE training_dataset_external_media_roots ENABLE TRIGGER guard_dataset_external_media_root;

ALTER TABLE training_dataset_external_media_roots
    ALTER COLUMN page_sha256s SET NOT NULL,
    ADD CONSTRAINT dataset_media_root_page_commitments
    CHECK (array_lower(page_sha256s,1) = 1 AND array_position(page_sha256s,NULL) IS NULL
        AND cardinality(page_sha256s) = ((proof_metadata->>'memberCount')::integer + 7) / 8);

CREATE OR REPLACE FUNCTION guard_dataset_external_media_page() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Dataset external media page is immutable';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM training_dataset_lifecycle l
        JOIN training_dataset_external_media_roots r USING (tenant_id,catalog_name,schema_name,dataset_name,version)
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
          AND l.state = 'PUBLISHING' AND l.pin_state = 'PINNED'
          AND NEW.ordinal * 8 < (r.proof_metadata->>'memberCount')::integer
          AND jsonb_array_length(NEW.members) = LEAST(8, (r.proof_metadata->>'memberCount')::integer - NEW.ordinal * 8)
          AND r.page_sha256s[NEW.ordinal + 1] = NEW.page_sha256
        FOR SHARE OF l) THEN
        RAISE EXCEPTION 'External media page must match its original publishing root commitment';
    END IF;
    RETURN NEW;
END;
$$;
