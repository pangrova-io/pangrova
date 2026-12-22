-- The original read/CAS base remains mandatory for positive versions, even
-- when OVERWRITE replaces all physical data. Only the existing publication's
-- explicit inherited_membership permits inherited receipt reuse. Historical
-- exact enrollment, receipt, seal and accepted identities remain unchanged.
CREATE OR REPLACE FUNCTION require_managed_source_exact_closure_intent() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    IF NOT FOUND OR p.state<>'PREPARING' OR
        p.exact_revision_scope_sha256 IS DISTINCT FROM NEW.scope_sha256 OR
        (p.inherited_membership IS NOT NULL AND p.inherited_membership IS DISTINCT FROM NEW.base_membership)
        OR EXISTS (SELECT 1 FROM managed_source_prepare_invocations i WHERE i.fingerprint=p.fingerprint)
        OR EXISTS (SELECT 1 FROM managed_source_objects o WHERE o.fingerprint=p.fingerprint)
        OR (p.base_version=0) IS DISTINCT FROM (NEW.base_membership IS NULL) THEN
        RAISE EXCEPTION 'Exact closure requires the original pre-issuance candidate';
    END IF;
    IF NEW.base_membership IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM managed_source_publications b
        JOIN managed_source_exact_closure_intents bi USING(fingerprint)
        JOIN managed_source_exact_closure_seals bs USING(fingerprint)
        WHERE b.fingerprint=NEW.base_membership AND b.state='ACCEPTED'
            AND b.catalog_name=p.catalog_name AND b.catalog_incarnation=p.catalog_incarnation
            AND b.tenant_id=p.tenant_id AND b.table_id=p.table_id AND b.generation=p.generation
            AND b.dataset_uri=p.dataset_uri AND b.published_version=p.base_version
            AND bi.scope_sha256=NEW.scope_sha256
    ) THEN RAISE EXCEPTION 'Exact closure requires original accepted base evidence'; END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION require_managed_source_exact_closure_member() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    p := require_open_managed_source_exact_closure(NEW.fingerprint);
    IF NEW.receipt_fingerprint<>p.fingerprint AND NOT EXISTS (
        SELECT 1 FROM managed_source_exact_closure_intents i
        JOIN managed_source_exact_closure_members m ON m.fingerprint=i.base_membership
        WHERE i.fingerprint=p.fingerprint AND p.inherited_membership=i.base_membership
            AND m.relative_path=NEW.relative_path
            AND m.receipt_fingerprint=NEW.receipt_fingerprint
    ) THEN RAISE EXCEPTION 'Inherited dependency lacks its original accepted receipt'; END IF;
    RETURN NEW;
END;
$$;
