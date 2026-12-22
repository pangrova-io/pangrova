-- Permit the qualified exact whole-table OVERWRITE only from an already accepted parent.
-- The original V194 slots, immutable evidence, deferred journal/pointer checks and INSERT bootstrap remain unchanged.
CREATE OR REPLACE FUNCTION guard_iceberg_catalog_publication() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'Iceberg accepted publication evidence is immutable'; END IF;
    IF NOT EXISTS (
        SELECT 1 FROM write_commit_reserved_objects n
        JOIN write_commit_reserved_objects b ON b.reservation=NEW.base_slot
        JOIN write_commit_journal w ON w.commit_fingerprint=n.fingerprint
        WHERE n.reservation=NEW.metadata_slot AND n.fingerprint=NEW.fingerprint
          AND n.state='VERIFIED' AND b.state='VERIFIED'
          AND n.control_table_id=b.control_table_id AND n.format_table_uuid=b.format_table_uuid
          AND n.catalog_name=b.catalog_name AND n.catalog_incarnation=b.catalog_incarnation
          AND n.catalog_revision=b.catalog_revision AND n.schema_name=b.schema_name AND n.table_name=b.table_name
          AND n.provider=b.provider AND n.storage_scope=b.storage_scope AND n.table_root=b.table_root
          AND w.state='PENDING' AND w.publication_started
          AND (w.write_mode='INSERT' OR (w.write_mode='OVERWRITE'
                                        AND NEW.parent_fingerprint IS NOT NULL AND n.base_snapshot>0))
          AND ((NEW.parent_fingerprint IS NULL AND n.base_snapshot=-1 AND b.fingerprint=n.fingerprint)
            OR EXISTS (SELECT 1 FROM iceberg_catalog_publications p
                       WHERE p.fingerprint=NEW.parent_fingerprint AND p.metadata_slot=NEW.base_slot
                         AND p.snapshot_id=n.base_snapshot AND p.sequence_number=NEW.sequence_number-1))
    ) THEN RAISE EXCEPTION 'Iceberg publication requires its original verified SDK slots'; END IF;
    RETURN NEW;
END;
$$;
