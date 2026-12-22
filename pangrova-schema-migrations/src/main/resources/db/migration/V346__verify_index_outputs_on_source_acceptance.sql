-- Index writes reserve exact versions through the write-commit owner (V320/V327).
-- Recheck that owner at adoption. Schema, row and initialization mutations retain
-- the dedicated output ledger check. No publication or receipt is rewritten.
CREATE OR REPLACE FUNCTION require_verified_schema_mutation_outputs() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    mutation TEXT;
BEGIN
    IF NEW.state<>'ACCEPTED' OR OLD.state='ACCEPTED' THEN RETURN NEW; END IF;
    SELECT i.operation INTO mutation FROM managed_source_mutation_preparations m
      JOIN managed_source_mutation_intents i USING(execution_id)
      WHERE m.fingerprint=NEW.fingerprint AND m.execution_id=NEW.execution_id;
    IF mutation IN ('CREATE_SCALAR_INDEX','CREATE_OFFICIAL_INDEX') THEN
        -- The immutable seal validates the complete inherited and added member set.
        -- Require its independent observation and both exact control objects here.
        IF EXISTS (SELECT 1 FROM write_commit_reserved_objects w
                WHERE w.fingerprint=NEW.fingerprint AND w.state<>'VERIFIED')
            OR NOT EXISTS (
                SELECT 1 FROM managed_source_mutation_preparations m
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN managed_source_prepare_invocations a
                  ON a.invocation_id=m.index_observation_invocation_id AND a.fingerprint=m.fingerprint
                WHERE m.fingerprint=NEW.fingerprint AND s.invocation_id=m.invocation_id
                  AND s.response_sha256=m.response_sha256 AND a.state='DRAINED'
                  AND s.candidate_observation_sha256=sha256(m.index_observation_response)
                  AND a.response_sha256=s.candidate_observation_sha256)
            OR NOT EXISTS (
                SELECT 1 FROM write_commit_reserved_objects w
                JOIN managed_source_exact_closure_members c ON c.fingerprint=w.fingerprint
                  AND c.receipt_fingerprint=w.fingerprint AND w.uri=NEW.dataset_uri||'/'||c.relative_path
                WHERE w.fingerprint=NEW.fingerprint AND w.state='VERIFIED'
                  AND starts_with(c.relative_path,lance_index_publication_prefix(NEW.fingerprint,mutation)))
            OR NOT EXISTS (
                SELECT 1 FROM write_commit_reserved_objects w
                JOIN managed_source_exact_closure_receipts r USING(fingerprint)
                WHERE w.fingerprint=NEW.fingerprint AND w.state='VERIFIED'
                  AND r.relative_path=NEW.manifest_relative_path AND w.uri=NEW.dataset_uri||'/'||r.relative_path
                  AND w.sha256=NEW.manifest_sha256
                  AND (r.provider,r.scope_sha256,r.object_key,r.version_id,r.size_bytes,r.content_sha256)
                    =(w.provider,w.storage_scope,w.object_key,w.object_version,w.bytes,encode(w.sha256,'hex')))
            OR NOT EXISTS (
                SELECT 1 FROM write_commit_reserved_objects w
                JOIN managed_source_mutation_preparations m USING(fingerprint)
                WHERE w.fingerprint=NEW.fingerprint AND w.state='VERIFIED'
                  AND m.transaction_relative_path=lance_index_publication_transaction(
                      NEW.fingerprint,NEW.base_version,mutation)
                  AND w.uri=NEW.dataset_uri||'/'||m.transaction_relative_path
                  AND (m.transaction_provider,m.transaction_scope_sha256,m.transaction_object_key,
                       m.transaction_version_id,m.transaction_size,m.transaction_sha256)
                    =(w.provider,w.storage_scope,w.object_key,w.object_version,w.bytes,encode(w.sha256,'hex'))) THEN
            RAISE EXCEPTION 'Index acceptance requires its independently observed seal and verified original outputs';
        END IF;
        RETURN NEW;
    END IF;
    IF EXISTS(SELECT 1 FROM managed_source_mutation_preparations m WHERE m.fingerprint=NEW.fingerprint)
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
