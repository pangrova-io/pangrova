-- Pinned official Lance 15 can emit the canonical partition index zero.
-- Keep the original immutable owner, exact member families and byte limits.

CREATE OR REPLACE FUNCTION require_original_lance_index_slot(s write_commit_reserved_objects,o iceberg_object_owners,
    inserting BOOLEAN) RETURNS void LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE; control_table UUID; relative TEXT; prefix TEXT; operation TEXT;
BEGIN
    p:=require_current_lance_index_owner((o).index_publication_fingerprint);
    SELECT table_id INTO STRICT control_table FROM table_control_registry
      WHERE catalog_name=p.catalog_name AND catalog_incarnation_id=p.catalog_incarnation
        AND catalog_revision=p.catalog_revision AND schema_name=p.schema_name AND table_name=p.table_name
        AND state='ACTIVE' AND format='LANCE' AND format_table_uuid=p.table_id AND format_location=p.dataset_uri;
    IF (s).format_table_uuid IS NOT NULL OR (s).base_snapshot IS NOT NULL OR (s).issued_event IS NOT NULL
        OR (s).ordinary_slot_role IS NOT NULL OR (s).ordinary_data_ordinal IS NOT NULL
        OR (s).control_table_id<>control_table OR (s).execution_id<>p.execution_id
        OR (s).tenant_id<>p.tenant_id OR (s).catalog_name<>p.catalog_name
        OR (s).catalog_incarnation<>p.catalog_incarnation OR (s).catalog_revision<>p.catalog_revision
        OR (s).schema_name<>p.schema_name OR (s).table_name<>p.table_name
        OR (s).table_root<>p.dataset_uri OR (s).storage_scope<>p.exact_revision_scope_sha256
        OR (s).provider<>'S3' OR (s).object_key<>regexp_replace((s).uri,'^s3://[^/]+/','')
        OR left((s).uri,length(p.dataset_uri)+1)<>p.dataset_uri||'/' THEN
        RAISE EXCEPTION 'Index physical slot differs from its original accepted publication';
    END IF;
    relative:=substring((s).uri FROM length(p.dataset_uri)+2);
    SELECT i.operation INTO STRICT operation FROM managed_source_mutation_intents i
        JOIN managed_source_mutation_preparations m USING(execution_id) WHERE m.fingerprint=p.fingerprint;
    prefix:=lance_index_publication_prefix(p.fingerprint,operation);
    IF starts_with(relative,prefix) AND length(relative)>length(prefix)
           AND relative~'^[A-Za-z0-9/_.=-]+$' AND relative!~'(^|/)[.]{1,2}(/|$)'
           AND relative!~'//|/$'
           AND (operation='CREATE_SCALAR_INDEX' OR substring(relative FROM length(prefix)+1)
             ~'^(index[.]idx|auxiliary[.]idx|metadata[.]lance|part_(0|[1-9][0-9]*)_(docs|invert|tokens)[.]lance)$') THEN
        IF (s).bytes NOT BETWEEN 1 AND 67108864 OR (inserting AND
            (SELECT count(*)>=256 OR COALESCE(sum(w.bytes),0)+(s).bytes>67108864
                 FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint
                    AND starts_with(w.uri,p.dataset_uri||'/'||prefix))) THEN
            RAISE EXCEPTION 'Index member exceeds its existing bounded original output roster';
        END IF;
    ELSIF relative IN (p.manifest_relative_path,lance_index_publication_transaction(p.fingerprint,p.base_version,operation)) THEN
        IF (s).bytes NOT BETWEEN 1 AND 8388608 THEN
            RAISE EXCEPTION 'Index metadata exceeds its existing bounded original output';
        END IF;
    ELSE RAISE EXCEPTION 'Index slot is not an original index or metadata member';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION require_official_index_roster(owner_fingerprint TEXT, dataset_uri TEXT, operation TEXT)
RETURNS BOOLEAN LANGUAGE sql STABLE STRICT AS $$
    WITH members AS (
        SELECT substring(w.uri FROM length(dataset_uri||'/'||
            lance_index_publication_prefix(owner_fingerprint,operation))+1) AS leaf
        FROM write_commit_reserved_objects w
        WHERE w.fingerprint=owner_fingerprint AND w.state='VERIFIED'
            AND starts_with(w.uri,dataset_uri||'/'||lance_index_publication_prefix(owner_fingerprint,operation))
    )
    SELECT (count(*)=2 AND count(*) FILTER(WHERE leaf IN ('index.idx','auxiliary.idx'))=2)
        OR (count(*) BETWEEN 4 AND 256
            AND count(*) FILTER(WHERE leaf='metadata.lance')=1
            AND count(*) FILTER(WHERE leaf~'^part_(0|[1-9][0-9]*)_(docs|invert|tokens)[.]lance$')=count(*)-1
            AND NOT EXISTS (SELECT 1 FROM members m WHERE m.leaf<>'metadata.lance'
                GROUP BY regexp_replace(m.leaf,'_(docs|invert|tokens)[.]lance$','')
                HAVING count(*)<>3))
    FROM members
$$;
