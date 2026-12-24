-- No pre-V426 public owner could admit a multi-source paged definition.
-- A legacy direct-SQL candidate is not retroactively promoted into trusted evidence.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM training_dataset_versions v
        JOIN training_dataset_lifecycle l USING (tenant_id,catalog_name,schema_name,dataset_name,version)
        WHERE v.definition_json#>>'{external_media,format}'='dataset-media-declarations-v2'
            AND l.state<>'RETIRED'
            AND (SELECT count(*) FROM jsonb_object_keys(CASE
                WHEN jsonb_typeof(v.definition_json->'source_snapshots')='object'
                THEN v.definition_json->'source_snapshots' ELSE '{}'::jsonb END))>1) THEN
        RAISE EXCEPTION 'Unsupported pre-V426 multi-source paged media requires original-owner reconciliation';
    END IF;
END $$;
-- Preserve the existing owner, commitment framing, ordered page admission and immutable historical bytes.
CREATE OR REPLACE FUNCTION require_dataset_declaration_page_membership(page training_dataset_external_media_pages,
        header jsonb) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    total integer := (header->>'memberCount')::integer;
    pages integer := (total+7)/8;
    width integer := 1;
    depth integer := 0;
    step integer;
    sibling bytea;
    current_hash bytea;
    empty_hash bytea := sha256(decode('02','hex'));
    original_document jsonb;
    source_vector jsonb;
    source_count integer := 0;
    association jsonb;
BEGIN
    WHILE width<pages LOOP width:=width*2; depth:=depth+1; END LOOP;
    IF total IS NULL OR total<1 OR total>100000000 OR page.ordinal>=pages
        OR page.declaration_wire IS NULL OR page.declared_siblings IS NULL
        OR cardinality(page.declared_siblings)<>depth
        OR COALESCE(array_lower(page.declared_siblings,1),1)<>1
        OR jsonb_array_length(page.declaration->'members')<>LEAST(8,total-page.ordinal*8)
        OR header->>'rootSha256' IS NULL OR header->>'rootSha256' !~ '^[a-f0-9]{64}$' THEN
        RAISE EXCEPTION 'Dataset declaration page differs from its immutable shape';
    END IF;
    -- The bounded new field belongs to the same immutable paged root and exact source vector.
    SELECT definition_json INTO STRICT original_document FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            =(page.tenant_id,page.catalog_name,page.schema_name,page.dataset_name,page.version);
    source_vector:=original_document->'source_snapshots';
    IF jsonb_typeof(source_vector)='object' THEN
        SELECT count(*) INTO source_count FROM jsonb_object_keys(source_vector);
    END IF;
    association:=page.declaration->'sourceAssociations';
    IF source_count>1 THEN
        IF original_document->>'read_strategy' IS DISTINCT FROM 'SNAPSHOT'
            OR original_document ? 'external_media_derivation'
            OR original_document ? 'external_media_sources'
            OR original_document#>>'{source_consistency,kind}' IS DISTINCT FROM 'PRODUCER_ATTESTED_VERSION_VECTOR_V1'
            OR source_count>16
            OR COALESCE(page.declaration->'managedPublications','{}'::jsonb)<>'{}'::jsonb
            OR jsonb_typeof(association) IS DISTINCT FROM 'object' THEN
            RAISE EXCEPTION 'Paged multi-source media requires its ordinary original source vector';
        END IF;
        IF (SELECT count(*) FROM jsonb_object_keys(association))<>
                jsonb_array_length(page.declaration->'members')
            OR EXISTS (SELECT 1 FROM jsonb_array_elements(page.declaration->'members') member
                WHERE NOT (association ? (member->>'memberId')))
            OR EXISTS (SELECT 1 FROM jsonb_each(association) binding
                WHERE jsonb_typeof(binding.value) IS DISTINCT FROM 'string'
                    OR jsonb_typeof(source_vector->(binding.value#>>'{}')) IS DISTINCT FROM 'string') THEN
            RAISE EXCEPTION 'Paged media source association differs from its original exact source vector';
        END IF;
    ELSIF page.declaration ? 'sourceAssociations' THEN
        RAISE EXCEPTION 'Singleton media cannot declare a paged source vector';
    END IF;
    current_hash:=sha256(decode('00','hex')||int4send(page.ordinal)
        ||int4send(jsonb_array_length(page.declaration->'members'))||sha256(convert_to(page.declaration_wire,'UTF8')));
    IF encode(current_hash,'hex') IS DISTINCT FROM page.declaration_leaf_sha256 THEN
        RAISE EXCEPTION 'Dataset declaration leaf differs from its canonical bytes';
    END IF;
    FOR step IN 0..depth-1 LOOP
        IF page.declared_siblings[step+1] IS NULL OR page.declared_siblings[step+1] !~ '^[a-f0-9]{64}$' THEN
            RAISE EXCEPTION 'Invalid declaration membership digest';
        END IF;
        sibling:=decode(page.declared_siblings[step+1],'hex');
        IF ((((page.ordinal>>step)#1)<<step)>=pages) AND sibling<>empty_hash THEN
            RAISE EXCEPTION 'Dataset declaration commitment has noncanonical padding';
        END IF;
        IF ((page.ordinal>>step)&1)=0 THEN
            current_hash:=sha256(decode('01','hex')||current_hash||sibling);
        ELSE
            current_hash:=sha256(decode('01','hex')||sibling||current_hash);
        END IF;
        empty_hash:=sha256(decode('01','hex')||empty_hash||empty_hash);
    END LOOP;
    IF encode(current_hash,'hex') IS DISTINCT FROM header->>'rootSha256' THEN
        RAISE EXCEPTION 'Dataset declaration page does not belong to its immutable root';
    END IF;
END $$;
