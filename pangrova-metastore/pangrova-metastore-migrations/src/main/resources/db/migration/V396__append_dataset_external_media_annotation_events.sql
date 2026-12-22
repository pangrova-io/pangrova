-- The original Dataset owner keeps only control metadata; labels remain external.
CREATE TABLE training_dataset_external_media_annotation_events (
    tenant_id TEXT NOT NULL,
    catalog_name TEXT NOT NULL,
    schema_name TEXT NOT NULL,
    dataset_name TEXT NOT NULL,
    version BIGINT NOT NULL,
    event_id UUID NOT NULL,
    annotation_id UUID NOT NULL,
    previous_event_id UUID,
    action VARCHAR(8) NOT NULL CHECK (action IN ('SUBMIT','APPROVE','REJECT','WITHDRAW')),
    manifest_sha256 VARCHAR(64) NOT NULL CHECK (manifest_sha256 ~ '^[a-f0-9]{64}$'),
    media_root_sha256 VARCHAR(64) NOT NULL CHECK (media_root_sha256 ~ '^[a-f0-9]{64}$'),
    member_id VARCHAR(128) NOT NULL CHECK (length(btrim(member_id)) > 0 AND octet_length(member_id) <= 128),
    sample_offset BIGINT NOT NULL CHECK (sample_offset >= 0),
    sample_length BIGINT NOT NULL CHECK (sample_length > 0),
    taxonomy_sha256 VARCHAR(64) NOT NULL CHECK (taxonomy_sha256 ~ '^[a-f0-9]{64}$'),
    annotation_sha256 VARCHAR(64) NOT NULL CHECK (annotation_sha256 ~ '^[a-f0-9]{64}$'),
    actor VARCHAR(512) NOT NULL CHECK (length(btrim(actor)) > 0),
    recorded_at TIMESTAMPTZ NOT NULL,
    CHECK (sample_offset <= 9223372036854775807 - sample_length),
    CHECK ((previous_event_id IS NOT NULL OR action = 'SUBMIT') AND previous_event_id IS DISTINCT FROM event_id),
    PRIMARY KEY (tenant_id,catalog_name,schema_name,dataset_name,version,event_id),
    FOREIGN KEY (tenant_id,catalog_name,schema_name,dataset_name,version)
        REFERENCES training_dataset_external_media_roots (tenant_id,catalog_name,schema_name,dataset_name,version),
    UNIQUE (tenant_id,catalog_name,schema_name,dataset_name,version,annotation_id,event_id),
    FOREIGN KEY (tenant_id,catalog_name,schema_name,dataset_name,version,annotation_id,previous_event_id)
        REFERENCES training_dataset_external_media_annotation_events (
            tenant_id,catalog_name,schema_name,dataset_name,version,annotation_id,event_id)
);

CREATE UNIQUE INDEX dataset_media_annotation_initial_event ON training_dataset_external_media_annotation_events
    (tenant_id,catalog_name,schema_name,dataset_name,version,annotation_id)
    WHERE previous_event_id IS NULL;

CREATE UNIQUE INDEX dataset_media_annotation_successor ON training_dataset_external_media_annotation_events
    (tenant_id,catalog_name,schema_name,dataset_name,version,previous_event_id)
    WHERE previous_event_id IS NOT NULL;
