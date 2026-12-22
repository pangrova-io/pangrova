-- Names the exact published directory observation projection, not a provider snapshot.
-- Existing observations remain diagnostic only until a completed full-scope refresh.
ALTER TABLE file_space_registry
    ADD COLUMN published_directory_generation_id UUID,
    ADD CONSTRAINT file_space_directory_generation_check
        CHECK (published_directory_generation_id IS NULL OR (space_type='STAGE' AND directory_enabled));
