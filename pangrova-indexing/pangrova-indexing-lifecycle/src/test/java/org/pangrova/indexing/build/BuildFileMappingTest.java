package org.pangrova.indexing.build;

import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMappings;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BuildFileMappingTest {

    @Test
    void acceptsSha256ArtifactDigest() {
        BuildFileMapping mapping = new BuildFileMapping(
                UUID.randomUUID(), 0, "idx", "data", "artifact", 2, 128, "a".repeat(64));

        assertThat(mapping.checksum()).hasSize(64);
    }

    @Test
    void preservesAttemptOrderAcrossFlushesAndRejectsMixedBatches() {
        var attempt = UUID.randomUUID();
        var first = new BuildFileMapping(attempt, 0, "idx", "a", "a.idx", 2, 100, "a".repeat(64));
        var second = new BuildFileMapping(attempt, 1, "idx", "b", "b.idx", 3, 120, "b".repeat(64));
        var other = new BuildFileMapping(attempt, 1, "other", "c", "c.idx", 1, 110, "c".repeat(64));
        var recorded = new java.util.ArrayList<IndexFileMapping>();
        var store = new IndexFileMappings() {
            @Override public void batchRegisterIndexFiles(String owner, List<IndexFileMapping> mappings) {
                assertThat(owner).isEqualTo(attempt.toString());
                recorded.addAll(mappings);
            }

            @Override public List<IndexFileMapping> getIndexFileMappings(String indexId) {
                throw new AssertionError("Persistence must not infer order from a second read");
            }

            @Override public java.util.Set<String> getIndexedDataFilePaths(String indexId, int generation) {
                throw new AssertionError("Persistence must not infer order from a second read");
            }
        };
        BuildMappingPersister.persist(store, List.of(first), 3, "snapshot");
        BuildMappingPersister.persist(store, List.of(second), 3, "snapshot");
        assertThatThrownBy(() -> BuildMappingPersister.persist(store, List.of(first, other), 3))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> BuildMappingPersister.persist(store, List.of(second, first), 3))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(recorded).extracting(IndexFileMapping::sequenceNum).containsExactly(0L, 1L);
    }

    @Test
    void rejectsWeakArtifactDigest() {
        assertThatThrownBy(() -> new BuildFileMapping(
                UUID.randomUUID(), 0, "idx", "data", "artifact", 2, 128, "1234"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SHA-256");
    }
}
