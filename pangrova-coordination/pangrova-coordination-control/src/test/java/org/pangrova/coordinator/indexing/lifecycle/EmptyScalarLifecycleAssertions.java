package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.evolution.IndexSchemaRebuildPolicy;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/** Real PostgreSQL zero-member publication lifecycle assertions for both SDKs. */
final class EmptyScalarLifecycleAssertions {
    private EmptyScalarLifecycleAssertions() {}

    static IndexDescriptor repair(DataSource db, JdbcIndexMetadataStore indexes, String id,
            Function<Boolean, IndexConsistencyChecker> checker) throws Exception {
        var original = indexes.findIndex(id).orElseThrow();
        var initial = indexes.findActiveIndexGeneration(id).orElseThrow();
        assertEmpty(indexes, original, initial);
        try (var disabled = checker.apply(false)) {
            disabled.checkAll();
            assertThat(indexes.findIndex(id)).contains(original);
            // Simulate a local test-owned manifest accounting inconsistency.
            // No actual source object, pin or index artifact is deleted.
            corruptCount(db, id, original.generation());
            disabled.checkAll();
            var stale = indexes.findIndex(id).orElseThrow();
            assertThat(stale.state()).isEqualTo(IndexState.STALE);
            assertThat(stale.staleReason()).isEqualTo(IndexConsistencyChecker.CURRENT_COVERAGE_MISMATCH);
            assertThat(stale.generation()).isEqualTo(original.generation());
            assertRetained(db, id, original.generation(), "ACTIVE");
            assertThat(indexes.findActiveIndexGeneration(id).orElseThrow().objectCount()).isEqualTo(1);
        }
        try (var enabled = checker.apply(true)) {
            enabled.checkAll();
            var repaired = indexes.findIndex(id).orElseThrow();
            assertThat(repaired.generation()).isEqualTo(original.generation() + 1);
            var active = indexes.findActiveIndexGeneration(id).orElseThrow();
            assertEmpty(indexes, repaired, active);
            assertThat(active.sourceId()).isEqualTo(initial.sourceId());
            assertRetained(db, id, original.generation(), "RETIRED");
            enabled.checkAll();
            assertThat(indexes.findIndex(id)).contains(repaired);
            return repaired;
        }
    }

    static void corruptCount(DataSource db, String id, int generation) throws Exception {
        try (var connection = db.getConnection();
             var update = connection.prepareStatement(
                     "UPDATE index_generation_manifests SET object_count=1 WHERE index_id=? AND generation=?")) {
            update.setString(1, id);
            update.setInt(2, generation);
            assertThat(update.executeUpdate()).isEqualTo(1);
        }
    }

    static void assertQuarantined(DataSource db, JdbcIndexMetadataStore indexes, IndexGenerationManifest old)
            throws Exception {
        var stale = indexes.findIndex(old.indexId()).orElseThrow();
        assertThat(stale.state()).isEqualTo(IndexState.STALE);
        assertThat(stale.staleReason()).isEqualTo(IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
        assertThat(stale.generation()).isEqualTo(old.generation());
        assertThat(indexes.findActiveIndexGeneration(old.indexId())).contains(old);
        assertThat(IndexSchemaRebuildPolicy.requiresExplicitRebuild(stale)).isTrue();
        assertThat(indexes.beginIndexGeneration(old.indexId(), stale.generation() + 1, "",
                Instant.now(), stale.updatedAt(), stale.state(), stale.generation())).isFalse();
        assertRetained(db, old.indexId(), stale.generation(), "ACTIVE");
    }

    private static void assertEmpty(JdbcIndexMetadataStore indexes, IndexDescriptor descriptor,
            IndexGenerationManifest manifest) {
        assertThat(descriptor.state()).isEqualTo(IndexState.READY);
        assertThat(descriptor.lastIndexedSnapshotId()).isEmpty();
        assertThat(manifest.sourceSnapshot()).isEmpty();
        assertThat(manifest.sourceId()).isNotBlank();
        assertThat(manifest.generation()).isEqualTo(descriptor.generation());
        assertThat(manifest.objectCount()).isZero();
        assertThat(manifest.totalBytes()).isZero();
        assertThat(manifest.rowCount()).isZero();
        assertThat(indexes.getIndexedDataFilePaths(descriptor.indexId(), descriptor.generation())).isEmpty();
    }

    static void assertRetained(DataSource db, String id, int generation, String state) throws Exception {
        try (var connection = db.getConnection();
             var query = connection.prepareStatement(
                     "SELECT state FROM index_generation_manifests WHERE index_id=? AND generation=?")) {
            query.setString(1, id);
            query.setInt(2, generation);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo(state);
                assertThat(rows.next()).isFalse();
            }
        }
    }
}
