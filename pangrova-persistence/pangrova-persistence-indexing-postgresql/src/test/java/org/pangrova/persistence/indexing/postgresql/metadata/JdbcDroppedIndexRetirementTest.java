package org.pangrova.persistence.indexing.postgresql.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.persistence.indexing.api.enums.MappingRetirementState;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.MappedArtifactRetirement;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Map;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcDroppedIndexRetirementTest extends ContainerTestBase {
    private static final Instant NOW = Instant.parse("2026-12-01T00:00:00Z");
    private static final String INDEX = "dropped-page-index";

    @Test
    void boundedRetirementRetainsSharedPathsUntilTheLastMappingAndWaitsForReceipts() throws Exception {
        verifyRetirement(SharedPostgresContainer.migratedDataSource("dropped_page_retirement"));
    }

    static void verifyRetirement(DataSource source) throws Exception {
        var store = reopen(source);
        store.registerIndex(new IndexDescriptor(INDEX, INDEX, "lake", "raw", "items", List.of("value"),
                IndexType.BLOOM_FILTER, Map.of(), IndexState.DROPPED, null, 3, null, null,
                NOW.minusSeconds(10), NOW, "tenant"));
        var dropped = store.findIndex(INDEX).orElseThrow();
        insert(source, "a", "artifact/shared");
        insert(source, "b", "artifact/second");
        insert(source, "c", "artifact/third");
        insert(source, "d", "artifact/fourth");
        insert(source, "e", "artifact/shared");

        var changed = store.retireDroppedIndexMappingPage(INDEX, dropped.updatedAt(), 2, 2);
        assertThat(changed.state()).isEqualTo(MappingRetirementState.FENCE_CHANGED);
        assertThat(changed.retiredCount()).isZero();
        assertThat(store.getIndexFileMappings(INDEX)).hasSize(5);

        var first = store.retireDroppedIndexMappingPage(INDEX, dropped.updatedAt(), 3, 2);
        assertThat(first.state()).isEqualTo(MappingRetirementState.MORE_MAPPINGS);
        assertThat(first.retiredCount()).isEqualTo(2);
        assertThat(store.getIndexFileMappings(INDEX)).hasSize(3);
        assertThatThrownBy(() -> reopen(source).purgeIndex(INDEX))
                .isInstanceOf(IllegalStateException.class);
        completeRetirements(reopen(source), "artifact/second");

        store = reopen(source);
        var second = store.retireDroppedIndexMappingPage(INDEX, dropped.updatedAt(), 3, 2);
        assertThat(second.state()).isEqualTo(MappingRetirementState.MORE_MAPPINGS);
        assertThat(second.retiredCount()).isEqualTo(2);
        completeRetirements(reopen(source), "artifact/third", "artifact/fourth");

        var last = reopen(source).retireDroppedIndexMappingPage(INDEX, dropped.updatedAt(), 3, 2);
        assertThat(last.state()).isEqualTo(MappingRetirementState.DRAINED);
        assertThat(last.retiredCount()).isEqualTo(1);
        assertThat(store.getIndexFileMappings(INDEX)).isEmpty();
        assertThatThrownBy(() -> reopen(source).purgeIndex(INDEX))
                .isInstanceOf(IllegalStateException.class);
        completeRetirements(reopen(source), "artifact/shared");
        assertThat(store.retireDroppedIndexMappingPage(INDEX, dropped.updatedAt(), 3, 2).retiredCount()).isZero();
        store.purgeIndex(INDEX);
        assertThat(store.findIndex(INDEX)).isEmpty();
    }

    @Test
    void droppedNativeIndexRetainsItsPublicationUntilOutputsAreAcknowledged() throws Exception {
        verifyNativePublicationRetention(SharedPostgresContainer.migratedDataSource("native_retirement_witness"));
    }

    static void verifyNativePublicationRetention(DataSource source) throws Exception {
        var store = reopen(source);
        store.registerIndex(new IndexDescriptor(INDEX, INDEX, "lake", "raw", "items", List.of("value"),
                IndexType.VECTOR, Map.of(), IndexState.DROPPED, null, 3, null, null,
                NOW.minusSeconds(10), NOW, "tenant"));
        try (var connection = source.getConnection();
                var statement = connection.prepareStatement("""
                        INSERT INTO index_generation_manifests(index_id,generation,source_id,source_snapshot,
                            artifact_type,format_id,format_major,format_minor,schema_sha256,writer_build_id,
                            object_count,row_count,total_bytes,manifest_sha256,publication_epoch,state,published_at)
                        VALUES (?,3,'data-source','v1','VECTOR_INDEX','fixture',1,0,?,'writer',1,1,1,?,1,'RETIRED',?)
                        """)) {
            statement.setString(1, INDEX);
            statement.setString(2, "a".repeat(64));
            statement.setString(3, "b".repeat(64));
            statement.setTimestamp(4, Timestamp.from(NOW));
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }

        assertThat(reopen(source).getIndexFileMappings(INDEX)).isEmpty();
        assertThat(reopen(source).hasPendingNativeGenerationRetirement(INDEX)).isTrue();
        assertThatThrownBy(() -> reopen(source).purgeIndex(INDEX))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Native index output retirement is not acknowledged");
        assertThat(reopen(source).findIndex(INDEX)).isPresent();
        try (var connection = source.getConnection();
                var statement = connection.prepareStatement(
                        "SELECT manifest_sha256 FROM index_generation_manifests WHERE index_id=? AND generation=3")) {
            statement.setString(1, INDEX);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("b".repeat(64));
            }
        }
    }

    private static void completeRetirements(JdbcIndexMetadataStore store, String... artifacts) {
        var pending = store.pollMappedArtifactRetirements(10);
        assertThat(pending).extracting(MappedArtifactRetirement::artifactPath).containsExactlyInAnyOrder(artifacts);
        for (var retirement : pending) {
            // This is a database-only fixture; there is no physical artifact.
            assertThat(store.beginMappedArtifactReclaim(retirement)).isTrue();
            store.completeMappedArtifactReclaim(retirement);
        }
    }

    private static JdbcIndexMetadataStore reopen(DataSource source) {
        return new JdbcIndexMetadataStore(source, TableWriteAuthorityFixture.create()::requireCurrent);
    }

    private static void insert(DataSource source, String path, String artifact) throws Exception {
        try (var connection = source.getConnection();
                var statement = connection.prepareStatement("""
                        INSERT INTO index_file_mappings(index_id,data_file_path,index_file_path,
                            checksum,generation,created_at,last_verified_at)
                        VALUES (?,?,?,?,1,?,0)
                        """)) {
            statement.setString(1, INDEX);
            statement.setString(2, path);
            statement.setString(3, artifact);
            statement.setString(4, "a".repeat(64));
            statement.setTimestamp(5, Timestamp.from(NOW));
            statement.executeUpdate();
        }
    }
}
