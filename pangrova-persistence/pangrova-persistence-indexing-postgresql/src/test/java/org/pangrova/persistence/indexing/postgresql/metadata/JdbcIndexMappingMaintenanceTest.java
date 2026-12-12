package org.pangrova.persistence.indexing.postgresql.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.StaleMappingPage;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Map;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcIndexMappingMaintenanceTest extends ContainerTestBase {
    private static final Instant CUTOFF = Instant.parse("2026-12-01T00:00:00Z");

    @Test
    void sparseWindowsKeepDurableProgressAndOriginalCutoffs() throws Exception {
        verifyWindow(SharedPostgresContainer.migratedDataSource("mapping_maintenance"));
    }

    static void verifyWindow(DataSource source) throws Exception {
        JdbcIndexMetadataStore store = reopen(source);
        var empty = store.loadStaleMappingPage(1000, CUTOFF, 2);
        assertThat(empty.visitedCount()).isZero();
        assertThat(empty.exhausted()).isTrue();
        assertThat(store.completeStaleMappingPage(empty)).isTrue();

        store.registerIndex(new IndexDescriptor("mapping-index", "mapping-index", "lake", "raw",
                "items", List.of("value"), IndexType.BLOOM_FILTER, Map.of(), IndexState.READY,
                null, 3, null, null, CUTOFF.minusSeconds(30), CUTOFF.minusSeconds(20), "tenant"));
        insert(source, "verified-boundary", CUTOFF.minusSeconds(2), 1000);
        insert(source, "created-boundary", CUTOFF, 0);
        insert(source, "old-1", CUTOFF.minusSeconds(1), 999);
        insert(source, "created-recent", CUTOFF.plusSeconds(1), 0);
        insert(source, "old-2", CUTOFF.minusSeconds(10), 0);

        var first = store.loadStaleMappingPage(1000, CUTOFF, 2);
        verifyPage(first, 2, false);
        assertThat(reopen(source).loadStaleMappingPage(1000, CUTOFF, 2)).isEqualTo(first);
        assertThat(store.completeStaleMappingPage(first)).isTrue();
        insert(source, "new-cycle", CUTOFF.minusSeconds(8), 0);
        store = reopen(source);
        var second = store.loadStaleMappingPage(1000, CUTOFF, 2);
        verifyPage(second, 2, false, "old-1");
        assertThat(second.upperMappingId()).isEqualTo(first.upperMappingId());
        assertThat(store.completeStaleMappingPage(first)).isFalse();
        assertThat(store.completeStaleMappingPage(second)).isTrue();
        var end = store.loadStaleMappingPage(1000, CUTOFF, 2);
        verifyPage(end, 1, true, "old-2");
        assertThat(store.completeStaleMappingPage(end)).isTrue();
        assertThat(store.completeStaleMappingPage(end)).isFalse();

        var nextCycle = reopen(source).loadStaleMappingPage(1000, CUTOFF, 10);
        verifyPage(nextCycle, 6, true, "old-1", "old-2", "new-cycle");
        assertThat(nextCycle.upperMappingId()).isGreaterThan(first.upperMappingId());
    }

    private static JdbcIndexMetadataStore reopen(DataSource source) {
        return new JdbcIndexMetadataStore(source, TableWriteAuthorityFixture.create()::requireCurrent);
    }

    private static void insert(DataSource source, String path, Instant createdAt, long lastVerified) throws Exception {
        // Populate ordinary fixture rows; no publication or deletion is performed by this selector test.
        try (var connection = source.getConnection();
                var statement = connection.prepareStatement("""
                        INSERT INTO index_file_mappings(index_id,data_file_path,index_file_path,
                            checksum,generation,created_at,last_verified_at)
                        VALUES ('mapping-index',?,?,?,1,?,?)
                        """)) {
            statement.setString(1, path);
            statement.setString(2, "artifact/" + path);
            statement.setString(3, "a".repeat(64));
            statement.setTimestamp(4, Timestamp.from(createdAt));
            statement.setLong(5, lastVerified);
            statement.executeUpdate();
        }
    }

    private static void verifyPage(StaleMappingPage page, int visited, boolean exhausted, String... paths) {
        assertThat(page.visitedCount()).isEqualTo(visited);
        assertThat(page.exhausted()).isEqualTo(exhausted);
        assertThat(page.candidates()).extracting(IndexFileMapping::dataFilePath).containsExactly(paths);
    }
}
