package org.pangrova.testing.integration.e2e.index;

import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.api.strategy.IndexStrategyProvider;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.IndexPublication;
import org.pangrova.server.coordinator.bootstrap.MetaIndexHistoryFixture;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ServiceLoader;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.pangrova.types.value.TypedRow;
import org.pangrova.indexing.api.data.btree.BTreeIndexData;
import org.pangrova.indexing.api.data.CompositeIndexKey;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.pangrova.testing.integration.e2e.runner.QueryError;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.io.IOException;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * E2E tests for index DDL lifecycle: CREATE INDEX, DROP INDEX, SHOW INDEXES,
 * ALTER INDEX REBUILD, ALTER TABLE ADD COLUMN, DROP TABLE cleanup, RENAME TABLE follow.
 *
 * <p>Validates: Requirements 3.1–3.9, 4.1–4.9, 29.1, 31.1, 31.2, 37.1, 37.3, R12.7</p>
 */
@DisplayName("Index DDL Lifecycle E2E")
class IndexDdlLifecycleE2ETest extends SqlE2ETestBase {

    private static final String CATALOG = "iceberg_catalog";
    private static final String SCHEMA = "default";
    private static final String FQN_PREFIX = CATALOG + "." + SCHEMA + ".";

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(
                ConnectorTestConfig.icebergLocal(CATALOG, SCHEMA, icebergWarehouse().toString()));
    }

    private String tableName;

    @BeforeAll
    static void setupCatalog() {
        registerTestConnectors(List.of(
                ConnectorTestConfig.icebergLocal(CATALOG, SCHEMA, icebergWarehouse().toString())));
    }

    @BeforeEach
    void createTestTable(TestInfo info) {
        String method = info.getTestMethod().map(m -> m.getName()).orElse("unknown");
        tableName = "t_idx_" + method + "_" + System.nanoTime();
        sqlRunner.executeDdl("CREATE TABLE " + fqn()
                + " (user_id BIGINT, description VARCHAR, amount DOUBLE, status VARCHAR)");
        sqlRunner.execute("INSERT INTO " + fqn()
                + " (user_id, description, amount, status) VALUES"
                + " (1, 'hello world', 100.0, 'ACTIVE'),"
                + " (2, 'pangrova engine', 200.0, 'INACTIVE')");
    }

    private String fqn() {
        return FQN_PREFIX + tableName;
    }

    private void awaitReadyIndex(String indexName) {
        org.awaitility.Awaitility.await("index READY: " + indexName)
                .atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(sqlRunner.execute("SHOW INDEXES FROM " + fqn()).stream()
                        .filter(row -> indexName.equals(row.getRaw("index_name").toString()))
                        .findFirst().orElseThrow().getRaw("state").toString()).isEqualTo("READY"));
    }

    private void awaitReadyGeneration(String indexName, int generation) {
        org.awaitility.Awaitility.await("index generation " + generation + ": " + indexName)
                .atMost(Duration.ofSeconds(30))
                .until(() -> {
                    try {
                        var row = requireActiveIndex(indexName);
                        return row.generation() == generation && row.activeRevision().isPresent();
                    } catch (AssertionError | RuntimeException notYet) {
                        return false;
                    }
                });
    }

    /** MetaServer is the sole index directory; the session is the same authenticated SQL actor. */
    private MetaIndexHistoryFixture history() {
        return new MetaIndexHistoryFixture(fileAuthorityFixture(), authenticatedCatalogSession(CATALOG),
                CATALOG, SCHEMA, tableName);
    }

    private IndexAuthorityClient.Row requireActiveIndex(String name) {
        var rows = history().directory().rows().stream()
                .filter(row -> row.definition().name().equals(name)).toList();
        assertThat(rows).as("unique active Meta index declaration %s", name).hasSize(1);
        var row = rows.get(0);
        assertThat(row.activeRevision()).as("published Meta index generation %s", name).isPresent();
        return row;
    }

    private List<IndexPublication.Mapping> mappings(java.util.UUID id, int generation) {
        var retained = history().retained(id, generation);
        assertThat(retained.dropped()).isFalse();
        return retained.original().content().files();
    }

    private byte[] artifactBytes(java.util.UUID id, int generation, IndexPublication.Mapping mapping)
            throws IOException {
        String location = mapping.artifact();
        try {
            Path path = location.startsWith("file:") ? Path.of(java.net.URI.create(location)) : Path.of(location);
            if (Files.isRegularFile(path)) return Files.readAllBytes(path);
        } catch (IllegalArgumentException notAPath) {
            // Fall through to the original versioned object read.
        }
        throw new IOException("Original retained Meta artifact bytes are unavailable locally: " + location
                + " index=" + id + " generation=" + generation);
    }

    private void verifyPhysicalArtifact(java.util.UUID id, int generation, IndexPublication.Mapping mapping)
            throws IOException {
        if (mapping.original().isPresent()) {
            var descriptor = metadataBootstrap.catalogRegistry().getCatalogDescriptor(CATALOG).orElseThrow();
            history().requireArtifact(id, generation, mapping, descriptor);
            return;
        }
        byte[] bytes = artifactBytes(id, generation, mapping);
        assertThat(bytes.length).isEqualTo(Math.toIntExact(mapping.size()));
        try {
            assertThat(java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)))
                    .isEqualTo(mapping.checksum());
        } catch (java.security.NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 unavailable", failure);
        }
    }

    // --- 35.1.1: CREATE INDEX ---

    @Nested
    @DisplayName("CREATE INDEX")
    class CreateIndex {

        @Test
        @DisplayName("CREATE INDEX creates a BLOOM_FILTER index and SHOW INDEXES lists it")
        void createBloomFilterIndex() throws Exception {
            sqlRunner.executeDdl("CREATE INDEX idx_bloom ON " + fqn()
                    + "(user_id) USING BLOOM_FILTER");

            List<TypedRow> indexes = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            assertThat(indexes).isNotEmpty();
            assertThat(indexes.get(0).getRaw("index_name").toString()).isEqualTo("idx_bloom");
            assertThat(indexes.get(0).getRaw("index_type").toString()).isEqualTo("BLOOM_FILTER");
            awaitReadyIndex("idx_bloom");
            try (var catalog = new HadoopCatalog(new Configuration(), icebergWarehouse().toString())) {
                var table = catalog.loadTable(TableIdentifier.of(SCHEMA, tableName));
                long sourceSnapshot = table.currentSnapshot().snapshotId();
                assertThat(table.refs().entrySet().stream()
                        .filter(entry -> entry.getKey().startsWith("pangrova_index_"))
                        .map(entry -> entry.getValue().snapshotId()))
                        .containsExactly(sourceSnapshot);
            }
        }

        @Test
        @DisplayName("CREATE INDEX with WITH clause persists properties")
        void createIndexWithProperties() {
            sqlRunner.executeDdl("CREATE INDEX idx_inv ON " + fqn()
                    + "(description) USING INVERTED WITH ('inverted.analyzer'='standard')");

            List<TypedRow> indexes = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            assertThat(indexes).isNotEmpty();

            TypedRow idx = indexes.stream()
                    .filter(r -> "idx_inv".equals(r.getRaw("index_name").toString()))
                    .findFirst().orElseThrow();
            assertThat(idx.getRaw("index_type").toString()).isEqualTo("INVERTED");
        }

        @Test
        @DisplayName("CREATE INDEX IF NOT EXISTS is idempotent")
        void createIndexIfNotExistsIdempotent() {
            sqlRunner.executeDdl("CREATE INDEX idx_bloom ON " + fqn()
                    + "(user_id) USING BLOOM_FILTER");
            // Second call should not error
            sqlRunner.executeDdl("CREATE INDEX IF NOT EXISTS idx_bloom ON " + fqn()
                    + "(user_id) USING BLOOM_FILTER");

            List<TypedRow> indexes = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            long bloomCount = indexes.stream()
                    .filter(r -> "idx_bloom".equals(r.getRaw("index_name").toString()))
                    .count();
            assertThat(bloomCount).isEqualTo(1);
        }
    }

    // --- 35.1.4–35.1.5: DROP INDEX ---

    @Nested
    @DisplayName("DROP INDEX")
    class DropIndex {

        @Test
        @DisplayName("DROP INDEX removes index from SHOW INDEXES")
        void dropIndexRemovesFromShow() {
            sqlRunner.executeDdl("CREATE INDEX idx_bloom ON " + fqn()
                    + "(user_id) USING BLOOM_FILTER");
            sqlRunner.executeDdl("DROP INDEX idx_bloom ON " + fqn());

            List<TypedRow> indexes = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            boolean found = indexes.stream()
                    .anyMatch(r -> "idx_bloom".equals(r.getRaw("index_name").toString())
                            && !"DROPPED".equals(r.getRaw("state").toString()));
            assertThat(found).isFalse();
        }

        @Test
        @DisplayName("DROP INDEX IF EXISTS on non-existent index succeeds silently")
        void dropNonExistentIfExists() {
            sqlRunner.executeDdl("DROP INDEX IF EXISTS no_such_idx ON " + fqn());
            // No error thrown — test passes
        }
    }

    // --- 35.1.6: SHOW INDEXES ---

    @Nested
    @DisplayName("SHOW INDEXES")
    class ShowIndexes {

        @Test
        @DisplayName("SHOW INDEXES returns expected columns")
        void showIndexesColumns() {
            sqlRunner.executeDdl("CREATE INDEX idx_bloom ON " + fqn()
                    + "(user_id) USING BLOOM_FILTER");

            List<TypedRow> indexes = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            assertThat(indexes).isNotEmpty();

            TypedRow first = indexes.get(0);
            assertThat(first.columnNames()).containsExactly(
                    "index_name", "index_type", "columns", "state", "stale_reason", "created_at",
                    "algorithm", "metric", "index_id", "generation", "build_snapshot_id",
                    "last_indexed_snapshot_id", "updated_at");
        }
    }

    // --- 35.1.7: ALTER INDEX REBUILD ---

    @Nested
    @DisplayName("ALTER INDEX REBUILD")
    class AlterIndexRebuild {

        @Test
        @DisplayName("ALTER INDEX REBUILD on freshly created index succeeds")
        void rebuildIndex() throws Exception {
            sqlRunner.executeDdl("CREATE INDEX idx_bloom ON " + fqn()
                    + "(user_id) USING BLOOM_FILTER");

            awaitReadyIndex("idx_bloom");

            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (user_id, description, amount, status) VALUES"
                    + " (3, 'new generation', 300.0, 'ACTIVE')");

            sqlRunner.executeDdl("ALTER INDEX idx_bloom ON " + fqn() + " REBUILD");

            awaitReadyGeneration("idx_bloom", 1);
            var descriptor = requireActiveIndex("idx_bloom");
            assertThat(descriptor.generation()).isEqualTo(1);
            var oldMappings = new java.util.HashMap<String, IndexPublication.Mapping>();
            mappings(descriptor.id(), 0).forEach(mapping -> oldMappings.put(mapping.data(), mapping));
            int sharedSources = 0;
            for (var rebuilt : mappings(descriptor.id(), 1)) {
                var old = oldMappings.get(rebuilt.data());
                if (old == null) continue;
                assertThat(rebuilt.artifact()).isNotEqualTo(old.artifact()).contains("/g1/");
                verifyPhysicalArtifact(descriptor.id(), 0, old);
                verifyPhysicalArtifact(descriptor.id(), 1, rebuilt);
                sharedSources++;
            }
            assertThat(sharedSources).isPositive();
            try (var catalog = new HadoopCatalog(new Configuration(), icebergWarehouse().toString())) {
                var table = catalog.loadTable(TableIdentifier.of(SCHEMA, tableName));
                long rebuiltSnapshot = table.currentSnapshot().snapshotId();
                assertThat(table.refs().entrySet().stream()
                        .filter(entry -> entry.getKey().startsWith("pangrova_index_"))
                        .map(entry -> entry.getValue().snapshotId()))
                        .contains(rebuiltSnapshot);
            }

            List<TypedRow> indexes = sqlRunner.execute(
                    "SHOW INDEXES ON " + fqn());
            assertThat(indexes).isNotEmpty();
            assertThat(sqlRunner.execute("SELECT user_id FROM " + fqn() + " WHERE user_id = 3"))
                    .hasSize(1);
        }
    }

    @Nested
    @DisplayName("DROP and recreate index")
    class DropAndRecreate {

        @Test
        void keepsDroppedGenerationAddressableUntilGc() throws IOException {
            sqlRunner.executeDdl("CREATE INDEX idx_reused ON " + fqn()
                    + "(user_id) USING BLOOM_FILTER");
            awaitReadyIndex("idx_reused");
            var original = requireActiveIndex("idx_reused");
            var originalId = original.id();
            var originalGeneration = original.generation();
            sqlRunner.executeDdl("DROP INDEX idx_reused ON " + fqn());
            assertThat(history().retained(originalId, originalGeneration).dropped()).isTrue();

            sqlRunner.executeDdl("CREATE INDEX idx_reused ON " + fqn()
                    + "(user_id) USING BLOOM_FILTER");
            awaitReadyIndex("idx_reused");

            try (var catalog = new HadoopCatalog(new Configuration(), icebergWarehouse().toString())) {
                var table = catalog.loadTable(TableIdentifier.of(SCHEMA, tableName));
                assertThat(table.refs().keySet().stream()
                        .filter(name -> name.startsWith("pangrova_index_")))
                        .hasSize(2);
            }
            var replacement = requireActiveIndex("idx_reused");
            assertThat(replacement.id()).isNotEqualTo(originalId);
            assertThat(replacement.activeRevision()).isPresent();
            var retired = history().retained(originalId, originalGeneration);
            assertThat(retired.dropped()).isTrue();
            assertThat(retired.original().active()).isFalse();
        }
    }

    // --- 35.1.8: DDL validation errors ---

    @Nested
    @DisplayName("DDL Validation Errors")
    class DdlValidation {

        @Test
        void nativeRangeOverlapRequiresForce() {
            QueryError error = sqlRunner.executeExpectingError(
                    "CREATE INDEX idx_overlap ON " + fqn() + "(amount) USING BTREE");

            assertThat(error.message()).contains("overlaps with native MIN_MAX capability", "Use FORCE");
            assertThat(sqlRunner.execute("SHOW INDEXES FROM " + fqn())).isEmpty();
        }

        @Test
        @DisplayName("CREATE INDEX with duplicate name returns error")
        void duplicateNameError() {
            sqlRunner.executeDdl("CREATE INDEX idx_dup ON " + fqn()
                    + "(user_id) USING BLOOM_FILTER");

            QueryError error = sqlRunner.executeExpectingError(
                    "CREATE INDEX idx_dup ON " + fqn()
                            + "(amount) USING BTREE FORCE");
            assertThat(error.message().toLowerCase())
                    .containsAnyOf("already exists", "duplicate");
        }
    }

    // --- 35.1.9: Multi-column DDL validation ---

    @Nested
    @DisplayName("Multi-Column Index Validation")
    class MultiColumnValidation {

        @Test
        @DisplayName("BTREE publishes readable multi-column artifacts and preserves NULL query results")
        void btreePublishesCompositeArtifacts() throws Exception {
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (user_id, description, amount, status) VALUES (5, 'partial null', 500.0, NULL)");
            sqlRunner.executeDdl("CREATE INDEX idx_mc_btree ON " + fqn() + "(user_id, status) USING BTREE FORCE");
            awaitReadyIndex("idx_mc_btree");
            var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(ServiceLoader.load(IndexStrategyProvider.class)), true);
            var keys = new java.util.ArrayList<Comparable<?>>();
            var ready = requireActiveIndex("idx_mc_btree");
            int artifacts = 0;
            for (var mapping : mappings(ready.id(), ready.generation())) {
                var data = (BTreeIndexData) serializer.deserialize(
                        artifactBytes(ready.id(), ready.generation(), mapping)).orElseThrow();
                data.leafPages().forEach(page -> keys.addAll(page.keys()));
                artifacts++;
            }
            assertThat(artifacts).isPositive();
            assertThat(keys).containsExactlyInAnyOrder(new CompositeIndexKey(List.of(1L, "ACTIVE")),
                    new CompositeIndexKey(List.of(2L, "INACTIVE")));
            // Native currently prunes this envelope only for Bloom. These checks
            // prove query correctness after publication, not BTree pruning.
            assertThat(sqlRunner.execute("SELECT user_id FROM " + fqn() + " WHERE status IS NULL"))
                    .extracting(row -> ((Number) row.getRaw("user_id")).longValue()).containsExactly(5L);
            assertThat(sqlRunner.execute("SELECT user_id FROM " + fqn() + " WHERE user_id = 5"))
                    .extracting(row -> ((Number) row.getRaw("user_id")).longValue()).containsExactly(5L);
        }

        @Test
        @DisplayName("BLOOM_FILTER rejects multi-column index")
        void bloomFilterRejectsMultiColumn() {
            QueryError error = sqlRunner.executeExpectingError(
                    "CREATE INDEX idx_mc ON " + fqn()
                            + "(user_id, amount) USING BLOOM_FILTER");
            assertThat(error.message().toLowerCase())
                    .containsAnyOf("single-column", "single column", "one column");
        }
    }

    // --- R12.7: ALTER TABLE ADD COLUMN — index still works ---

    @Nested
    @DisplayName("ALTER TABLE ADD COLUMN with Index")
    class AddColumnWithIndex {

        @Test
        @DisplayName("Index remains functional after ALTER TABLE ADD COLUMN")
        void indexSurvivesAddColumn() {
            sqlRunner.executeDdl("CREATE INDEX idx_bloom ON " + fqn()
                    + "(user_id) USING BLOOM_FILTER");

            List<TypedRow> indexesBefore = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            assertThat(indexesBefore).isNotEmpty();

            // Add a new column to the table
            sqlRunner.executeDdl("ALTER TABLE " + fqn() + " ADD COLUMN notes VARCHAR");

            // Index should still be listed
            List<TypedRow> indexesAfter = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            boolean indexPresent = indexesAfter.stream()
                    .anyMatch(r -> "idx_bloom".equals(r.getRaw("index_name").toString()));
            assertThat(indexPresent)
                    .as("Index should survive ALTER TABLE ADD COLUMN")
                    .isTrue();

            // Query using the indexed column should still work
            List<TypedRow> results = sqlRunner.execute(
                    "SELECT user_id FROM " + fqn() + " WHERE user_id = 1");
            assertThat(results).isNotEmpty();
        }
    }

    // --- R12.7: DROP TABLE — indexes cleaned up ---

    @Nested
    @DisplayName("DROP TABLE Cleans Up Indexes")
    class DropTableCleansIndexes {

        @Test
        @DisplayName("DROP TABLE removes all associated indexes")
        void dropTableRemovesIndexes() {
            sqlRunner.executeDdl("CREATE INDEX idx_bloom ON " + fqn()
                    + "(user_id) USING BLOOM_FILTER");
            sqlRunner.executeDdl("CREATE INDEX idx_inv ON " + fqn()
                    + "(description) USING INVERTED");

            // Verify indexes exist
            List<TypedRow> indexes = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            assertThat(indexes.size()).isGreaterThanOrEqualTo(2);

            // Drop the table
            sqlRunner.executeDdl("DROP TABLE " + fqn());

            List<TypedRow> afterDrop = sqlRunner.execute(
                    "SHOW INDEXES FROM " + fqn());
            assertThat(afterDrop)
                    .as("Indexes should be cleaned up after DROP TABLE")
                    .isEmpty();
        }
    }

    // --- R12.7: RENAME TABLE — indexes follow ---

    @Nested
    @DisplayName("RENAME TABLE — Indexes Follow")
    class RenameTableIndexesFollow {

        @Test
        @DisplayName("RENAME TABLE on HadoopCatalog returns structured error")
        void renameTableOnHadoopCatalogReturnsError() {
            sqlRunner.executeDdl("CREATE INDEX idx_bloom ON " + fqn()
                    + "(user_id) USING BLOOM_FILTER");

            List<TypedRow> indexesBefore = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            assertThat(indexesBefore).isNotEmpty();

            String newTableName = tableName + "_renamed";
            String newFqn = FQN_PREFIX + newTableName;

            QueryError error = sqlRunner.executeExpectingError(
                    "ALTER TABLE " + fqn() + " RENAME TO " + newFqn);
            assertThat(error.message()).containsIgnoringCase("rename");
        }
    }
}
