package org.pangrova.testing.integration.e2e.index;


import org.pangrova.types.value.TypedRow;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.IndexPublication;
import org.pangrova.server.coordinator.bootstrap.MetaIndexHistoryFixture;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.awaitility.Awaitility.await;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * E2E tests for index generation rollback and DROP semantics.
 *
 * <p>Proves that index versioning with generation fencing (task 5.2)
 * supports rollback by keeping N-1 generations, and that DROP INDEX
 * correctly marks all generations as DROPPED for GC cleanup.
 *
 * <p>DEDUP: {@link GcGenerationFencingE2ETest} covers REBUILD lifecycle
 * and GC safety. {@link GenerationIsolationE2ETest} covers data-change
 * correctness. This test focuses on rollback retention and DROP semantics.
 */
@DisplayName("Index Generation Rollback E2E")
class IndexGenerationRollbackE2ETest extends SqlE2ETestBase {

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
        tableName = "t_rollback_" + method + "_" + System.nanoTime();
        sqlRunner.executeDdl("CREATE TABLE " + fqn()
                + " (id BIGINT, value BIGINT, status VARCHAR)");
    }

    private String fqn() {
        return FQN_PREFIX + tableName;
    }


    // ── Scenario 1: GC keeps N-1 for rollback ──

    @Nested
    @DisplayName("Scenario 1 — GC keeps N-1 for rollback")
    class GcKeepsNMinusOneForRollback {

        @Test
        @DisplayName("After REBUILD (gen 2), gen 1 index files still exist for rollback")
        void previousGenerationRetainedAfterRebuild() {
            // Seed data
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, status) VALUES (1, 100, 'ACTIVE'), (2, 200, 'ACTIVE')");
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, status) VALUES (3, 300, 'INACTIVE'), (4, 400, 'INACTIVE')");

            // Create index (gen 1)
            sqlRunner.executeDdl("CREATE INDEX idx_rb ON " + fqn()
                    + "(status) USING BLOOM_FILTER");
            IndexReadiness.awaitReady(sqlRunner, fqn(), "idx_rb");

            // Verify gen 1 exists and works
            List<TypedRow> beforeRebuild = sqlRunner.execute(
                    "SELECT * FROM " + fqn() + " WHERE status = 'ACTIVE'");
            assertThat(beforeRebuild).hasSize(2);

            // Trigger rebuild → gen 2
            sqlRunner.executeDdl("ALTER INDEX idx_rb ON " + fqn() + " REBUILD");

            // Index should still be functional (gen 2 active)
            List<TypedRow> afterRebuild = sqlRunner.execute(
                    "SELECT * FROM " + fqn() + " WHERE status = 'ACTIVE'");
            assertThat(afterRebuild).hasSize(2);

            // Verify via metadata store: gen 1 files still exist (N-1 kept for rollback)
            // GC policy: only delete generation N-2 and older, keep N-1
            await("both physical index generations")
                    .atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> assertThat(countIndexGenerations(tableName, "idx_rb"))
                            .as("Both gen 1 (rollback) and gen 2 (active) should exist")
                            .isGreaterThanOrEqualTo(2));

            // Verify SHOW INDEXES still lists the index as active
            List<TypedRow> indexes = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            assertThat(indexes).anyMatch(r ->
                    "idx_rb".equals(r.getRaw("index_name").toString()));
        }

        @Test
        @DisplayName("Query correctness preserved across rebuild with rollback retention")
        void queryCorrectnessAcrossRebuildWithRollback() {
            // Seed data across multiple inserts
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, status) VALUES (1, 10, 'X'), (2, 20, 'Y')");
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, status) VALUES (3, 30, 'X'), (4, 40, 'Z')");

            // Create index (gen 1)
            sqlRunner.executeDdl("CREATE INDEX idx_rb2 ON " + fqn()
                    + "(status) USING BLOOM_FILTER");
            IndexReadiness.awaitReady(sqlRunner, fqn(), "idx_rb2");

            // Verify gen 1 query
            List<TypedRow> gen1Result = sqlRunner.execute(
                    "SELECT * FROM " + fqn() + " WHERE status = 'X'");
            assertThat(gen1Result).hasSize(2);

            // Insert more data before rebuild
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, status) VALUES (5, 50, 'X')");

            // Rebuild → gen 2
            sqlRunner.executeDdl("ALTER INDEX idx_rb2 ON " + fqn() + " REBUILD");

            // Gen 2 should cover all data including post-gen1 inserts
            List<TypedRow> gen2Result = sqlRunner.execute(
                    "SELECT * FROM " + fqn() + " WHERE status = 'X'");
            assertThat(gen2Result).hasSize(3);

            // Full table scan should return all 5 rows
            List<TypedRow> allRows = sqlRunner.execute("SELECT * FROM " + fqn());
            assertThat(allRows).hasSize(5);
        }
    }

    // ── Scenario 2: DROP INDEX marks all generations ──

    @Nested
    @DisplayName("Scenario 2 — DROP INDEX marks all generations DROPPED")
    class DropIndexMarksAllGenerations {

        @Test
        @DisplayName("DROP INDEX after CREATE marks all generations DROPPED and GC cleans up")
        void dropIndexMarksAllGenerationsDropped() {
            // Seed data
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, status) VALUES (1, 100, 'A'), (2, 200, 'B')");
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, status) VALUES (3, 300, 'A'), (4, 400, 'C')");

            // Create index (gen 1)
            sqlRunner.executeDdl("CREATE INDEX idx_drop ON " + fqn()
                    + "(status) USING BLOOM_FILTER");

            // Verify index exists
            List<TypedRow> indexesBefore = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            assertThat(indexesBefore).anyMatch(r ->
                    "idx_drop".equals(r.getRaw("index_name").toString()));

            // DROP INDEX — should mark all generations as DROPPED
            sqlRunner.executeDdl("DROP INDEX idx_drop ON " + fqn());

            // SHOW INDEXES filters out DROPPED — index should not appear
            List<TypedRow> indexesAfter = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            boolean hasActiveIndex = indexesAfter.stream()
                    .anyMatch(r -> "idx_drop".equals(r.getRaw("index_name").toString()));
            assertThat(hasActiveIndex)
                    .as("Dropped index should not appear in SHOW INDEXES")
                    .isFalse();

            // Verify all generations are marked DROPPED in metadata store
            int activeDescriptors = countActiveIndexDescriptors(tableName, "idx_drop");
            assertThat(activeDescriptors)
                    .as("No active index descriptor should remain after DROP INDEX")
                    .isZero();

            // Query should still work correctly without index
            List<TypedRow> rows = sqlRunner.execute(
                    "SELECT * FROM " + fqn() + " WHERE status = 'A'");
            assertThat(rows).hasSize(2);
        }

        @Test
        @DisplayName("DROP INDEX after REBUILD marks both generations DROPPED")
        void dropAfterRebuildMarksAllGenerationsDropped() {
            // Seed data
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, status) VALUES (1, 10, 'P'), (2, 20, 'Q')");

            // Create index (gen 1)
            sqlRunner.executeDdl("CREATE INDEX idx_drop2 ON " + fqn()
                    + "(status) USING BLOOM_FILTER");
            IndexReadiness.awaitReady(sqlRunner, fqn(), "idx_drop2");
            var initial = requireIndex("idx_drop2");
            long initialSnapshot = initial.definition().snapshot().snapshotId();
            SnapshotPinProvider pins = snapshotPins();
            assertThat(pins.getSnapshotPinsForIndex(CATALOG, SCHEMA, tableName, initial.id().toString()))
                    .extracting(org.pangrova.connector.api.index.SnapshotPinReference::snapshotToken)
                    .contains(Long.toString(initialSnapshot));
            var initialFiles = files(initial.id(),initial.generation());
            assertThat(initialFiles).isNotEmpty().allSatisfy(mapping -> {
                assertThat(mapping.generation()).isEqualTo(initial.generation());
                assertPhysicalIndexFile(mapping);
            });

            // Force a distinct Iceberg snapshot so the rebuild must own another tag.
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, status) VALUES (3, 30, 'R')");

            // Rebuild → gen 2
            sqlRunner.executeDdl("ALTER INDEX idx_drop2 ON " + fqn() + " REBUILD");
            await("rebuilt scalar generation and physical files")
                    .atMost(Duration.ofSeconds(30))
                    .untilAsserted(() -> {
                        var rebuilt = requireIndex("idx_drop2");
                        assertThat(rebuilt.activeRevision()).isPresent();
                        assertThat(rebuilt.generation()).isEqualTo(initial.generation() + 1);
                        assertThat(rebuilt.definition().snapshot()).isNotEqualTo(initial.definition().snapshot());
                        long rebuiltSnapshot = rebuilt.definition().snapshot().snapshotId();
                        assertThat(pins.getSnapshotPinsForIndex(
                                CATALOG, SCHEMA, tableName, initial.id().toString()))
                                .extracting(org.pangrova.connector.api.index.SnapshotPinReference::snapshotToken)
                                .containsExactlyInAnyOrder(
                                        Long.toString(initialSnapshot), Long.toString(rebuiltSnapshot));
                        var files = java.util.stream.Stream.concat(files(initial.id(),initial.generation()).stream(),
                                files(rebuilt.id(),rebuilt.generation()).stream()).toList();
                        assertThat(files).extracting(PhysicalMapping::generation)
                                .contains(initial.generation(), rebuilt.generation());
                        files.forEach(mapping -> assertPhysicalIndexFile(mapping));
                    });

            // Verify index still active after rebuild
            List<TypedRow> indexesMid = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            assertThat(indexesMid).anyMatch(r ->
                    "idx_drop2".equals(r.getRaw("index_name").toString()));

            // DROP INDEX — should mark ALL generations (gen 1 + gen 2) as DROPPED
            sqlRunner.executeDdl("DROP INDEX idx_drop2 ON " + fqn());
            var retired=history().retained(initial.id(),initial.generation());
            assertThat(retired.dropped()).isTrue();
            assertThat(retired.declaration().generation()).isEqualTo(initial.generation()+1);
            var retiredSuccessor=history().retained(initial.id(),retired.declaration().generation());
            assertThat(retiredSuccessor.dropped()).isTrue();
            assertThat(retired.original().active()).isFalse();assertThat(retiredSuccessor.original().active()).isFalse();
            // DROP retires query use immediately. The default grace period keeps
            // both physical generations and Iceberg refs until the GC cycle.
            assertThat(pins.getSnapshotPinsForIndex(CATALOG, SCHEMA, tableName, initial.id().toString()))
                    .hasSize(2);
            files(initial.id(),initial.generation()).forEach(mapping -> assertPhysicalIndexFile(mapping));
            files(initial.id(),retired.declaration().generation()).forEach(mapping -> assertPhysicalIndexFile(mapping));

            // Verify no active index remains
            List<TypedRow> indexesAfter = sqlRunner.execute("SHOW INDEXES FROM " + fqn());
            boolean hasActiveIndex = indexesAfter.stream()
                    .anyMatch(r -> "idx_drop2".equals(r.getRaw("index_name").toString()));
            assertThat(hasActiveIndex)
                    .as("All generations should be DROPPED after DROP INDEX")
                    .isFalse();

            // Verify via metadata: no non-DROPPED generations remain
            int activeDescriptors = countActiveIndexDescriptors(tableName, "idx_drop2");
            assertThat(activeDescriptors)
                    .as("No active index descriptor should remain after DROP INDEX")
                    .isZero();

            // Query correctness without index
            List<TypedRow> rows = sqlRunner.execute(
                    "SELECT * FROM " + fqn() + " WHERE status = 'P'");
            assertThat(rows).hasSize(1);
        }

        @Test
        @DisplayName("DROP retires the index after a real file build and data remains queryable")
        void dropRetiresIndexAfterRealFileBuild() {
            // Seed substantial data
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, status) VALUES (1, 100, 'ACTIVE'), (2, 200, 'ACTIVE')");
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, status) VALUES (3, 300, 'INACTIVE'), (4, 400, 'INACTIVE')");
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, status) VALUES (5, 500, 'ACTIVE'), (6, 600, 'PENDING')");

            // Verify a real physical build before checking the DROP state.
            sqlRunner.executeDdl("CREATE INDEX idx_stale ON " + fqn()
                    + "(status) USING BLOOM_FILTER");
            IndexReadiness.awaitReady(sqlRunner, fqn(), "idx_stale");
            assertThat(countIndexFileMappings(tableName, "idx_stale"))
                    .as("the index has persisted file mappings before DROP")
                    .isPositive();
            sqlRunner.executeDdl("DROP INDEX idx_stale ON " + fqn());

            // Physical mappings are retained until GC safely releases the
            // snapshot pin; DROP must retire the published descriptor now.
            assertThat(countActiveIndexDescriptors(tableName, "idx_stale"))
                    .as("the dropped index is no longer active")
                    .isZero();

            // All data should still be queryable
            List<TypedRow> allRows = sqlRunner.execute("SELECT * FROM " + fqn());
            assertThat(allRows).hasSize(6);

            // Filtered queries should return correct results
            List<TypedRow> activeRows = sqlRunner.execute(
                    "SELECT * FROM " + fqn() + " WHERE status = 'ACTIVE'");
            assertThat(activeRows).hasSize(3);
        }
    }

    // ── Metadata store helpers ──

    /**
     * Counts distinct generations for a given index in the metadata store.
     */
    private MetaIndexHistoryFixture history() {
        return new MetaIndexHistoryFixture(fileAuthorityFixture(),authenticatedCatalogSession(CATALOG),CATALOG,SCHEMA,tableName);
    }
    private IndexAuthorityClient.Row requireIndex(String name){
        var rows=history().directory().rows().stream().filter(r -> r.definition().name().equals(name)).toList();
        assertThat(rows).hasSize(1);var row=rows.get(0);assertThat(row.activeRevision()).isPresent();return row;
    }
    private int countIndexGenerations(String table,String name){
        assertThat(table).isEqualTo(tableName);var row=requireIndex(name);
        // Open originals, retaining N and N-1 before attributing either physical generation.
        var observed=new java.util.HashSet<Integer>();
        for(int n=Math.max(0,row.generation()-1);n<=row.generation();n++){
            var current=files(row.id(),n);assertThat(current).isNotEmpty();
            current.forEach(m->{assertPhysicalIndexFile(m);observed.add(m.generation());});
        }
        return observed.size();
    }
    private record PhysicalMapping(int generation,IndexPublication.Mapping original) {}
    private List<PhysicalMapping> files(java.util.UUID id,int generation){
        var selected=history().retained(id,generation).original().content();assertThat(selected.id()).isEqualTo(id);
        assertThat(selected.generation()).isEqualTo(generation);return selected.files().stream()
                .map(f->new PhysicalMapping(selected.generation(),f)).toList();
    }
    private SnapshotPinProvider snapshotPins() {
        var current = authenticatedCatalogSession(CATALOG);
        var scoped = org.pangrova.metadata.connector.DefaultConnectorSession.fromSessionContext(
                new org.pangrova.metadata.api.session.MetadataSessionContext(current.getUser(), CATALOG, SCHEMA,
                        "UTC", "en", current.getProperties(), current.getProperties().get("tenant_id"), "",
                        "index-pin-test"));
        return metadataBootstrap.catalogRegistry().getCatalog(CATALOG)
                .getMetadata(scoped)
                .getScopedIndexSupport(scoped).orElseThrow()
                .getSnapshotPinProvider().orElseThrow();
    }

    private void assertPhysicalIndexFile(PhysicalMapping value) {
        var m=value.original();String location=m.artifact();
        Path path=location.startsWith("file:")?Path.of(java.net.URI.create(location)):Path.of(location);
        assertThat(path.isAbsolute()).isTrue();
        assertThat(Files.isRegularFile(path)).as("persisted scalar index file: %s",path).isTrue();
        try {
            assertThat(Files.size(path)).isEqualTo(m.size());var sha=java.security.MessageDigest.getInstance("SHA-256");
            try(var in=new java.security.DigestInputStream(Files.newInputStream(path),sha)){
                in.transferTo(java.io.OutputStream.nullOutputStream());
            }
            assertThat(java.util.HexFormat.of().formatHex(sha.digest())).isEqualTo(m.checksum());
        }catch(java.io.IOException|java.security.NoSuchAlgorithmException e){throw new IllegalStateException("Cannot verify "+path,e);}
    }
    private int countActiveIndexDescriptors(String table,String name){
        assertThat(table).isEqualTo(tableName);
        return Math.toIntExact(history().directory().rows().stream().filter(r->r.definition().name().equals(name)).count());
    }
    private int countIndexFileMappings(String table,String name){
        assertThat(table).isEqualTo(tableName);var row=requireIndex(name);return files(row.id(),row.generation()).size();
    }
}
