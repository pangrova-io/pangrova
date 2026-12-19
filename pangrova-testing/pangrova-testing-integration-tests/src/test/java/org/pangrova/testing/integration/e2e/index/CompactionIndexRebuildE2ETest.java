package org.pangrova.testing.integration.e2e.index;

import org.pangrova.types.value.TypedRow;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * E2E tests for compaction triggering index rebuild cycles.
 *
 * <p>Every assertion here is made through the client-visible SQL surface:
 * {@code COMPACT}, {@code SHOW FILES}, and {@code SHOW INDEXES ... WITH STATUS}.
 * Compaction is verified to actually rewrite data files, the published index
 * generation is verified to report the rewritten source as changed, and
 * {@code ALTER INDEX ... REBUILD} is verified to converge on the compacted file
 * set with complete coverage.
 *
 * <p>Validates: Requirements 11.AC1, 11.AC2, 11.AC3
 */
@DisplayName("Compaction Index Rebuild E2E")
class CompactionIndexRebuildE2ETest extends SqlE2ETestBase {

    private static final String CATALOG = "iceberg_catalog";
    private static final String SCHEMA = "default";
    private static final String FQN_PREFIX = CATALOG + "." + SCHEMA + ".";
    private static final Duration PUBLISH_TIMEOUT = Duration.ofSeconds(120);
    private static final Duration PUBLISH_POLL = Duration.ofMillis(500);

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
        tableName = "t_compact_" + method + "_" + System.nanoTime();
        sqlRunner.executeDdl("CREATE TABLE " + fqn()
                + " (id BIGINT, value BIGINT, category VARCHAR)");
    }

    private String fqn() {
        return FQN_PREFIX + tableName;
    }

    /** Data-file paths currently visible to a client through {@code SHOW FILES}. */
    private Set<String> dataFiles() {
        return sqlRunner.execute("SHOW FILES FROM " + fqn()).stream()
                .filter(row -> "DATA".equalsIgnoreCase(String.valueOf(row.getRaw("content"))))
                .map(row -> String.valueOf(row.getRaw("file_path")))
                .collect(Collectors.toSet());
    }

    /** One row of {@code SHOW INDEXES ... WITH STATUS} projected onto its status columns. */
    private Map<String, Object> indexStatus(String indexName) {
        List<TypedRow> rows = sqlRunner.execute(
                "SHOW INDEXES FROM " + fqn() + " WITH STATUS");
        TypedRow row = rows.stream()
                .filter(candidate -> indexName.equals(candidate.getRaw("index_name")))
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "Index " + indexName + " is not listed by SHOW INDEXES: "
                                + rows.stream().map(r -> String.valueOf(r.getRaw("index_name")))
                                        .collect(Collectors.joining(", "))));
        return Map.of(
                "state", String.valueOf(row.getRaw("state")),
                "freshness_status", String.valueOf(row.getRaw("freshness_status")),
                "coverage_status", String.valueOf(row.getRaw("coverage_status")),
                "current_files", ((Number) row.getRaw("current_files")).longValue(),
                "covered_files", ((Number) row.getRaw("covered_files")).longValue());
    }

    private void awaitReady(String indexName) {
        Awaitility.await("index " + indexName + " published")
                .atMost(PUBLISH_TIMEOUT)
                .pollInterval(PUBLISH_POLL)
                .untilAsserted(() -> assertThat(indexStatus(indexName).get("state"))
                        .isEqualTo("READY"));
    }

    /**
     * Writes {@code batches} separate small files so an explicit compaction has
     * a mergeable cohort. Two rows per INSERT keeps each write in its own file.
     */
    private void insertSmallFiles(int batches) {
        for (int batch = 0; batch < batches; batch++) {
            long first = batch * 2L + 1;
            sqlRunner.execute("INSERT INTO " + fqn()
                    + " (id, value, category) VALUES (" + first + ", " + first * 10
                    + ", 'C" + batch + "'), (" + (first + 1) + ", " + (first + 1) * 10
                    + ", 'C" + batch + "')");
        }
    }

    @Nested
    @DisplayName("Explicit COMPACT Rewrites Data Files")
    class ExplicitCompactionRewrite {

        @Test
        @DisplayName("COMPACT merges the small-file cohort and preserves every row")
        void compactMergesSmallFiles() {
            insertSmallFiles(6);
            Set<String> before = dataFiles();
            assertThat(before).hasSizeGreaterThanOrEqualTo(6);

            sqlRunner.executeDdl("COMPACT " + fqn());

            Set<String> after = dataFiles();
            assertThat(after).as("compaction retired the small files").hasSizeLessThan(before.size());
            assertThat(after).as("compaction produced new file paths")
                    .doesNotContainAnyElementsOf(before);

            List<TypedRow> rows = sqlRunner.execute("SELECT id FROM " + fqn() + " ORDER BY id");
            assertThat(rows).hasSize(12);
            assertThat(rows.get(0).getRaw("id")).isEqualTo(1L);
            assertThat(rows.get(11).getRaw("id")).isEqualTo(12L);
        }

        @Test
        @DisplayName("Aggregates over the compacted cohort match the pre-compaction values")
        void aggregateStableAcrossCompaction() {
            insertSmallFiles(6);
            List<TypedRow> pre = sqlRunner.execute(
                    "SELECT count(*) AS total, sum(value) AS amount FROM " + fqn());
            long preTotal = ((Number) pre.get(0).getRaw("total")).longValue();
            long preAmount = ((Number) pre.get(0).getRaw("amount")).longValue();

            sqlRunner.executeDdl("COMPACT " + fqn());

            List<TypedRow> post = sqlRunner.execute(
                    "SELECT count(*) AS total, sum(value) AS amount FROM " + fqn());
            assertThat(((Number) post.get(0).getRaw("total")).longValue()).isEqualTo(preTotal);
            assertThat(((Number) post.get(0).getRaw("amount")).longValue()).isEqualTo(preAmount);
        }
    }

    @Nested
    @DisplayName("Index Lifecycle Across Compaction")
    class IndexLifecycleAcrossCompaction {

        @Test
        @DisplayName("Compaction invalidates the published index source")
        void compactionInvalidatesPublishedIndexSource() {
            insertSmallFiles(6);
            sqlRunner.executeDdl("CREATE INDEX idx_value ON " + fqn()
                    + "(value) USING BLOOM_FILTER");
            awaitReady("idx_value");

            Map<String, Object> stable = indexStatus("idx_value");
            assertThat(stable.get("freshness_status")).isEqualTo("CURRENT_SOURCE");
            assertThat(stable.get("coverage_status")).isEqualTo("COMPLETE");
            long coveredBefore = (Long) stable.get("covered_files");

            sqlRunner.executeDdl("COMPACT " + fqn());

            Map<String, Object> invalidated = indexStatus("idx_value");
            assertThat(invalidated.get("freshness_status"))
                    .as("compaction changed the physical source of the published generation")
                    .isEqualTo("SOURCE_CHANGED");
            assertThat(((Long) invalidated.get("current_files")))
                    .as("current file count follows the compacted cohort")
                    .isLessThan(coveredBefore);
        }

        @Test
        @DisplayName("ALTER INDEX REBUILD restores complete coverage of compacted files")
        void rebuildRestoresFullCoverageAfterCompaction() {
            insertSmallFiles(6);
            sqlRunner.executeDdl("CREATE INDEX idx_cat ON " + fqn()
                    + "(category) USING BLOOM_FILTER");
            awaitReady("idx_cat");
            long filesBefore = dataFiles().size();

            sqlRunner.executeDdl("COMPACT " + fqn());
            long filesAfter = dataFiles().size();
            assertThat(filesAfter).isLessThan(filesBefore);

            sqlRunner.executeDdl("ALTER INDEX idx_cat ON " + fqn() + " REBUILD");

            Awaitility.await("index covers the compacted file set")
                    .atMost(PUBLISH_TIMEOUT)
                    .pollInterval(PUBLISH_POLL)
                    .untilAsserted(() -> {
                        Map<String, Object> status = indexStatus("idx_cat");
                        assertThat(status.get("state")).isEqualTo("READY");
                        assertThat(status.get("freshness_status")).isEqualTo("CURRENT_SOURCE");
                        assertThat(status.get("coverage_status")).isEqualTo("COMPLETE");
                        assertThat(status.get("covered_files"))
                                .isEqualTo(((Long) status.get("current_files")));
                    });

            List<TypedRow> rows = sqlRunner.execute(
                    "SELECT id FROM " + fqn() + " WHERE category = 'C3' ORDER BY id");
            assertThat(rows).hasSize(2);
            assertThat(rows).allMatch(row -> ((Number) row.getRaw("id")).longValue() >= 7L
                    && ((Number) row.getRaw("id")).longValue() <= 8L);
        }
    }

    @Nested
    @DisplayName("Post-Compaction Query Correctness")
    class PostCompactionCorrectness {

        @Test
        @DisplayName("Indexed equality lookup stays correct after compaction")
        void queryCorrectAfterDataChanges() {
            insertSmallFiles(6);
            sqlRunner.executeDdl("CREATE INDEX idx_query ON " + fqn()
                    + "(value) USING BLOOM_FILTER");
            awaitReady("idx_query");
            sqlRunner.executeDdl("COMPACT " + fqn());

            List<TypedRow> rows = sqlRunner.execute(
                    "SELECT * FROM " + fqn() + " WHERE value = 50");

            assertThat(rows).hasSize(1);
            assertThat(rows.get(0).getRaw("id")).isEqualTo(5L);
        }

        @Test
        @DisplayName("Every compacted row remains accessible through the index predicate")
        void allDataAccessibleAfterCompaction() {
            insertSmallFiles(6);
            sqlRunner.executeDdl("CREATE INDEX idx_cat ON " + fqn()
                    + "(category) USING BLOOM_FILTER");
            awaitReady("idx_cat");

            sqlRunner.executeDdl("COMPACT " + fqn());

            List<TypedRow> rows = sqlRunner.execute(
                    "SELECT * FROM " + fqn() + " WHERE category = 'C0' ORDER BY id");
            assertThat(rows).hasSize(2);
            assertThat(rows).allMatch(r -> "C0".equals(String.valueOf(r.getRaw("category"))));
        }
    }

    @Nested
    @DisplayName("Index Effectiveness After Changes")
    class IndexEffectivenessAfterChanges {

        @Test
        @DisplayName("Range query still works correctly after compaction")
        void rangeQueryAfterDataEvolution() {
            insertSmallFiles(6);
            sqlRunner.executeDdl("CREATE INDEX idx_val ON " + fqn()
                    + "(value) USING BLOOM_FILTER");
            awaitReady("idx_val");

            sqlRunner.executeDdl("COMPACT " + fqn());

            List<TypedRow> rows = sqlRunner.execute(
                    "SELECT * FROM " + fqn() + " WHERE value BETWEEN 50 AND 100 ORDER BY value");

            assertThat(rows).isNotEmpty();
            assertThat(rows).allMatch(r -> {
                long val = ((Number) r.getRaw("value")).longValue();
                return val >= 50 && val <= 100;
            });
            assertThat(rows).hasSize(6);
        }
    }
}
