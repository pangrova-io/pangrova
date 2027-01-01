package org.pangrova.testing.integration.e2e.index.vector;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.testing.integration.e2e.index.NativeIndexE2ETestBase.QueryEvidence;
import org.pangrova.testing.integration.e2e.index.VectorIndexChecks;
import org.pangrova.testing.integration.e2e.speculation.IndependentAnnScope;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.types.value.ColumnValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.pangrova.testing.integration.e2e.index.VectorIndexChecks.assertDatasetSnapshot;
import static org.pangrova.testing.integration.e2e.index.VectorIndexChecks.assertExact;

/** Compare two immutable Native generations on the same stored FLOAT32 rows and snapshot. */
@Isolated
@E2ETest
class NativeVectorLifecycleE2ETest extends ContainerTestBase {
    private static final Logger LOG = LoggerFactory.getLogger(NativeVectorLifecycleE2ETest.class);
    private static final String TABLE = "spec_catalog.default.vector_lifecycle";
    private static final int DIMENSION = 16;
    private static final int ROWS = 1_000;
    private static final int K = 20;

    @Test
    void hnswAndIvfPqServeTheSameSnapshotAndDropRestoresExactSearch() throws Exception {
        IndependentAnnScope.run(scope -> {
            populate(scope);
            var baseline = scope.executeObserved("SELECT id, embedding FROM " + TABLE);
            assertExact(baseline);
            var stored = baseline.rows().stream().collect(Collectors.toMap(
                    row -> ((Number) row.getRaw("id")).longValue(),
                    row -> ((ColumnValue.VectorValue) row.get("embedding")).value()));
            assertThat(stored).hasSize(ROWS);
            assertThat(stored.values().stream().map(Arrays::toString).distinct()).hasSize(ROWS);
            var checks = scope.enroll();
            verifyLifecycle(scope, checks, baseline, stored, "HNSW", "'ef_search'='100'");
            verifyLifecycle(scope, checks, baseline, stored, "IVF_PQ",
                    "'coarse_clusters'='4','nprobes'='4','pq_subvectors'='8','pq_bits_per_code'='8'");
            scope.execute("DROP TABLE " + TABLE);
        });
    }

    @Test
    void appendedVectorsJoinPublishedBaseAndNewSegmentsBeforeGlobalRerank() throws Exception {
        IndependentAnnScope.run(scope -> {
            populate(scope);
            var checks = scope.enroll();
            verifyAppend(scope, checks, "HNSW", "'ef_search'='100'", ROWS);
            verifyAppend(scope, checks, "IVF_PQ",
                    "'coarse_clusters'='4','nprobes'='4','pq_subvectors'='8','pq_bits_per_code'='8'", ROWS + 100);
        }, true);
    }

    private static void verifyAppend(IndependentAnnScope scope, VectorIndexChecks checks, String algorithm,
            String options, int before) throws Exception {
        String index = "idx_append_" + algorithm.toLowerCase(java.util.Locale.ROOT);
        scope.execute("CREATE INDEX " + index + " ON " + TABLE
                + "(embedding) USING VECTOR WITH ('algorithm'='" + algorithm + "','metric'='L2'," + options + ")");
        var initial = checks.awaitPublishedVectorIndex(index, TABLE);
        var base = segments(initial);
        assertThat(base).hasSize(before / 100);
        append(scope, new Random(before), before, before + 100);
        org.awaitility.Awaitility.await("automatic forward " + algorithm + " publication")
                .atMost(Duration.ofSeconds(165)).pollInterval(Duration.ofSeconds(1)).until(() -> {
                    var current = checks.findIndex(index, TABLE);
                    return current.generation() > initial.descriptor().generation()
                            && current.state() == IndexState.READY;
                });
        var next = checks.awaitPublishedVectorIndex(index, TABLE);
        assertThat(next.descriptor().indexId()).isEqualTo(initial.descriptor().indexId());
        assertThat(next.manifest().sourceSnapshot()).isNotEqualTo(initial.manifest().sourceSnapshot());
        assertThat(next.manifest().manifestSha256()).isNotEqualTo(initial.manifest().manifestSha256());
        var current = segments(next);
        assertThat(current).hasSize(base.size() + 1).containsAllEntriesOf(base);
        var all = scope.executeObserved("SELECT id, embedding FROM " + TABLE);
        checks.assertPublishedOraclePopulation(next, all);
        var stored = all.rows().stream().collect(Collectors.toMap(
                row -> ((Number) row.getRaw("id")).longValue(),
                row -> ((ColumnValue.VectorValue) row.get("embedding")).value()));
        assertThat(stored).hasSize(before + 100);
        for (long id : new long[]{1L, before + 1L}) {
            var point = stored.get(id);
            var observed = scope.executeObserved(search(point));
            assertDatasetSnapshot(observed, next);
            double threshold = checks.assertAnn(next, observed);
            verifyRanking(stored, point, observed, threshold, algorithm);
            assertThat(((Number) observed.rows().get(0).getRaw("id")).longValue()).isEqualTo(id);
        }
        checks.assertMaterializedOracleVectors(next, all);
        scope.assertPhysicalVectorRows(next);
        LOG.info("event=vector_forward algorithm={} base={} current={} previous={} manifest={} job={}",
                algorithm, base.size(), current.size(), initial.manifest().manifestSha256(),
                next.manifest().manifestSha256(), next.manifest().jobId());
        scope.execute("DROP INDEX " + index + " ON " + TABLE);
    }

    private static Map<String, String> segments(VectorIndexChecks.PublishedIndex index) {
        return index.outputs().stream().filter(output -> output.objectRole().equals("RAW_VECTORS"))
                .peek(output -> {
                    assertThat(output.exactRevision()).isPresent();
                    assertThat(output.rowCount()).isEqualTo(100);
                }).collect(Collectors.toMap(GenerationOutput::sourceObjectId, GenerationOutput::checksumSha256));
    }

    private static void populate(IndependentAnnScope scope) throws Exception {
        scope.execute("CREATE TABLE " + TABLE + " (id BIGINT, embedding VECTOR(" + DIMENSION + "))");
        append(scope, new Random(812_257), 0, ROWS);
    }

    private static void append(IndependentAnnScope scope, Random input, int offset, int end) throws Exception {
        for (int start = offset; start < end; start += 100) {
            var insert = new StringBuilder("INSERT INTO ").append(TABLE).append(" VALUES ");
            for (int i = start; i < start + 100; i++) {
                float[] coords = new float[DIMENSION];
                for (int j = 0; j < DIMENSION; j++) coords[j] = input.nextFloat() * 2 - 1;
                if (i > start) insert.append(',');
                insert.append('(').append(i + 1).append(", ARRAY").append(Arrays.toString(coords)).append(')');
            }
            scope.execute(insert.toString());
        }
    }

    private static void verifyLifecycle(IndependentAnnScope scope, VectorIndexChecks checks, QueryEvidence baseline,
            Map<Long, float[]> stored, String algorithm, String options) throws Exception {
        var index = "idx_" + algorithm.toLowerCase(java.util.Locale.ROOT);
        scope.execute("CREATE INDEX " + index + " ON " + TABLE
                + "(embedding) USING VECTOR WITH ('algorithm'='" + algorithm + "','metric'='L2'," + options + ")");
        var published = checks.awaitPublishedVectorIndex(index, TABLE);
        assertThat(published.descriptor().properties()).containsEntry("algorithm", algorithm);
        checks.assertPublishedOraclePopulation(published, baseline);
        var manifest = published.manifest();
        LOG.info("event=vector_published algorithm={} snapshot={} manifest={} job={} baselineQuery={} rows={}",
                algorithm, manifest.sourceSnapshot(), manifest.manifestSha256(), manifest.jobId(), queryId(baseline),
                stored.size());
        for (int i = 1; i <= 4; i++) {
            var point = midpoint(stored.get(97L * i), stored.get(137L * i));
            var observed = scope.executeObserved(search(point));
            assertDatasetSnapshot(observed, published);
            double required = checks.assertAnn(published, observed);
            var bindings = observed.tasks().stream().flatMap(task -> task.request().getOperatorBindingsList().stream())
                    .filter(binding -> binding.getArtifactsList().stream()
                            .anyMatch(artifact -> artifact.getArtifactId().equals(published.descriptor().indexId())))
                    .toList();
            assertThat(bindings).isNotEmpty().allSatisfy(binding -> assertThat(
                    binding.getExecutionPolicy().getApproximation().getRecallK()).isEqualTo(K));
            verifyRanking(stored, point, observed, required, algorithm);
        }
        checks.assertMaterializedOracleVectors(published, baseline);
        scope.assertPhysicalVectorRows(published);
        scope.execute("DROP INDEX " + index + " ON " + TABLE);
        var point = midpoint(stored.get(97L), stored.get(137L));
        var after = scope.executeObserved(search(point));
        assertExact(after);
        assertDatasetSnapshot(after, published);
        verifyRanking(stored, point, after, 1.0, "EXACT_AFTER_DROP_" + algorithm);
    }

    private static String queryId(QueryEvidence evidence) {
        return evidence.tasks().get(0).request().getAttempt().getQueryOrJobId();
    }

    private static String search(float[] point) {
        var expression = "L2_DISTANCE(embedding, ARRAY" + Arrays.toString(point) + ")";
        return "SELECT id, " + expression + " AS dist FROM " + TABLE + " ORDER BY " + expression + " LIMIT " + K;
    }

    private static float[] midpoint(float[] first, float[] second) {
        var point = new float[DIMENSION];
        for (int i = 0; i < DIMENSION; i++) point[i] = (first[i] + second[i]) * 0.5f;
        return point;
    }

    private static void verifyRanking(Map<Long, float[]> stored, float[] point, QueryEvidence observed,
            double required, String algorithm) {
        Map<Long, Double> distances = stored.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> distance(e.getValue(), point)));
        List<Long> expected = distances.keySet().stream().sorted(Comparator.comparingDouble(distances::get)).toList();
        assertThat(distances.get(expected.get(K - 1))).isLessThan(distances.get(expected.get(K)));
        List<Long> actual = observed.rows().stream().map(row -> ((Number) row.getRaw("id")).longValue()).toList();
        assertThat(actual).hasSize(K).doesNotHaveDuplicates();
        double previous = -1;
        for (int i = 0; i < K; i++) {
            double value = ((Number) observed.rows().get(i).getRaw("dist")).doubleValue();
            double exact = distances.get(actual.get(i));
            assertThat(value).isFinite().isGreaterThanOrEqualTo(previous)
                    .isCloseTo(exact, within(Math.max(1e-6, exact * 1e-5)));
            previous = value;
        }
        long hits = expected.subList(0, K).stream().filter(actual::contains).count();
        double recall = (double) hits / K;
        LOG.info("event=vector_recall algorithm={} query={} k={} hits={} recall={} threshold={}",
                algorithm, queryId(observed), K, hits, recall, required);
        assertThat(recall).isGreaterThanOrEqualTo(required);
    }

    private static double distance(float[] vector, float[] point) {
        assertThat(vector).hasSize(DIMENSION);
        double length = 0;
        for (int i = 0; i < DIMENSION; i++) length = Math.hypot(length, (double) vector[i] - point[i]);
        return length;
    }
}
