package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.sync.RequestBody;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Isolated
@E2ETest
class IndependentHybridRetrievalE2ETest extends ContainerTestBase {
    private static final String SOURCE = "spec_catalog.default.documents";

    @Test
    void matchAndDistanceRankTheSameSnapshot() throws Exception {
        try (var storage = new IndependentStageStorage();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                processes.allowCatalog("index_store", "default");
                processes.configureNativeIndex(storage);
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("CREATE TABLE " + SOURCE + " (id BIGINT, content VARCHAR, embedding VECTOR(2))");
                    sql.execute("INSERT INTO " + SOURCE + " VALUES (1, 'distributed', CAST(ARRAY[1.0,2.0] AS ARRAY(FLOAT))),"
                            + "(2, 'other', CAST(ARRAY[3.0,4.0] AS ARRAY(FLOAT)))");
                }
                processes.enrollNativeIndex(NativeIndexFixture.qualifyRetirement(storage, processes));
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("CREATE INDEX docs_text ON " + SOURCE + " (content) USING INVERTED");
                    await("published text index").atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                        try (var db = processes.metadataDataSource().getConnection();
                                var query = db.createStatement();
                                var state = query.executeQuery("SELECT state, stale_reason FROM index_descriptors WHERE index_name='docs_text'")) {
                            assertThat(state.next()).isTrue();
                            assertThat(state.getString(1)).as("Index failure %s", state.getString(2)).isEqualTo("READY");
                        }
                    });
                    try (var rows = sql.executeQuery("SELECT id, L2_DISTANCE(embedding, ARRAY[1.0,2.0]) AS distance FROM "
                            + SOURCE + " WHERE MATCH(content, 'distributed') ORDER BY L2_DISTANCE(embedding, ARRAY[1.0,2.0]) LIMIT 1")) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getLong(1)).isEqualTo(1);
                        // The text and vector producers both put this document first. Either source
                        // alone would contribute only one reciprocal rank, and raw distance is zero.
                        assertThat(rows.getDouble(2)).isCloseTo(2.0 / 61, org.assertj.core.data.Offset.offset(1e-10));
                        assertThat(rows.next()).isFalse();
                    }
                    var db = processes.metadataDataSource();
                    var outputs = retainReplacements(db, storage);
                    sql.execute("DROP INDEX docs_text ON " + SOURCE);
                    await("original native index publication physically retired").atMost(Duration.ofMinutes(6))
                            .pollInterval(Duration.ofSeconds(2)).until(() -> sealed(db, outputs));
                    for (var output : outputs) output.verify(storage);
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Retrieval diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void appendedDocumentsJoinPublishedBaseWithGlobalBm25AndHybridRanks() throws Exception {
        try (var storage = new IndependentStageStorage();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                processes.allowCatalog("index_store", "default");
                processes.configureNativeIndex(storage, true);
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("CREATE TABLE " + SOURCE + " (id BIGINT, content VARCHAR, embedding VECTOR(2))");
                    sql.execute("INSERT INTO " + SOURCE + " VALUES "
                            + "(2, 'distributed distributed storage', CAST(ARRAY[2.0,2.0] AS ARRAY(FLOAT))),"
                            + "(4, 'local storage system', CAST(ARRAY[8.0,2.0] AS ARRAY(FLOAT)))");
                }
                processes.enrollNativeIndex(NativeIndexFixture.qualify(storage, processes));
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("CREATE INDEX docs_forward ON " + SOURCE + " (content) USING INVERTED");
                    var db = processes.metadataDataSource();
                    var base = awaitPublication(db, -1, 1);
                    verifyBm25(sql, 2, 2);
                    sql.execute("INSERT INTO " + SOURCE + " VALUES "
                            + "(3, 'distributed distributed distributed', CAST(ARRAY[1.0,2.0] AS ARRAY(FLOAT))),"
                            + "(1, 'distributed storage system', CAST(ARRAY[3.0,2.0] AS ARRAY(FLOAT)))");
                    var current = awaitPublication(db, base.generation(), 2);
                    assertThat(current.index()).isEqualTo(base.index());
                    assertThat(current.snapshot()).isNotEqualTo(base.snapshot());
                    assertThat(current.manifest()).isNotEqualTo(base.manifest());
                    assertThat(current.corpus()).isNotEqualTo(base.corpus());
                    assertThat(current.sources()).containsAll(base.sources());
                    verifyBm25(sql, 4, 3, 2, 1);
                    verifyHybrid(sql);
                    sql.execute("DROP INDEX docs_forward ON " + SOURCE);
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Retrieval diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyBm25(java.sql.Statement sql, int documents, int... ids) throws SQLException {
        // Every field has length three and each matching id is its term frequency.
        double idf = Math.log1p((documents - ids.length + 0.5) / (ids.length + 0.5));
        try (var rows = sql.executeQuery("SELECT id, BM25_SCORE(content, 'distributed') AS score FROM " + SOURCE
                + " WHERE MATCH(content, 'distributed') ORDER BY BM25_SCORE(content, 'distributed') DESC LIMIT 4")) {
            for (int id : ids) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(id);
                double expected = idf * id * 2.2 / (id + 1.2);
                assertThat(rows.getDouble(2)).isCloseTo(expected, org.assertj.core.data.Offset.offset(1e-10));
            }
            assertThat(rows.next()).isFalse();
        }
    }

    private static void verifyHybrid(java.sql.Statement sql) throws SQLException {
        try (var rows = sql.executeQuery("SELECT id, L2_DISTANCE(embedding, ARRAY[1.0,2.0]) AS distance FROM "
                + SOURCE + " WHERE MATCH(content, 'distributed') "
                + "ORDER BY L2_DISTANCE(embedding, ARRAY[1.0,2.0]) LIMIT 3")) {
            for (int rank = 1; rank <= 3; rank++) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(4 - rank);
                assertThat(rows.getDouble(2)).isCloseTo(2.0 / (60 + rank), org.assertj.core.data.Offset.offset(1e-10));
            }
            assertThat(rows.next()).isFalse();
        }
    }

    private record Publication(String index, long generation, String snapshot, String manifest,
                               String corpus, List<String> sources) {}

    private static Publication awaitPublication(DataSource db, long previous, int segments) {
        return await("forward text publication after " + previous).atMost(Duration.ofSeconds(165))
                .pollInterval(Duration.ofSeconds(1))
                .until(() -> publication(db, previous, segments), java.util.Objects::nonNull);
    }

    private static Publication publication(DataSource db, long previous, int segments) throws SQLException {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT d.index_id,d.generation,j.source_snapshot,j.manifest_sha256,j.published_object_count,
                       o.object_role,o.source_object_id,o.checksum_sha256,o.exact_revision_version
                FROM index_descriptors d JOIN artifact_build_jobs j
                  ON j.tenant_id=d.tenant_id AND j.artifact_id=d.index_id AND j.staging_generation=d.generation::text
                JOIN artifact_build_outputs o ON o.tenant_id=j.tenant_id AND o.job_id=j.job_id
                WHERE d.tenant_id=? AND d.index_name='docs_forward' AND d.state='READY' AND d.generation>?
                  AND j.state='PUBLISHED' AND j.artifact_type='TEXT_INDEX' AND o.object_scope<>'WORK_UNIT'
                """)) {
            query.setString(1, ProcessSecurityAuthority.TENANT);
            query.setLong(2, previous);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                var index = rows.getString("index_id");
                long generation = rows.getLong("generation");
                var snapshot = rows.getString("source_snapshot");
                var manifest = rows.getString("manifest_sha256");
                var postings = new ArrayList<String>();
                var locators = new ArrayList<String>();
                var corpus = new ArrayList<String>();
                do {
                    assertThat(rows.getString("manifest_sha256")).isNotBlank().isEqualTo(manifest);
                    assertThat(rows.getLong("published_object_count")).isEqualTo(2L * segments + 1);
                    assertThat(rows.getString("exact_revision_version")).isNotBlank().isNotEqualTo("null");
                    var source = rows.getString("source_object_id");
                    switch (rows.getString("object_role")) {
                        case "BM25_POSTINGS" -> postings.add(source);
                        case "ROW_LOCATORS" -> locators.add(source);
                        case "BM25_CORPUS_STATS" -> corpus.add(rows.getString("checksum_sha256"));
                        default -> throw new AssertionError("Unexpected published text role");
                    }
                } while (rows.next());
                assertThat(postings).hasSize(segments).doesNotHaveDuplicates()
                        .containsExactlyInAnyOrderElementsOf(locators);
                assertThat(corpus).hasSize(1);
                return new Publication(index, generation, snapshot, manifest, corpus.get(0), List.copyOf(postings));
            }
        }
    }

    private record Output(String tenant, String job, String manifest, String key, String version, String successor) {
        void verify(IndependentStageStorage storage) {
            var client = storage.objects();
            var bucket = storage.sourceBucket();
            var versions = client.listObjectVersions(r -> r.bucket(bucket).prefix(key));
            assertThat(versions.isTruncated()).isFalse();
            assertThat(versions.versions()).filteredOn(v -> v.key().equals(key)).extracting(v -> v.versionId())
                    .contains(successor).doesNotContain(version);
            assertThat(versions.deleteMarkers()).noneMatch(m -> m.key().equals(key));
            var latest = client.getObjectAsBytes(r -> r.bucket(bucket).key(key));
            assertThat(latest.response().versionId()).isEqualTo(successor);
            assertThat(latest.asUtf8String()).isEqualTo("independent successor");
        }
    }

    private static List<Output> retainReplacements(DataSource db, IndependentStageStorage storage) throws SQLException {
        var result = new ArrayList<Output>();
        try (var connection = db.getConnection(); var sql = connection.createStatement();
             var rows = sql.executeQuery("""
                     SELECT j.tenant_id,j.job_id,j.manifest_sha256,j.published_object_count,j.published_total_bytes,
                            o.exact_revision_key,o.exact_revision_version,o.checksum_sha256,o.size_bytes,
                            o.object_scope,o.object_role
                     FROM index_descriptors d JOIN artifact_build_jobs j
                       ON j.tenant_id=d.tenant_id AND j.artifact_id=d.index_id
                           AND j.staging_generation=d.generation::text
                     JOIN artifact_build_outputs o ON o.job_id=j.job_id AND o.tenant_id=j.tenant_id
                     WHERE d.index_name='docs_text' AND d.state='READY' AND j.state='PUBLISHED'
                       AND j.artifact_type='TEXT_INDEX' AND o.exact_revision_provider='S3'
                       AND j.native_index_reclaimed_at IS NULL AND o.native_index_reclaimed_at IS NULL
                     """)) {
            long count = 0;
            long total = 0;
            long publishedBytes = 0;
            var publishedRoles = new ArrayList<String>();
            var intermediateRoles = new ArrayList<String>();
            var client = storage.objects();
            var bucket = storage.sourceBucket();
            while (rows.next()) {
                count = rows.getLong("published_object_count");
                total = rows.getLong("published_total_bytes");
                var role = rows.getString("object_role");
                if ("WORK_UNIT".equals(rows.getString("object_scope"))) {
                    intermediateRoles.add(role);
                } else {
                    publishedBytes = Math.addExact(publishedBytes, rows.getLong("size_bytes"));
                    publishedRoles.add(role);
                }
                String key = rows.getString("exact_revision_key");
                String version = rows.getString("exact_revision_version");
                assertThat(key).startsWith(NativeIndexFixture.PREFIX + "/");
                var bytes = client.getObjectAsBytes(r -> r.bucket(bucket).key(key).versionId(version));
                assertThat(bytes.response().versionId()).isEqualTo(version);
                assertThat(bytes.response().contentLength()).isEqualTo(rows.getLong("size_bytes"));
                assertThat(Sha256Digests.sha256Hex(bytes.asByteArray())).isEqualTo(rows.getString("checksum_sha256"));
                var next = client.putObject(r -> r.bucket(bucket).key(key), RequestBody.fromString("independent successor"));
                assertThat(next.versionId()).isNotBlank().isNotIn("null", version);
                result.add(new Output(rows.getString("tenant_id"), rows.getString("job_id"),
                        rows.getString("manifest_sha256"), key, version, next.versionId()));
            }
            assertThat(publishedRoles).containsExactlyInAnyOrder("BM25_CORPUS_STATS", "BM25_POSTINGS", "ROW_LOCATORS")
                    .hasSize(Math.toIntExact(count));
            assertThat(publishedBytes).isEqualTo(total);
            assertThat(intermediateRoles).containsExactly("BM25_STATS_SHARD");
            assertThat(result).hasSize(publishedRoles.size() + intermediateRoles.size());
            assertThat(result).extracting(Output::key).doesNotHaveDuplicates();
        }
        return List.copyOf(result);
    }

    private static boolean sealed(DataSource db, List<Output> outputs) throws SQLException {
        var first = outputs.get(0);
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT o.exact_revision_key,o.exact_revision_version,o.native_index_reclaim_observation,
                       o.native_index_reclaim_absence_reason,o.native_index_reclaimed_at
                FROM artifact_build_jobs j JOIN artifact_build_outputs o USING (tenant_id,job_id)
                WHERE j.tenant_id=? AND j.job_id=? AND j.manifest_sha256=? AND j.native_index_reclaimed_at IS NOT NULL
                """)) {
            query.setString(1, first.tenant());
            query.setString(2, first.job());
            query.setString(3, first.manifest());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return false;
                var pending = new ArrayList<>(outputs);
                do {
                    var key = rows.getString(1);
                    var version = rows.getString(2);
                    assertThat(pending.removeIf(o -> key.equals(o.key()) && version.equals(o.version()))).isTrue();
                    assertThat(rows.getString(3)).isEqualTo("AFTER_DELETE_REQUEST");
                    assertThat(rows.getString(4)).isIn("NO_SUCH_KEY", "NO_SUCH_VERSION");
                    assertThat(rows.getTimestamp(5)).isNotNull();
                } while (rows.next());
                assertThat(pending).isEmpty();
            }
        }
        LoggerFactory.getLogger(IndependentHybridRetrievalE2ETest.class)
                .info("Native index retirement job={} manifest={} outputs={}",
                        first.job(), first.manifest(), outputs.size());
        return true;
    }
}
