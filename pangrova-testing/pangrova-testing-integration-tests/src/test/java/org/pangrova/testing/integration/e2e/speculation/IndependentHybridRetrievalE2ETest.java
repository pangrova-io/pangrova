package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.time.Duration;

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
                processes.enrollNativeIndex(NativeIndexFixture.qualify(storage, processes));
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
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Retrieval diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }
}
