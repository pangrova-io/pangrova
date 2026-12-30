package org.pangrova.testing.integration.e2e.module;

import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.lineage.DatasetRef;
import org.pangrova.governance.api.lineage.LineageBackend;
import org.pangrova.governance.api.lineage.LineageEvent;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.query.lifecycle.TenantAdmissionPort;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.exception.TenantQuotaExceededException;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.persistence.streaming.memory.InMemoryWatermarkStore;
import org.pangrova.streaming.api.watermark.WatermarkStore;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * E2E test for module integration: governance, resilience, streaming, tenant, indexing.
 *
 * <p>Each nested class validates one module's integration behavior using
 * the production service contracts, including signed MetaServer admission.
 *
 * <p>Implements: R9.5
 */
@DisplayName("Module Integration E2E")
class ModuleIntegrationE2ETest extends SqlE2ETestBase {

    private static final String CATALOG = "iceberg_catalog";
    private static final String SCHEMA = "default";

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(
                CATALOG, SCHEMA, icebergWarehouse().toString()));
    }

    // -----------------------------------------------------------------------
    // Governance: lineage events emitted on query completion
    // -----------------------------------------------------------------------

    @Nested
    @DisplayName("Governance — Lineage Events")
    class GovernanceLineage {

        private CapturingLineageBackend backend;
        private LineageEventEmitter emitter;

        @BeforeEach
        void initEmitter() {
            backend = new CapturingLineageBackend();
            emitter = new LineageEventEmitter(backend);
        }

        @AfterEach
        void closeEmitter() {
            if (emitter != null) {
                emitter.close();
            }
        }

        @Test
        @DisplayName("Start and complete events emitted for query lifecycle")
        void startAndCompleteEventsEmitted() {
            String queryId = "lineage-q-" + System.nanoTime();
            List<DatasetRef> inputs = List.of(new DatasetRef("ns", "input_table", List.of(), null));
            List<DatasetRef> outputs = List.of(new DatasetRef("ns", "output_table", List.of(), null));

            emitter.emitStartEvent(queryId, "SELECT * FROM t", inputs, outputs);
            emitter.emitCompleteEvent(queryId);

            // F-E2E-04 fix: poll until consumer drains both events instead of fixed sleep.
            org.awaitility.Awaitility.await("lineage-start+complete drained")
                    .atMost(java.time.Duration.ofSeconds(5))
                    .pollInterval(java.time.Duration.ofMillis(50))
                    .pollDelay(java.time.Duration.ZERO)
                    .until(() -> backend.events.stream()
                                    .filter(e -> e.eventType() == LineageEventType.START)
                                    .count() >= 1
                            && backend.events.stream()
                                    .filter(e -> e.eventType() == LineageEventType.COMPLETE)
                                    .count() >= 1);

            assertThat(backend.events).hasSizeGreaterThanOrEqualTo(2);
            assertThat(backend.events.stream()
                    .filter(e -> e.eventType() == LineageEventType.START)
                    .count()).isGreaterThanOrEqualTo(1);
            assertThat(backend.events.stream()
                    .filter(e -> e.eventType() == LineageEventType.COMPLETE)
                    .count()).isGreaterThanOrEqualTo(1);
        }

        @Test
        @DisplayName("Fail event emitted on query failure")
        void failEventEmittedOnFailure() {
            String queryId = "lineage-fail-" + System.nanoTime();

            emitter.emitStartEvent(queryId, "SELECT 1/0", List.of(), List.of());
            emitter.emitFailEvent(queryId, "Division by zero");

            // F-E2E-04 fix: poll until FAIL event consumed.
            org.awaitility.Awaitility.await("lineage-fail drained")
                    .atMost(java.time.Duration.ofSeconds(5))
                    .pollInterval(java.time.Duration.ofMillis(50))
                    .pollDelay(java.time.Duration.ZERO)
                    .until(() -> backend.events.stream()
                            .filter(e -> e.eventType() == LineageEventType.FAIL)
                            .count() >= 1);

            assertThat(backend.events.stream()
                    .filter(e -> e.eventType() == LineageEventType.FAIL)
                    .count()).isGreaterThanOrEqualTo(1);
        }
    }

    // -----------------------------------------------------------------------
    // Streaming: watermark tracked across CDC events
    // -----------------------------------------------------------------------

    @Nested
    @DisplayName("Streaming — Watermark Tracking")
    class StreamingWatermark {

        private WatermarkStore store;

        @BeforeEach
        void initTracker() {
            store = new InMemoryWatermarkStore();
        }

        @Test
        @DisplayName("Watermark advances monotonically across events")
        void watermarkAdvancesMonotonically() {
            String table = "cdc_events_table";
            Instant t1 = Instant.parse("2025-01-01T00:00:00Z");
            Instant t2 = Instant.parse("2025-01-01T00:01:00Z");
            Instant t3 = Instant.parse("2025-01-01T00:02:00Z");

            assertThat(store.advance(table, t1)).isEqualTo(t1);
            assertThat(store.load(table)).contains(t1);
            assertThat(store.advance(table, t2)).isEqualTo(t2);
            assertThat(store.load(table)).contains(t2);
            assertThat(store.advance(table, t3)).isEqualTo(t3);
            assertThat(store.load(table)).contains(t3);
        }

        @Test
        @DisplayName("Watermark regression is rejected")
        void watermarkRegressionRejected() {
            String table = "cdc_regression_table";
            Instant t1 = Instant.parse("2025-01-01T00:02:00Z");
            Instant t2 = Instant.parse("2025-01-01T00:01:00Z");

            store.advance(table, t1);
            assertThat(store.advance(table, t2)).isEqualTo(t1);
            assertThat(store.load(table)).contains(t1);
        }

        @Test
        @DisplayName("Multiple tables tracked independently")
        void multipleTablesTrackedIndependently() {
            Instant t1 = Instant.parse("2025-01-01T00:00:00Z");
            Instant t2 = Instant.parse("2025-06-01T00:00:00Z");

            store.advance("table_a", t1);
            store.advance("table_b", t2);

            assertThat(store.load("table_a")).contains(t1);
            assertThat(store.load("table_b")).contains(t2);
        }
    }

    // -----------------------------------------------------------------------
    // Tenant: query rejected when quota exceeded
    // -----------------------------------------------------------------------

    @Nested
    @DisplayName("Tenant — Quota Enforcement")
    class TenantQuotaEnforcement {

        private TenantAdmissionPort.VerifiedTenant select(String tenant, int active, int queued) {
            var user = new UserIdentity(tenant + "-user", java.util.Set.of(),
                    Map.of("tenant_id", tenant), Instant.now());
            return fileAuthorityFixture().tenantAdmission().resolveTenant(user,
                    ignored -> new TenantAdmissionPort.LocalUsage(active, queued));
        }

        @Test
        void zeroConcurrentQuotaDeniesAdmissionEvenWhenNoQueryIsRunning() {
            var selected = select("quota-denied", 0, 0);
            assertThat(selected.tenantId()).isEqualTo("quota-denied");
            assertThat(selected.maxConcurrentQueries()).isZero();
            assertThatThrownBy(selected::requireQuota).isInstanceOf(TenantQuotaExceededException.class);
        }

        @Test
        void signedLimitsApplyAtTheExactConcurrencyAndQueueBoundaries() {
            var selected = select("quota-limited", 9, 4);
            assertThat(selected.tenantId()).isEqualTo("quota-limited");
            assertThat(selected.maxConcurrentQueries()).isEqualTo(10);
            selected.requireQuota();
            assertThatThrownBy(() -> select("quota-limited", 10, 4).requireQuota())
                    .isInstanceOf(TenantQuotaExceededException.class);
            assertThatThrownBy(() -> select("quota-limited", 9, 5).requireQuota())
                    .isInstanceOf(TenantQuotaExceededException.class);
        }

        @Test
        void resourceQuotaRetainsItsMemoryLimitIndependentlyOfQueryAdmission() {
            var quota = new ResourceQuota(2L << 30, 10, 5, 30_000, 1L << 20, 0, 0, 0);
            var tenant = new Tenant("quota-limited", "Persist Tenant", TenantStatus.ACTIVE, quota,
                    List.of(CATALOG), List.of(), null, Map.of(), Instant.now(), "test");
            assertThat(tenant.quota().maxMemoryBytes()).isEqualTo(2L << 30);
        }
    }

    // -----------------------------------------------------------------------
    // Indexing: index built and used for data skipping
    // -----------------------------------------------------------------------

    @Nested
    @DisplayName("Indexing — Build and Data Skipping")
    class IndexingDataSkipping {

        @Test
        @DisplayName("CREATE INDEX succeeds and SHOW INDEXES lists it")
        void createIndexAndShowIndexes() {
            String tableName = "idx_test_" + Long.toHexString(System.nanoTime());
            dataSetup.createTestTable(CATALOG, SCHEMA, tableName,
                    "id BIGINT, category VARCHAR, amount BIGINT");
            StringBuilder sb = new StringBuilder();
            sb.append(String.format("INSERT INTO %s.%s.%s (id, category, amount) VALUES ",
                    CATALOG, SCHEMA, tableName));
            for (int i = 1; i <= 20; i++) {
                if (i > 1) sb.append(", ");
                sb.append(String.format("(%d, 'cat_%d', %d)", i, i % 5, i * 10));
            }
            sqlRunner.execute(sb.toString());

            sqlRunner.execute(String.format(
                    "CREATE INDEX bloom_idx ON %s.%s.%s (category) USING BLOOM_FILTER",
                    CATALOG, SCHEMA, tableName));

            var indexes = sqlRunner.execute(String.format(
                    "SHOW INDEXES FROM %s.%s.%s",
                    CATALOG, SCHEMA, tableName));

            assertThat(indexes).isNotEmpty();
            assertThat(indexes.stream()
                    .anyMatch(r -> "bloom_idx".equals(
                            String.valueOf(r.getRaw("index_name")))))
                    .isTrue();
        }

        @Test
        @DisplayName("Query with index returns correct results")
        void queryWithIndexReturnsCorrectResults() {
            String tableName = "idx_query_" + Long.toHexString(System.nanoTime());
            dataSetup.createTestTable(CATALOG, SCHEMA, tableName,
                    "id BIGINT, value BIGINT");
            StringBuilder sb2 = new StringBuilder();
            sb2.append(String.format("INSERT INTO %s.%s.%s (id, value) VALUES ",
                    CATALOG, SCHEMA, tableName));
            for (int i = 1; i <= 50; i++) {
                if (i > 1) sb2.append(", ");
                sb2.append(String.format("(%d, %d)", i, i * 100));
            }
            sqlRunner.execute(sb2.toString());

            sqlRunner.execute(String.format(
                    "CREATE INDEX btree_idx ON %s.%s.%s (value) USING BTREE FORCE",
                    CATALOG, SCHEMA, tableName));

            var rows = sqlRunner.execute(String.format(
                    "SELECT id, value FROM %s.%s.%s WHERE value >= 4000 ORDER BY id",
                    CATALOG, SCHEMA, tableName));

            assertThat(rows).hasSize(11); // ids 40-50
            long firstId = ((Number) rows.get(0).getRaw("id")).longValue();
            assertThat(firstId).isEqualTo(40);
        }
    }

    // -----------------------------------------------------------------------
    // Test helpers
    // -----------------------------------------------------------------------

    /**
     * In-memory lineage backend that captures all events for assertion.
     * Thread-safe via CopyOnWriteArrayList.
     */
    private static final class CapturingLineageBackend implements LineageBackend {
        final CopyOnWriteArrayList<LineageEvent> events = new CopyOnWriteArrayList<>();

        @Override
        public void send(LineageEvent event) {
            events.add(event);
        }

        @Override
        public void close() {}
    }
}
