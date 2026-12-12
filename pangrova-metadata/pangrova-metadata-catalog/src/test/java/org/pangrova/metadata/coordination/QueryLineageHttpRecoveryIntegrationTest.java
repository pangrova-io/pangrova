package org.pangrova.metadata.coordination;

import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.enums.ColumnDerivationKind;
import org.pangrova.metadata.governance.TestQualityRuleExecutor;
import org.pangrova.persistence.query.postgresql.lineage.JdbcQueryLineageOutbox;

import io.openlineage.client.transports.HttpConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.lineage.DatasetRef;
import org.pangrova.governance.api.lineage.LineageEvent;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.governance.lineage.openlineage.OpenLineageHttpTransport;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.testing.testkit.lineage.ReferenceLineageBackend;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Real SDK HTTP, PostgreSQL lock/acknowledgement and successor delivery; no replacement backend. */
class QueryLineageHttpRecoveryIntegrationTest {
    private static final java.util.Map<org.pangrova.connector.api.metadata.table.QualifiedTableName, java.util.UUID>
            tagTableIdentities = new java.util.concurrent.ConcurrentHashMap<>();

    private static final int FORMAL_HTTP_TIMEOUT_MS = 5000;
    private static final int STARTUP_HTTP_TIMEOUT_MS = 20_000;
    private static ReferenceLineageBackend reference;
    private DataSource dataSource;
    private JdbcQueryLineageOutbox outbox;

    @BeforeAll
    static void startReferenceBackend() throws Exception {
        reference = new ReferenceLineageBackend();
        try {
            String id = UUID.randomUUID().toString();
            var source = new DatasetRef.SourceColumnRef(reference.namespace(), "warm.source", "amount");
            var columns = java.util.Arrays.stream(ColumnDerivationKind.values())
                    .map(kind -> new DatasetRef.ColumnLineage(kind.name(), List.of(source), kind)).toList();
            try (var transport = transport(null, STARTUP_HTTP_TIMEOUT_MS)) {
                transport.send(new LineageEvent(LineageEventType.START, id, "fixture-readiness", "SELECT 1",
                        List.of(new DatasetRef(reference.namespace(), "warm.source", List.of(), null)),
                        List.of(new DatasetRef(reference.namespace(), "warm.target", columns, null)),
                        Map.of(), Instant.now()));
            }
            assertThat(reference.events(UUID.fromString(id))).hasSize(1);
        } catch (Exception | Error failure) {
            try { reference.close(); } catch (RuntimeException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    @AfterAll
    static void closeReferenceBackend() {
        if (reference != null) reference.close();
    }

    @BeforeEach
    void createActualOutbox() throws Exception {
        dataSource = SharedPostgresContainer.migratedDataSource("lineage_http");
        outbox = new JdbcQueryLineageOutbox(dataSource);
    }

    @Test
    void successorDeliversFrozenStartBeforeTerminalAndReplaysDoNotCreateNewLogicalFacts() throws Exception {
        String run = UUID.randomUUID().toString();
        QueryLineageFact start = fact(run, LineageEventType.START, 1000);
        QueryLineageFact complete = fact(run, LineageEventType.COMPLETE, 1001);
        outbox.append(complete);
        outbox.append(start);
        new JdbcQueryLineageOutbox(dataSource).append(start);
        try (var owner = new LineageEventEmitter(transport(null, FORMAL_HTTP_TIMEOUT_MS),
                new JdbcQueryLineageOutbox(dataSource), reference.namespace())) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(outbox.pendingCount()).isZero());
            var actual = reference.events(UUID.fromString(run));
            assertThat(actual).hasSize(2);
            assertThat(actual.get(0).path("eventType").asText()).isEqualTo("START");
            assertThat(actual.get(1).path("eventType").asText()).isEqualTo("COMPLETE");
            assertThat(Instant.parse(actual.get(0).path("eventTime").asText()).toEpochMilli()).isEqualTo(1000);
            assertThat(actual.get(1).at("/outputs/0/facets/columnLineage/fields/total/inputFields/0/field")
                    .asText()).isEqualTo("amount");
            owner.record(start);
            owner.record(complete);
            assertThat(outbox.pendingCount()).isZero();
        }
    }

    @Test
    void failedLocalAcknowledgementReplaysTheAcceptedFactWithItsOriginalDeliveryId() throws Exception {
        String run = UUID.randomUUID().toString();
        var start = fact(run, LineageEventType.START, System.currentTimeMillis());
        var fail = fact(run, LineageEventType.FAIL, start.timestampMs() + 1);
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE query_lineage_outbox ADD CONSTRAINT hold_ack CHECK (delivered_at IS NULL)");
            try (var owner = new LineageEventEmitter(transport(null, FORMAL_HTTP_TIMEOUT_MS),
                    outbox, reference.namespace())) {
                owner.record(start);
                owner.record(fail);
                await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                        assertThat(reference.events(UUID.fromString(run))).isNotEmpty());
            }
            var accepted = reference.events(UUID.fromString(run));
            assertThat(accepted).allSatisfy(event -> assertThat(event.at("/run/facets/pangrova_delivery/eventId")
                    .asText()).isEqualTo(start.eventId().toString()));
            assertThat(outbox.pendingCount()).isEqualTo(2);
            statement.execute("ALTER TABLE query_lineage_outbox DROP CONSTRAINT hold_ack");
            try (var successor = new LineageEventEmitter(transport(null, FORMAL_HTTP_TIMEOUT_MS),
                    new JdbcQueryLineageOutbox(dataSource), reference.namespace())) {
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(outbox.pendingCount()).isZero());
                var events = reference.events(UUID.fromString(run));
                assertThat(events).hasSize(accepted.size() + 2);
                assertThat(events.subList(0, events.size() - 1)).allSatisfy(event -> {
                    assertThat(event.path("eventType").asText()).isEqualTo("START");
                    assertThat(event.at("/run/facets/pangrova_delivery/eventId").asText())
                            .isEqualTo(start.eventId().toString());
                });
                var terminal = events.get(events.size() - 1);
                assertThat(terminal.path("eventType").asText()).isEqualTo("FAIL");
                assertThat(terminal.at("/run/facets/errorMessage/message").asText()).isEqualTo("actual query failure");
                assertThat(terminal.at("/run/facets/pangrova_delivery/eventId").asText())
                        .isEqualTo(fail.eventId().toString()).isNotEqualTo(start.eventId().toString());
            }
        }
    }

    @Test
    void successorDrainsTheRetainedBacklogAndTheReceiverSeesEachOrderedPair(
            org.junit.jupiter.api.TestReporter reporter) throws Exception {
        long originalTime = System.currentTimeMillis() - Duration.ofMinutes(2).toMillis();
        var runs = new java.util.ArrayList<UUID>();
        for (int index = 0; index < 32; index++) {
            UUID run = UUID.randomUUID();
            runs.add(run);
            outbox.append(fact(run.toString(), LineageEventType.COMPLETE, originalTime + 1));
            outbox.append(fact(run.toString(), LineageEventType.START, originalTime));
        }
        try (var connection = dataSource.getConnection(); var sample = connection.prepareStatement("""
                SELECT count(*) FILTER (WHERE delivered_at IS NULL),
                       extract(epoch FROM statement_timestamp()) -
                           min(created_at_ms) FILTER (WHERE delivered_at IS NULL) / 1000.0,
                       count(*) FILTER (WHERE delivered_at >= statement_timestamp() - interval '1 minute')
                FROM query_lineage_outbox WHERE namespace = ?
                """)) {
            sample.setString(1, reference.namespace());
            try (var rows = sample.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).isEqualTo(64);
                assertThat(rows.getDouble(2)).isGreaterThanOrEqualTo(119.0);
                assertThat(rows.getInt(3)).isZero();
            }
            long began = System.nanoTime();
            try (var successor = new LineageEventEmitter(transport(null, FORMAL_HTTP_TIMEOUT_MS),
                    new JdbcQueryLineageOutbox(dataSource), reference.namespace())) {
                await().atMost(Duration.ofMinutes(2)).untilAsserted(() -> assertThat(outbox.pendingCount()).isZero());
                long elapsed = Duration.ofNanos(System.nanoTime() - began).toMillis();
                try (var rows = sample.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getInt(1)).isZero();
                    assertThat(rows.getObject(2)).isNull();
                    assertThat(rows.getInt(3)).isPositive();
                    reporter.publishEntry(Map.of("backlogFacts", "64", "drainMillis", Long.toString(elapsed),
                            "acknowledgementsLastMinute", Integer.toString(rows.getInt(3))));
                }
                for (UUID run : runs) {
                    var events = reference.events(run);
                    assertThat(events).extracting(event -> event.path("eventType").asText())
                            .containsExactly("START", "COMPLETE");
                }
            }
        }
    }

    @Test
    void actualHttpNonAcceptanceRetainsBothFactsForSuccessor() throws Exception {
        String run = UUID.randomUUID().toString();
        outbox.append(fact(run, LineageEventType.START, 1000));
        outbox.append(fact(run, LineageEventType.FAIL, 1001));
        try (var owner = new LineageEventEmitter(transport("/api/v1/unsupported-ingestion", FORMAL_HTTP_TIMEOUT_MS),
                outbox, reference.namespace())) {
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(deliveryAttempts()).isPositive());
            assertThat(outbox.pendingCount()).isEqualTo(2);
            assertThat(reference.events(UUID.fromString(run))).isEmpty();
        }
        try (var successor = new LineageEventEmitter(transport(null, FORMAL_HTTP_TIMEOUT_MS),
                new JdbcQueryLineageOutbox(dataSource), reference.namespace())) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(outbox.pendingCount()).isZero());
            assertThat(reference.events(UUID.fromString(run))).extracting(event -> event.path("eventType").asText())
                    .containsExactly("START", "FAIL");
        }
    }

    @Test
    void timedOutCloseCannotEraseEnteredHttpAndRepeatedCloseWaitsForPhysicalOwner() throws Exception {
        String run = UUID.randomUUID().toString();
        QueryLineageFact start = fact(run, LineageEventType.START, 1000);
        QueryLineageFact abort = fact(run, LineageEventType.ABORT, 1001);
        var owner = new LineageEventEmitter(transport(null, 1000), outbox, reference.namespace(), 100);
        try {
            try (var lock = reference.connection(); var statement = lock.createStatement()) {
                lock.setAutoCommit(false);
                statement.execute("LOCK TABLE lineage_events IN ACCESS EXCLUSIVE MODE");
                try {
                    owner.record(start);
                    owner.record(abort);
                    await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(actualBlockedIngestion()).isTrue());
                    owner.close();
                    assertThat(owner.shutdownTimedOut()).isTrue();
                    assertThat(outbox.pendingCount()).isEqualTo(2);
                    assertThatThrownBy(() -> owner.record(start)).isInstanceOf(IllegalStateException.class);
                    await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                        owner.close();
                        assertThat(owner.shutdownTimedOut()).isFalse();
                    });
                    assertThat(outbox.pendingCount()).isEqualTo(2);
                } finally {
                    lock.rollback();
                }
            }
            try (var successor = new LineageEventEmitter(transport(null, FORMAL_HTTP_TIMEOUT_MS),
                    new JdbcQueryLineageOutbox(dataSource), reference.namespace())) {
                await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(outbox.pendingCount()).isZero());
                var events = reference.events(UUID.fromString(run));
                assertThat(events).filteredOn(event -> "ABORT".equals(event.path("eventType").asText())).hasSize(1);
                assertThat(events).filteredOn(event -> "START".equals(event.path("eventType").asText())).isNotEmpty()
                        .allSatisfy(event -> assertThat(Instant.parse(event.path("eventTime").asText()).toEpochMilli())
                                .isEqualTo(start.timestampMs()));
            }
        } finally {
            owner.close();
        }
    }

    @Test
    void governanceContextCloseRetainsPendingHttpOwnerUntilRepeatedCloseJoins() throws Exception {
        closeActualGovernanceOwner();
    }

    private void closeActualGovernanceOwner() throws Exception {
        String run = UUID.randomUUID().toString();
        var emitter = new LineageEventEmitter(transport(null, 1000), outbox, reference.namespace(), 100);
        var store = new org.pangrova.persistence.governance.postgresql.JdbcQualityRuleStore(dataSource);
        var handler = new org.pangrova.governance.runtime.quality.GovernanceStatementHandler(store,
                new org.pangrova.metadata.governance.TestQualityRuleExecutor(),
                new org.pangrova.governance.runtime.quality.DataQualityAlerter(
                        new org.pangrova.governance.runtime.quality.AlertChannelRegistry()));
        var scheduler = new org.pangrova.governance.runtime.quality.CronScheduler(handler);
        var context = new org.pangrova.governance.runtime.GovernanceContext(
                new org.pangrova.governance.runtime.GovernanceDeps(emitter, handler, null, scheduler, store, new org.pangrova.governance.runtime.classification.ColumnTagService(
                        table -> tagTableIdentities.computeIfAbsent(table, ignored -> java.util.UUID.randomUUID()))));
        AutoCloseable owner = context;
        try {
            try (var lock = reference.connection(); var statement = lock.createStatement()) {
                lock.setAutoCommit(false);
                statement.execute("LOCK TABLE lineage_events IN ACCESS EXCLUSIVE MODE");
                try {
                    emitter.record(fact(run, LineageEventType.START, 1000));
                    await().atMost(Duration.ofSeconds(5)).untilAsserted(
                            () -> assertThat(actualBlockedIngestion()).isTrue());
                    assertThatThrownBy(owner::close).isInstanceOf(IllegalStateException.class)
                            .hasMessageContaining("has not actually terminated");
                    assertThat(emitter.shutdownTimedOut()).isTrue();
                    assertThat(outbox.pendingCount()).isEqualTo(1);
                    assertThatThrownBy(() -> emitter.record(fact(run, LineageEventType.START, 1000)))
                            .isInstanceOf(IllegalStateException.class);
                    await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                        org.assertj.core.api.Assertions.assertThatCode(owner::close).doesNotThrowAnyException();
                        assertThat(emitter.shutdownTimedOut()).isFalse();
                    });
                    assertThat(outbox.pendingCount()).isEqualTo(1);
                } finally {
                    lock.rollback();
                }
            }
        } finally {
            owner.close();
        }
    }

    private long deliveryAttempts() throws Exception {
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT COALESCE(SUM(delivery_token),0) FROM query_lineage_outbox")) {
            if (!rows.next()) throw new IllegalStateException("Actual delivery rows could not be read");
            return rows.getLong(1);
        }
    }

    private boolean actualBlockedIngestion() throws Exception {
        try (var connection = reference.connection(); var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT EXISTS(SELECT 1 FROM pg_stat_activity "
                     + "WHERE wait_event_type='Lock' AND query LIKE '%lineage_events%')")) {
            if (!rows.next()) throw new IllegalStateException("Actual ingestion lock state could not be read");
            return rows.getBoolean(1);
        }
    }

    private static QueryLineageFact fact(String run, LineageEventType phase, long timestamp) {
        var source = new QueryLineageMetadata.SourceColumn(reference.namespace(), "source.orders", "amount");
        var column = new QueryLineageMetadata.Column("total", List.of(source),
                ColumnDerivationKind.AGGREGATE);
        var metadata = new QueryLineageMetadata(
                List.of(new QueryLineageMetadata.Dataset(reference.namespace(), "source.orders", List.of(), null)),
                List.of(new QueryLineageMetadata.Dataset(reference.namespace(), "target.totals", List.of(column), null)));
        return new QueryLineageFact(reference.namespace(), run, phase, timestamp,
                phase == LineageEventType.START ? "INSERT INTO target.totals SELECT SUM(amount) FROM source.orders" : null,
                phase == LineageEventType.FAIL ? "actual query failure" : null, metadata);
    }

    private static OpenLineageHttpTransport transport(String endpoint, int timeoutMs) {
        var config = new HttpConfig();
        config.setUrl(reference.endpoint());
        config.setEndpoint(endpoint);
        config.setTimeoutInMillis(timeoutMs);
        return new OpenLineageHttpTransport(config, reference.namespace());
    }
}
