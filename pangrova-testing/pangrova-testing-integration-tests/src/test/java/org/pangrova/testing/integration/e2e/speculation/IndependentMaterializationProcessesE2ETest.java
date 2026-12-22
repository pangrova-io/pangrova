package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS;
import static org.pangrova.testing.integration.e2e.speculation.ProcessMaterializationOracle.assertPublished;

/** Uses the packaged SQL roles without installing any materialization handlers in the fixture. */
@E2ETest
class IndependentMaterializationProcessesE2ETest extends ContainerTestBase {
    private static final Logger LOG = LoggerFactory.getLogger(IndependentMaterializationProcessesE2ETest.class);
    private static final String SOURCE = "spec_catalog.default.source_rows";
    private static final String DYNAMIC = "spec_catalog.default.retained_rows";
    private static final String VIEW = "spec_catalog.default.dependent_rows";

    @Test
    void incrementalRefreshAfterRestartPreservesTheDependentHeadUntilPublication() throws Exception {
        try (var processes = new IndependentLocalProcesses()) {
            try {
                verifyRefresh(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Materialization diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void scheduledRefreshAfterRestartPublishesTheFirstCommitOverAnEmptyGeneration() throws Exception {
        try (var processes = new IndependentLocalProcesses()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT)", GRPC_TLS);
                processes.query("CREATE DYNAMIC TABLE " + DYNAMIC
                        + " REFRESH_MODE = SNAPSHOT AS SELECT id FROM " + SOURCE, GRPC_TLS);
                var empty = assertPublished(processes, DYNAMIC, "FULL", null);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " SET TARGET_LAG = 'PT10S'", GRPC_TLS);
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " SUSPEND", GRPC_TLS);
                processes.command("INSERT INTO " + SOURCE + " VALUES (42), (42), (57)", GRPC_TLS);
                processes.restartQueryCoordinator();
                assertThat(assertPublished(processes, DYNAMIC, "FULL", null)).isEqualTo(empty);
                assertThat(processes.query("SHOW DYNAMIC TABLES", GRPC_TLS).output())
                        .contains(DYNAMIC, "SUSPENDED", "PT10S", empty.toString());
                processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " RESUME", GRPC_TLS);
                Awaitility.await("leader settles the durable scheduled refresh").atMost(Duration.ofSeconds(75))
                        .untilAsserted(() -> assertScheduledPublication(processes, empty));
                assertThat(assertPublished(processes, DYNAMIC, "FULL", null, 42L, 42L, 57L)).isNotEqualTo(empty);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Scheduled materialization diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void assertScheduledPublication(IndependentLocalProcesses processes, UUID empty)
            throws SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.prepareStatement("""
                        SELECT a.execution_anchor, s.consecutive_failures, s.target_lag_ms,
                               s.last_success_at, g.published_at, s.next_due_at
                        FROM materialization.schedules s
                        JOIN materialization.objects o USING (tenant_id, object_name)
                        JOIN materialization.generations g ON g.generation_id = o.published_generation_id
                        JOIN materialization.attempts a ON a.attempt_id = g.producing_attempt_id
                        WHERE s.tenant_id = ? AND s.object_name = ? AND s.state = 'ACTIVE'
                          AND s.last_success_at IS NOT NULL AND s.lease_owner IS NULL
                          AND g.generation_id <> ? AND g.state = 'PUBLISHED'
                          AND a.state = 'PUBLISHED' AND a.trigger_kind = 'SCHEDULED'
                        """)) {
            statement.setString(1, ProcessSecurityAuthority.TENANT);
            statement.setString(2, DYNAMIC);
            statement.setObject(3, empty);
            try (var result = statement.executeQuery()) {
                assertThat(result.next()).isTrue();
                assertThat(result.getString(1)).startsWith("mat-refresh-");
                assertThat(result.getInt(2)).isZero();
                assertThat(result.getLong(3)).isEqualTo(10_000L);
                var published = result.getTimestamp("published_at").toInstant();
                var due = result.getTimestamp("next_due_at").toInstant();
                assertThat(result.getTimestamp("last_success_at").toInstant()).isEqualTo(published);
                assertThat(due).isEqualTo(published.plusSeconds(10));
                LOG.info("event=scheduled_materialization_verified queryId={} published={} due={}",
                        result.getString(1), published, due);
                assertThat(result.next()).isFalse();
            }
        }
    }

    private static void verifyRefresh(IndependentLocalProcesses processes) throws Exception {
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        processes.command("CREATE TABLE " + SOURCE + " (id BIGINT)", GRPC_TLS);
        processes.command("INSERT INTO " + SOURCE + " VALUES (2), (2), (7)", GRPC_TLS);
        processes.query("CREATE DYNAMIC TABLE " + DYNAMIC
                + " REFRESH_MODE = AUTO AS SELECT id FROM " + SOURCE, GRPC_TLS);
        var original = assertPublished(processes, DYNAMIC, "FULL", null, 2L, 2L, 7L);
        processes.query("CREATE MATERIALIZED VIEW " + VIEW + " AS SELECT id FROM " + DYNAMIC, GRPC_TLS);
        var dependent = assertPublished(processes, VIEW, "FULL", null, 2L, 2L, 7L);

        processes.restartQueryCoordinator();
        try (var connection = processes.metadataDataSource().getConnection();
                var dependency = connection.prepareStatement("""
                        SELECT dependency_kind FROM materialization.dependencies
                        WHERE tenant_id = ? AND downstream_object = ? AND upstream_object = ?
                        """)) {
            dependency.setString(1, ProcessSecurityAuthority.TENANT);
            dependency.setString(2, VIEW);
            dependency.setString(3, DYNAMIC);
            try (var result = dependency.executeQuery()) {
                assertThat(result.next()).isTrue();
                assertThat(result.getString(1)).isEqualTo("DIRECT");
                assertThat(result.next()).isFalse();
            }
        }
        processes.command("INSERT INTO " + SOURCE + " VALUES (7), (11)", GRPC_TLS);
        processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", GRPC_TLS);
        assertThat(assertPublished(processes, DYNAMIC, "INCREMENTAL_APPEND_ONLY", original,
                2L, 2L, 7L, 7L, 11L)).isNotEqualTo(original);
        assertThat(assertPublished(processes, VIEW, "FULL", null, 2L, 2L, 7L)).isEqualTo(dependent);
        processes.query("REFRESH MATERIALIZED VIEW " + VIEW, GRPC_TLS);
        assertThat(assertPublished(processes, VIEW, "FULL", null, 2L, 2L, 7L, 7L, 11L)).isNotEqualTo(dependent);
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }
}
