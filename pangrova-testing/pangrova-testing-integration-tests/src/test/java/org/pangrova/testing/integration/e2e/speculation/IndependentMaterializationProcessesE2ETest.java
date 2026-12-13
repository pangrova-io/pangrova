package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.MessageDigest;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS;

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
                        SELECT a.execution_anchor, s.consecutive_failures, s.target_lag_ms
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
                LOG.info("event=scheduled_materialization_verified queryId={}", result.getString(1));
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

    private static UUID assertPublished(IndependentLocalProcesses processes, String name,
            String kind, UUID base, Long... expected) throws Exception {
        var read = processes.query("SELECT id FROM " + name + " ORDER BY id", GRPC_TLS);
        assertThat(read.output().lines().filter(line -> line.startsWith("|")).skip(1)
                .map(line -> Long.valueOf(line.split("\\|")[1].trim())).toList()).containsExactly(expected);

        try (var connection = processes.metadataDataSource().getConnection();
                var head = connection.prepareStatement("""
                        SELECT g.generation_id, g.refresh_kind, g.base_generation_id, g.physical_schema,
                               g.physical_table, g.producing_attempt_id, e.manifest_hash
                        FROM materialization.objects o
                        JOIN materialization.generations g ON g.generation_id = o.published_generation_id
                        JOIN materialization.attempts a ON a.attempt_id = g.producing_attempt_id
                        JOIN materialization.commit_evidence e ON e.attempt_id = a.attempt_id
                        WHERE o.tenant_id = ? AND o.object_name = ? AND g.state = 'PUBLISHED'
                          AND a.state = 'PUBLISHED' AND g.physical_catalog = 'spec_catalog'
                        """)) {
            head.setString(1, ProcessSecurityAuthority.TENANT);
            head.setString(2, name);
            try (var result = head.executeQuery();
                    var iceberg = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl())) {
                assertThat(result.next()).isTrue();
                UUID generation = result.getObject(1, UUID.class);
                assertThat(result.getString(2)).isEqualTo(kind);
                assertThat(result.getObject(3, UUID.class)).isEqualTo(base);
                var table = iceberg.loadTable(TableIdentifier.of(result.getString(4), result.getString(5)));
                var snapshot = table.currentSnapshot();
                try (var input = table.io().newInputFile(snapshot.manifestListLocation()).newStream()) {
                    assertThat(result.getString(7)).isEqualTo(HexFormat.of().formatHex(
                            MessageDigest.getInstance("SHA-256").digest(input.readAllBytes())));
                }
                var ids = new ArrayList<Long>();
                try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot.snapshotId()).build()) {
                    for (var row : rows) {
                        ids.add(row.get(0, Long.class));
                    }
                }
                assertThat(ids).containsExactlyInAnyOrder(expected);
                LOG.info("event=materialization_verified queryId={} generation={} attempt={} snapshot={} manifest={}",
                        read.queryId(), generation, result.getObject(6), snapshot.snapshotId(), result.getString(7));
                assertThat(result.next()).isFalse();
                return generation;
            }
        }
    }
}
