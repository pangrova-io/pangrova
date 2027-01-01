package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.client.jdbc.exception.PangrovaSQLException;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.sql.SQLException;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS;

/** Cross-check SQL output, sealed native captures and the target lag across a Coordinator restart. */
@E2ETest
class IndependentFilteredMaterializationE2ETest extends ContainerTestBase {
    private static final String SOURCE = "spec_catalog.default.filter_source";
    private static final String DYNAMIC = "spec_catalog.default.filter_result";

    @Test
    void explicitRefreshUsesTheProtectedPredicateAndLagChangesDoNotRepublish() throws Exception {
        try (var storage = new IndependentStageStorage();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            processes.allowCatalog("lake", "db");
            IndependentMaterializationFixture.start(processes, storage, SOURCE, "id", "price");
            // The same principal has CREATE authority but a COMBINED host has no publication credentials.
            var rejected = processes.executeSql("CREATE CATALOG lake WITH ('connector'='iceberg','type'='meta',"
                    + "'warehouse'='s3://fixture-bucket/warehouse')", GRPC_TLS);
            assertThat(rejected.exitCode()).isNotZero();
            assertThat(rejected.errors()).contains("Meta authorization does not cover CREATE CATALOG");
            processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, price BIGINT) WITH ('format-version'='2')",
                    GRPC_TLS);
            processes.command("INSERT INTO " + SOURCE + " VALUES (1, 5), (2, 25), (3, 20)", GRPC_TLS);
            processes.requireMaterializationSources();
            processes.query("CREATE DYNAMIC TABLE " + DYNAMIC + " REFRESH_MODE = FULL AS SELECT id FROM "
                    + SOURCE + " WHERE price > 20", GRPC_TLS);
            processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH", GRPC_TLS);
            var initial = processes.publication(DYNAMIC).orElseThrow();
            var capture = initial.active().orElseThrow();
            assertThat(capture.sources()).hasSize(1);
            assertThat(capture.sources().get(0).table()).isEqualTo("filter_source");
            requireOnlyRow(processes, 2L);

            processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " SET TARGET_LAG = 'PT2M'", GRPC_TLS);
            processes.restartQueryCoordinator();
            var restored = processes.publication(DYNAMIC).orElseThrow();
            assertThat(restored.incarnation()).isEqualTo(initial.incarnation());
            assertThat(restored.definitionDigest()).isEqualTo(initial.definitionDigest());
            assertThat(restored.epoch()).isGreaterThan(initial.epoch());
            assertThat(restored.active()).contains(capture);
            try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                    var data = sql.executeQuery("DESCRIBE DYNAMIC TABLE " + DYNAMIC)) {
                assertThat(data.next()).isTrue();
                assertThat(data.getString("target_lag")).isEqualTo("PT2M");
                assertThat(UUID.fromString(data.getString("published_generation"))).isEqualTo(capture.id());
                assertThat(data.next()).isFalse();
            }
            requireOnlyRow(processes, 2L);
            processes.query("ALTER DYNAMIC TABLE " + DYNAMIC + " SUSPEND", GRPC_TLS);
            // A successful retained read alone would not prove that the successor was
            // authorized to append. The suspended view must still expose the old capture.
            processes.command("INSERT INTO " + SOURCE + " VALUES (4, 30)", GRPC_TLS);
            processes.requireMaterializationSources();
            try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                    var data = sql.executeQuery("SELECT id FROM " + SOURCE + " WHERE price > 25")) {
                assertThat(data.next()).isTrue();
                assertThat(data.getLong(1)).isEqualTo(4L);
                assertThat(data.next()).isFalse();
            }
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                var refusal = assertThrows(PangrovaSQLException.class,
                        () -> sql.execute("ALTER DYNAMIC TABLE " + DYNAMIC + " REFRESH"));
                assertThat(refusal.errorCode()).isEqualTo("MATERIALIZATION-0002");
            }
            assertThat(processes.publication(DYNAMIC).orElseThrow().active()).contains(capture);
            requireOnlyRow(processes, 2L);
        }
    }

    private static void requireOnlyRow(IndependentLocalProcesses processes, long expected) throws SQLException {
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT id FROM " + DYNAMIC)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(expected);
            assertThat(rows.next()).isFalse();
        }
    }
}
