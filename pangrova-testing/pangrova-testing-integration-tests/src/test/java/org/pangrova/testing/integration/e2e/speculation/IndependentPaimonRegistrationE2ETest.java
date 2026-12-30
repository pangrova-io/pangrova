package org.pangrova.testing.integration.e2e.speculation;

import org.apache.paimon.schema.TableSchema;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import software.amazon.awssdk.services.s3.S3Client;

import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.OptionalLong;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Independent SQL clients compete for one managed Meta name; only the winner can author the first append. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentPaimonRegistrationE2ETest extends ContainerTestBase {
    private static final String NAME = "lake.db.docs";
    private static final SourceTableKey KEY = new SourceTableKey(ProcessSecurityAuthority.TENANT,
            new SchemaTableName("db", "docs"));

    @Test
    void competingOriginalCreatesKeepOnlyTheWinningSchemaAcrossRestart(@TempDir Path reports) throws Exception {
        IndependentPaimonCompactionE2ETest.withVersionedCatalog(reports, (processes, objects) -> {
            // The original reservation must not leave a serving name or stage SDK objects on refusal.
            var before = versions(objects);
            assertThat(names(processes)).doesNotContain("docs");
            rejected(processes, "CREATE TABLE " + NAME + " (id BIGINT) WITH ('file.format'='orc')", "PARQUET");
            rejected(processes, "CREATE TABLE IF NOT EXISTS " + NAME + " (id BIGINT)", "ORDINARY PAIMON CREATE");
            assertThat(names(processes)).doesNotContain("docs");
            assertThat(versions(objects)).isEqualTo(before);

            var start = new CyclicBarrier(2);
            var clients = Executors.newFixedThreadPool(2);
            String column;
            try {
                var first = clients.submit(() -> create(processes, start, "first_value"));
                var second = clients.submit(() -> create(processes, start, "second_value"));
                boolean firstWon = first.get(90, TimeUnit.SECONDS);
                boolean secondWon = second.get(90, TimeUnit.SECONDS);
                assertThat(firstWon).as("exactly one original CREATE committed").isNotEqualTo(secondWon);
                column = firstWon ? "first_value" : "second_value";
            } finally {
                clients.shutdownNow();
            }
            var catalog = processes.paimon("lake");
            var original = catalog.initial(KEY).orElseThrow();
            var schema = TableSchema.fromJson(original.seed().json());
            assertThat(schema.fields()).extracting(field -> field.name()).containsExactly("id", column);
            assertThat(catalog.select(KEY, OptionalLong.empty())).isEmpty();

            var registered = versions(objects);
            rejected(processes, "CREATE TABLE " + NAME + " (different BIGINT)", "CONFLICT", "ALREADY EXISTS",
                    "ALREADY_EXISTS");
            assertThat(catalog.initialForRead(KEY, original)).contains(original);
            assertThat(versions(objects)).isEqualTo(registered);

            long previous = processes.coordinatorPid();
            processes.restartStageCoordinatorKeepingWorkers(() -> {});
            assertThat(processes.coordinatorPid()).isNotEqualTo(previous);
            assertThat(catalog.initialForRead(KEY, original)).contains(original);
            assertThat(names(processes)).filteredOn("docs"::equals).hasSize(1);
            processes.command("INSERT INTO " + NAME + " VALUES (7, 11)", ResultProtocol.GRPC_TLS);
            var first = catalog.select(KEY, OptionalLong.of(1)).orElseThrow().publication();
            assertThat(first.root()).isEqualTo(original.root());
            assertThat(catalog.rows(first)).singleElement().satisfies(row -> {
                assertThat(row.getLong("id")).isEqualTo(7L);
                assertThat(row.getLong(column)).isEqualTo(11L);
            });
        });
    }

    private record ObjectVersion(String key, String version, boolean deleted) {}

    private static Set<ObjectVersion> versions(S3Client objects) {
        var versions = new HashSet<ObjectVersion>();
        for (var page : objects.listObjectVersionsPaginator(r -> r.bucket("fixture-bucket").prefix("warehouse/"))) {
            for (var entry : page.versions()) versions.add(new ObjectVersion(entry.key(), entry.versionId(), false));
            for (var entry : page.deleteMarkers()) versions.add(new ObjectVersion(entry.key(), entry.versionId(), true));
        }
        return Set.copyOf(versions);
    }

    private static List<String> names(IndependentLocalProcesses processes) throws SQLException {
        var names = new ArrayList<String>();
        try (var connection = processes.openJdbc(); var query = connection.createStatement();
                var result = query.executeQuery("SHOW TABLES IN lake.db")) {
            while (result.next()) names.add(result.getString("table_name"));
        }
        return List.copyOf(names);
    }

    private static void rejected(IndependentLocalProcesses processes, String sql, String... expected) throws SQLException {
        try (var connection = processes.openJdbc(); var query = connection.createStatement()) {
            var error = assertThrows(SQLException.class, () -> query.execute(sql));
            assertThat(List.of(expected)).as("rejected SQL: %s", error.getMessage())
                    .anyMatch(error.getMessage().toUpperCase(Locale.ROOT)::contains);
        }
    }

    private static boolean create(IndependentLocalProcesses processes, CyclicBarrier start, String column)
            throws Exception {
        try (var connection = processes.openJdbc(); var statement = connection.createStatement()) {
            start.await(30, TimeUnit.SECONDS);
            try {
                statement.execute("CREATE TABLE " + NAME + " (id BIGINT, " + column
                        + " BIGINT) WITH ('file.format'='parquet','manifest.merge-min-count'='1000')");
                return true;
            } catch (SQLException rejected) {
                String reason = rejected.getMessage().toUpperCase(Locale.ROOT);
                if (!reason.contains("CONFLICT") && !reason.contains("ALREADY EXISTS")
                        && !reason.contains("ALREADY_EXISTS")) throw rejected;
                return false;
            }
        }
    }
}
