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

import java.nio.file.Files;
import java.nio.file.Path;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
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
        var gate = new AtomicReference<Path>();
        withGate(reports, gate, (processes, objects) -> {
            Path directory = gate.get();
            // The original reservation must not leave a serving name or stage SDK objects on refusal.
            var before = versions(objects);
            assertThat(names(processes)).doesNotContain("docs");
            rejected(processes, "CREATE TABLE " + NAME + " (id BIGINT) WITH ('file.format'='orc')", "PARQUET");
            rejected(processes, "CREATE TABLE IF NOT EXISTS " + NAME + " (id BIGINT)", "ORDINARY PAIMON CREATE");
            assertThat(names(processes)).doesNotContain("docs");
            assertThat(versions(objects)).isEqualTo(before);

            var start = new CyclicBarrier(2);
            var clients = Executors.newFixedThreadPool(2);
            Files.createFile(directory.resolve("armed"));
            List<String> winner;
            List<String> loser;
            try {
                var first = clients.submit(() -> create(processes, start, "first_value"));
                var second = clients.submit(() -> create(processes, start, "second_value"));
                winner = receipt(directory, "first_value.arrived");
                loser = receipt(directory, "second_value.arrived");
                assertThat(winner).hasSize(8);
                assertThat(loser).hasSize(8);
                // Query, candidate table UUID, original seed, declaration, foreground acceptance,
                // original operation and mutation are independent. Fence numbers can legitimately agree.
                for (int field : List.of(0, 2, 3, 4, 5, 6, 7)) {
                    assertThat(winner.get(field)).isNotEqualTo(loser.get(field));
                }
                assertThat(names(processes)).doesNotContain("docs");
                assertThat(versions(objects)).isEqualTo(before);
                Files.createFile(directory.resolve("first_value.release"));
                assertThat(first.get(45, TimeUnit.SECONDS)).isTrue();
                var applied = receipt(directory, "first_value.committed");
                assertThat(applied).hasSize(3);
                assertThat(applied.get(0)).isEqualTo(winner.get(0));
                assertThat(applied.get(1)).isEqualTo(winner.get(4));
                assertThat(Long.parseLong(applied.get(2))).isPositive();
                Files.createFile(directory.resolve("second_value.release"));
                assertThat(second.get(45, TimeUnit.SECONDS)).isFalse();
                assertThat(receipt(directory, "second_value.declined"))
                        .containsExactly(loser.get(0), loser.get(7), "CONFLICT");
                assertThat(directory.resolve("second_value.committed")).doesNotExist();
            } finally {
                Files.deleteIfExists(directory.resolve("armed"));
                // Unblock outstanding client calls even when an assertion fails; do not let them outlive the fixture.
                for (var label : List.of("first_value", "second_value")) {
                    Files.writeString(directory.resolve(label + ".release"), "");
                }
                clients.shutdownNow();
            }
            var catalog = processes.paimon("lake");
            var original = catalog.initial(KEY).orElseThrow();
            assertThat(original.root().tableUuid().toString()).isEqualTo(winner.get(2)).isNotEqualTo(loser.get(2));
            assertThat(original.seed().sha256()).isEqualTo(winner.get(3)).isNotEqualTo(loser.get(3));
            var schema = TableSchema.fromJson(original.seed().json());
            assertThat(schema.fields()).extracting(field -> field.name()).containsExactly("id", "first_value");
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
                assertThat(row.getLong("first_value")).isEqualTo(11L);
            });
        });
    }

    @Test
    void revokedAcceptedCreatorCannotLeaveASeedOrSpendTheFirstOccupant(@TempDir Path reports) throws Exception {
        var gate = new AtomicReference<Path>();
        withGate(reports, gate, (processes, objects) -> {
            var directory = gate.get();
            var before = versions(objects);
            var executor = Executors.newSingleThreadExecutor();
            Files.createFile(directory.resolve("armed"));
            try {
                var result = executor.submit(() -> {
                    try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                        return assertThrows(SQLException.class, () -> sql.execute(ddl("first_value")));
                    }
                });
                var accepted = receipt(directory, "first_value.arrived");
                assertThat(accepted).hasSize(8);
                processes.revokeTenantMembership();
                Files.createFile(directory.resolve("first_value.release"));
                result.get(45, TimeUnit.SECONDS); // actual JDBC exception; exact native refusal is checked below
                assertThat(receipt(directory, "first_value.declined"))
                        .containsExactly(accepted.get(0), accepted.get(7), "PERMISSION_DENIED");
                assertThat(directory.resolve("first_value.committed")).doesNotExist();
                assertThat(versions(objects)).isEqualTo(before);
                Files.delete(directory.resolve("armed"));
                processes.stagePrivilege("GRANT TENANT \"" + ProcessSecurityAuthority.TENANT + "\" TO \""
                        + ProcessSecurityAuthority.USER + "\"");
                long predecessor = processes.coordinatorPid();
                processes.restartStageCoordinatorKeepingWorkers(() -> {});
                assertThat(processes.coordinatorPid()).isNotEqualTo(predecessor);
                assertThat(names(processes)).doesNotContain("docs");
                assertThat(versions(objects)).isEqualTo(before);
                // A fresh ordinary CREATE under the restored membership (never re-use the rejected owner).
                // Its success also excludes a stray old name/UUID/registration that survived restart.
                processes.command(ddl("first_value"), ResultProtocol.GRPC_TLS);
                assertThat(names(processes)).filteredOn("docs"::equals).hasSize(1);
            } finally {
                Files.deleteIfExists(directory.resolve("armed"));
                Files.writeString(directory.resolve("first_value.release"), "");
                executor.shutdownNow();
            }
        });
    }

    private static void withGate(Path reports, AtomicReference<Path> gate, PaimonProcessCatalogs.CatalogScenario scenario)
            throws Exception {
        PaimonProcessCatalogs.withOriginalPartitionCatalog(reports, ddl("first_value"), processes -> {
            try {
                gate.set(processes.enableCoordinatorQualification(PaimonRegistrationFixtureMain.class,
                        PaimonRegistrationFixtureMain.DIRECTORY, "paimon-registration", ProcessMutationFaults.class));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }, scenario);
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

    private static String ddl(String column) {
        return "CREATE TABLE " + NAME + " (id BIGINT, " + column
                + " BIGINT) WITH ('file.format'='parquet','manifest.merge-min-count'='1000')";
    }

    private static List<String> receipt(Path directory, String file) throws Exception {
        var path = directory.resolve(file);
        var start = System.nanoTime();
        while (!Files.isRegularFile(path)) {
            if (System.nanoTime() - start >= Duration.ofSeconds(40).toNanos()) {
                throw new AssertionError("Missing original CREATE boundary: " + file);
            }
            Thread.sleep(10);
        }
        return Files.readAllLines(path);
    }

    private static boolean create(IndependentLocalProcesses processes, CyclicBarrier start, String column)
            throws Exception {
        try (var connection = processes.openJdbc(); var statement = connection.createStatement()) {
            start.await(30, TimeUnit.SECONDS);
            try {
                statement.execute(ddl(column));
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
