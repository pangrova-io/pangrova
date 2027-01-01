package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** The original public query, not a later as-of query, keeps its real empty cut across first publication. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentPaimonHeldEmptyE2ETest {
    @Test
    void originalAuthorizedQueryRemainsEmptyWhenTheFirstWorkerPublishes(@TempDir Path reports) throws Exception {
        String sql = "CREATE TABLE lake.db.docs (id BIGINT) WITH ('file.format'='parquet','manifest.merge-min-count'='1000')";
        var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
        try (var minio = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            processes.allowCatalog("lake", "db");
            processes.provisionPaimonFirstRead(PaimonQualificationCatalog.minio("lake", "warehouse", endpoint), sql);
            processes.enableOrdinaryWriteReceipts();
            var gate = processes.enableCoordinatorQualification(PaimonOriginalReadFixtureMain.class,
                    PaimonOriginalReadFixtureMain.DIRECTORY_PROPERTY, "paimon-original-read", ProcessMutationFaults.class);
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.verifyProvisionedPaimon();
                var report = IndependentPaimonCompactionE2ETest.unqualifiedCreate(processes, reports, "lake");
                processes.enrollPaimonCompaction("lake", report);
                processes.command(sql, ResultProtocol.GRPC_TLS);
                var host = processes.paimon("lake");
                var original = host.initial(key).orElseThrow();
                long pid = processes.coordinatorPid();
                Files.createFile(gate.resolve("armed"));
                var executor = Executors.newSingleThreadExecutor();
                try {
                    var old = executor.submit(() -> rows(processes));
                    await("original Paimon SQL query at the following raw authorization check")
                            .pollDelay(Duration.ZERO).atMost(Duration.ofSeconds(40))
                            .until(() -> old.isDone() || Files.isRegularFile(gate.resolve("held")));
                    if (old.isDone()) {
                        throw new AssertionError("Original query returned before the hold: " + old.get());
                    }
                    var observed = Files.readAllLines(gate.resolve("observed"));
                    assertThat(observed).hasSize(4);
                    assertThat(observed.get(0)).isEqualTo(Long.toString(pid));
                    assertThat(Long.parseLong(observed.get(1))).isPositive();
                    assertThat(observed.get(2)).isEqualTo(original.root().tableUuid().toString().replace("-", ""));
                    assertThat(observed.get(3)).isEqualTo(original.seed().sha256());
                    assertThat(Files.readAllLines(gate.resolve("held"))).containsExactly(Long.toString(pid));
                    // This independent writer waits for the real Worker and original Meta publication.
                    processes.command("INSERT INTO lake.db.docs VALUES (7),(9)", ResultProtocol.GRPC_TLS);
                    var published = host.select(key, OptionalLong.empty()).orElseThrow().publication();
                    assertThat(published.snapshot()).isOne();
                    assertThat(published.root()).isEqualTo(original.root());
                    assertThat(host.rows(published).stream().map(row -> row.getLong("id")).sorted().toList())
                            .containsExactly(7L, 9L);
                    Files.delete(gate.resolve("armed"));
                    assertThat(old.get(30, TimeUnit.SECONDS)).isEmpty();
                    assertThat(processes.coordinatorPid()).isEqualTo(pid);
                    assertThat(rows(processes)).containsExactly(7L, 9L);
                } finally {
                    Files.deleteIfExists(gate.resolve("armed"));
                    executor.shutdownNow();
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Held-empty process diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static List<Long> rows(IndependentLocalProcesses processes) throws Exception {
        var ids = new ArrayList<Long>();
        try (var connection = processes.openJdbc(); var query = connection.createStatement();
                var rows = query.executeQuery("SELECT id FROM lake.db.docs")) {
            while (rows.next()) ids.add(rows.getLong(1));
        }
        return ids.stream().sorted().toList();
    }
}
