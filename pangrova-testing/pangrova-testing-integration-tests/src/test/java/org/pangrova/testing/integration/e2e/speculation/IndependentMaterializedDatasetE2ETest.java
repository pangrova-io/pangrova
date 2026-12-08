package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.TrainingDatasetReadService;
import org.pangrova.server.coordinator.bootstrap.MaterializedDatasetQualificationMain;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Actual independent Native generation and Flight range reader; no public materialized-vector API. */
@E2ETest
class IndependentMaterializedDatasetE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String FIRST = MaterializedDatasetQualificationMain.FIRST;
    private static final String SECOND = MaterializedDatasetQualificationMain.SECOND;

    @Test
    void retainedMaterializedVectorPublishesAndReplaysBoundedNativeOutput() throws Exception {
        try (var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            Path directory = processes.enableMaterializedDatasetQualification();
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                processes.startSecondWorker();
                assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                        processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
                processes.command("CREATE TABLE " + FIRST + " (id BIGINT)", FLIGHT);
                processes.command("CREATE TABLE " + SECOND + " (id BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + FIRST + " VALUES (10), (20)", FLIGHT);
                processes.command("INSERT INTO " + SECOND + " VALUES (30), (40)", FLIGHT);
                long firstSnapshot = snapshot(processes, FIRST);
                long secondSnapshot = snapshot(processes, SECOND);
                processes.command("INSERT INTO " + FIRST + " VALUES (99)", FLIGHT);
                processes.command("INSERT INTO " + SECOND + " VALUES (999)", FLIGHT);

                MaterializedDatasetQualificationMain.write(directory.resolve("input.json"),
                        new MaterializedDatasetQualificationMain.Input(processes.authenticatedFixtureActor(),
                                ProcessSecurityAuthority.TENANT, firstSnapshot, secondSnapshot));
                var full = consume(processes, directory, "full", true);
                assertThat(full.rows()).containsExactlyInAnyOrder(10L, 20L, 30L, 40L);
                var range = consume(processes, directory, "range", true);
                assertThat(range.rows()).containsExactlyElementsOf(full.rows().subList(1, 3));
                assertThat(range.manifest()).isEqualTo(full.manifest());
                var closed = consume(processes, directory, "close", false);
                assertThat(closed.manifest()).isEqualTo(full.manifest());
                assertThat(closed.rows()).isEmpty();
                await("all real materialized readers drained").atMost(MaterializedDatasetQualificationMain.TIMEOUT)
                        .until(() -> Files.isRegularFile(directory.resolve("complete")));

                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                assertThat(api.request("GET",
                        "/v1/training-datasets/spec_catalog/default/materialized_qualification/versions/1", null)
                        .statusCode()).isBetween(400, 599);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Materialized Dataset diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static long snapshot(IndependentLocalProcesses processes, String table) throws Exception {
        try (var c = processes.openJdbc(); var statement = c.createStatement();
                var rows = statement.executeQuery("SELECT snapshot_id FROM " + table + "$refs WHERE name='main'")) {
            assertThat(rows.next()).isTrue();
            long selected = rows.getLong(1);
            assertThat(rows.next()).isFalse();
            assertThat(selected).isPositive();
            return selected;
        }
    }

    private record Read(String manifest, List<Long> rows) { }

    private static Read consume(IndependentLocalProcesses processes, Path directory, String kind, boolean exhausted)
            throws Exception {
        Path receipt = directory.resolve(kind + ".json");
        await("real Native materialized read " + kind).atMost(MaterializedDatasetQualificationMain.TIMEOUT)
                .until(() -> Files.isRegularFile(receipt));
        var opened = JsonMapperFactory.shared().readValue(receipt.toFile(),
                TrainingDatasetReadService.OpenedRange.class);
        assertThat(opened.resultEndpoint().protocol()).isEqualTo(FLIGHT.value());
        var values = new ArrayList<Long>();
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
                var stream = client.openResult(opened.resultEndpoint(), opened.expiresAtEpochMs())) {
            assertThat(stream.columns()).extracting(column -> column.name()).containsExactly("id");
            if (exhausted) {
                while (stream.next()) values.add(((Number) stream.value(0)).longValue());
            }
        }
        Files.createFile(directory.resolve(kind + ".consumed"));
        await("real Worker materialized drain " + kind).atMost(MaterializedDatasetQualificationMain.TIMEOUT)
                .until(() -> Files.isRegularFile(directory.resolve(kind + ".drained")));
        try (var c = processes.metadataDataSource().getConnection(); var query = c.prepareStatement("""
                SELECT state,read_purpose,manifest_sha256 FROM training_dataset_read_leases WHERE read_id=?
                """)) {
            query.setString(1, opened.readId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("DRAINED");
                assertThat(rows.getString(2)).isEqualTo("MATERIALIZED_QUALIFICATION");
                assertThat(rows.getString(3)).isEqualTo(opened.range().manifestSha256());
                assertThat(rows.next()).isFalse();
            }
        }
        return new Read(opened.range().manifestSha256(), List.copyOf(values));
    }
}
