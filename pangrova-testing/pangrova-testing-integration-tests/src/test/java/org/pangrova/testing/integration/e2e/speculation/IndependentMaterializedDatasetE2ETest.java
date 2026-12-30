package org.pangrova.testing.integration.e2e.speculation;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.TrainingDatasetReadService;
import org.pangrova.server.coordinator.bootstrap.MaterializedDatasetQualificationMain;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Actual independent Native generation and Flight range reader, with public single-source materializations. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentMaterializedDatasetE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String FIRST = MaterializedDatasetQualificationMain.FIRST;
    private static final String SECOND = MaterializedDatasetQualificationMain.SECOND;

    @Test
    void retainedMaterializedVectorPublishesAndReplaysBoundedNativeOutput() throws Exception {
        try (var storage = IndependentStageStorage.retainedMedia();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            Path directory = processes.enableMaterializedDatasetQualification();
            try {
                processes.configureStageStorage(storage);
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                ManagedDatasetCatalogFixture.declare(processes, storage, "spec_catalog", storage.sourceBucket(), "warehouse");
                processes.startSecondWorker();
                processes.enrollManagedDatasetSource(storage, "spec_catalog");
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

    @Test
    void ordinaryEmptyPublishedVersionReopensItsNativeArrowSchemaWithoutAReadLease() throws Exception {
        String source = "spec_catalog.default.training_schema_source";
        String dataset = "spec_catalog.default.training_schema_dataset";
        var columns = List.of("id", "score");
        try (var storage = IndependentStageStorage.retainedMedia();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                // Real normal startup, with ordinary DDL, Warehouse storage and Worker task ownership.
                processes.configureLocalMaterializedArtifactRoot();
                processes.configureStageStorage(storage);
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                ManagedDatasetCatalogFixture.declare(processes, storage, "spec_catalog", storage.sourceBucket(), "warehouse");
                processes.startSecondWorker();
                processes.enrollManagedDatasetSource(storage, "spec_catalog");
                assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                        processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
                processes.command("CREATE TABLE " + source + " (id BIGINT, score INTEGER)", FLIGHT);
                processes.command("INSERT INTO " + source + " VALUES (10, 7), (20, 9)", FLIGHT);
                long oldSnapshot = snapshot(processes, source);
                processes.command("INSERT INTO " + source + " VALUES (101, 13)", FLIGHT);
                long newSnapshot = snapshot(processes, source);
                assertThat(newSnapshot).isNotEqualTo(oldSnapshot);
                Instant retainedUntil = Instant.now().plus(Duration.ofMinutes(10));
                publishOrdinary(processes, dataset, source, 1, oldSnapshot, retainedUntil);
                publishOrdinary(processes, dataset, source, 2, newSnapshot, retainedUntil);

                var emptyId = new DatasetVersionId("spec_catalog", "default", "training_schema_dataset", 1);
                var nextId = new DatasetVersionId("spec_catalog", "default", "training_schema_dataset", 2);
                try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
                    var datasets = client.trainingDatasets();
                    await("real public ordered Native publications").atMost(MaterializedDatasetQualificationMain.TIMEOUT)
                            .untilAsserted(() -> {
                                assertThat(datasets.versionStatus(emptyId).state()).isEqualTo(DatasetVersionState.PUBLISHED);
                                assertThat(datasets.versionStatus(nextId).state()).isEqualTo(DatasetVersionState.PUBLISHED);
                            });
                    var empty = datasets.versionStatus(emptyId);
                    var nonempty = datasets.versionStatus(nextId);
                    assertThat(empty.columns()).isEqualTo(columns);
                    assertThat(empty.rowCount()).isZero();
                    assertThat(nonempty.rowCount()).isEqualTo(1L);
                    assertThat(empty.schemaSha256()).isEqualTo(nonempty.schemaSha256());
                    assertThat(empty.manifestSha256()).isNotEqualTo(nonempty.manifestSha256());
                    assertThat(empty.sourceVersions()).extracting(DatasetVersionStatus.SourceVersion::snapshot)
                            .containsExactly(Long.toString(oldSnapshot));
                    assertThat(nonempty.sourceVersions()).extracting(DatasetVersionStatus.SourceVersion::snapshot)
                            .containsExactly(Long.toString(newSnapshot));

                    assertThat(processes.datasetEvidence(dataset, emptyId.version(), source, "").reads()).isZero();
                    byte[] ipc = datasets.emptyArrowSchemaStream(empty);
                    assertThat(datasets.emptyArrowSchemaStream(empty)).containsExactly(ipc);
                    emptyNativeWire(processes, empty.jobId(), oldSnapshot, empty.schemaSha256(), ipc);
                    Schema emptySchema = readEmptySchema(ipc, columns);
                    assertThat(processes.datasetEvidence(dataset, emptyId.version(), source, "").reads()).isZero();

                    // The same frozen logical query at the newer retained snapshot has one row.
                    // Use the original public range admission and actual Native Flight return stream.
                    var data = new ByteArrayOutputStream();
                    assertThat(datasets.exportLogicalRangeArrowIpc(new DatasetRangeRequest(nonempty, 0, 1, columns),
                            Channels.newChannel(data), Duration.ofSeconds(60))).isOne();
                    requireNonemptySchemaAndValue(data.toByteArray(), emptySchema);
                }
                processes.query("ALTER TRAINING DATASET " + dataset + " RETIRE VERSION 1", FLIGHT);
                processes.query("ALTER TRAINING DATASET " + dataset + " RETIRE VERSION 2", FLIGHT);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Ordinary Dataset schema diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static Schema readEmptySchema(byte[] ipc, List<String> columns) throws Exception {
        try (var allocator = new RootAllocator(8 * 1024 * 1024);
             var arrow = new ArrowStreamReader(new ByteArrayInputStream(ipc), allocator)) {
            Schema schema = arrow.getVectorSchemaRoot().getSchema();
            assertThat(schema.getFields()).extracting(field -> field.getName()).isEqualTo(columns);
            assertThat(schema.getFields().get(0).getType()).isEqualTo(new ArrowType.Int(64, true));
            assertThat(schema.getFields().get(1).getType()).isEqualTo(new ArrowType.Int(32, true));
            assertThat(arrow.loadNextBatch()).isFalse();
            return schema;
        }
    }

    private static void requireNonemptySchemaAndValue(byte[] ipc, Schema expectedSchema) throws Exception {
        try (var allocator = new RootAllocator(8 * 1024 * 1024);
             var arrow = new ArrowStreamReader(new ByteArrayInputStream(ipc), allocator)) {
            Schema actual = arrow.getVectorSchemaRoot().getSchema();
            assertThat(actual).as("Arrow schema %s, expected %s", actual.toJson(), expectedSchema.toJson())
                    .isEqualTo(expectedSchema);
            assertThat(arrow.loadNextBatch()).isTrue();
            var root = arrow.getVectorSchemaRoot();
            assertThat(root.getRowCount()).isOne();
            assertThat(((Number) root.getVector("id").getObject(0)).longValue()).isEqualTo(101L);
            assertThat(((Number) root.getVector("score").getObject(0)).intValue()).isEqualTo(13);
            assertThat(arrow.loadNextBatch()).isFalse();
        }
    }

    private static void publishOrdinary(IndependentLocalProcesses processes, String dataset, String source,
            long version, long snapshot, Instant retention) throws Exception {
        String definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(source, Long.toString(snapshot)),
                "source_query", "SELECT id, score FROM " + source + " WHERE id >= 100",
                "schema", Map.of("id", "BIGINT", "score", "INTEGER"), "lineage", List.of(source),
                "retention_until_epoch_ms", retention.toEpochMilli(), "read_strategy", "MATERIALIZED"));
        processes.query("CREATE TRAINING DATASET " + dataset + " VERSION " + version + " AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + dataset + " PUBLISH VERSION " + version, FLIGHT);
    }

    static TaskReport nativeReport(ProcessMetaAuthority.NativeCompletion receipt, String job) throws Exception {
        var report = TaskReport.parseFrom(receipt.report());
        assertThat(report.getReportOrigin()).isEqualTo(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE);
        var attempt = report.getAttempt();
        assertThat(attempt.toByteArray()).containsExactly(receipt.attempt());
        assertThat(attempt.getStageId()).isEqualTo(receipt.stage());
        assertThat(attempt.getPartitionId()).isEqualTo(receipt.partition());
        assertThat(attempt.hasWorkerExecutionIdentity()).isTrue();
        assertThat(attempt.getFencingToken()).isPositive();
        assertThat(report.hasArtifactWork()).isTrue();
        // Metadata addresses the original tenant + job; Native signs its derived execution routing ID.
        String execution = new org.pangrova.generation.api.identity.GenerationJobKey(
                ProcessSecurityAuthority.TENANT, job).executionId();
        assertThat(report.getArtifactWork().getJobId()).isEqualTo(execution);
        assertThat(report.getArtifactWork().getFencingToken()).isEqualTo(attempt.getFencingToken());
        return report;
    }

    /** Match all independently completed terminal attempts to the wire identity exposed by the version endpoint. */
    private static void emptyNativeWire(IndependentLocalProcesses processes, String job, long snapshot,
            String logicalSha, byte[] ipc) throws Exception {
        String wireSha = Sha256Digests.sha256Hex(ipc);
        int pages = 0;
        var authority = processes.stageAuthority();
        var reports = authority.meta().generationReports(authority.coordinator(), job);
        for (var receipt : reports) {
            var work = nativeReport(receipt, job).getArtifactWork();
            assertThat(work.getSourceSnapshot()).isEqualTo(Long.toString(snapshot));
            assertThat(HexFormat.of().formatHex(work.getTabularOutputSchemaSha256().toByteArray()))
                    .isEqualTo(logicalSha);
            assertThat(HexFormat.of().formatHex(work.getTabularArrowSchemaIpcSha256().toByteArray()))
                    .isEqualTo(wireSha);
            if (pages++ == 0) {
                assertThat(receipt.partition()).isZero();
                assertThat(work.getTabularArrowSchemaIpc().toByteArray()).containsExactly(ipc);
            } else {
                assertThat(work.getTabularArrowSchemaIpc().isEmpty()).isTrue();
            }
            assertThat(work.getOutputsCount()).isOne();
            assertThat(work.getOutputs(0).getRowCount()).isZero();
        }
        assertThat(pages).isPositive();
    }

    static long snapshot(IndependentLocalProcesses processes, String table) throws Exception {
        try (var c = processes.openJdbc(); var statement = c.createStatement();
                var rows = statement.executeQuery("SELECT snapshot_id FROM " + table + "$refs WHERE name='main'")) {
            assertThat(rows.next()).isTrue();
            long selected = rows.getLong(1);
            assertThat(rows.next()).isFalse();
            assertThat(selected).isPositive();
            return selected;
        }
    }

    record Read(String manifest, List<Long> rows) { }

    static Read consume(IndependentLocalProcesses processes, Path directory, String kind, boolean exhausted)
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
        var drained = JsonMapperFactory.shared().readValue(directory.resolve(kind + ".drained").toFile(),
                MaterializedDatasetQualificationMain.DrainedRead.class);
        assertThat(drained.readId()).isEqualTo(opened.readId());
        assertThat(drained.manifest()).isEqualTo(opened.range().manifestSha256());
        assertThat(drained.strategy()).isEqualTo("MATERIALIZED");
        assertThat(drained.privateVector()).isTrue();
        assertThat(drained.sources()).isNotEmpty().doesNotHaveDuplicates();
        var range = opened.range();
        String dataset = String.join(".", range.catalog(), range.schema(), range.name());
        for (var source : drained.sources()) {
            var evidence = processes.datasetEvidence(dataset, range.version(), source, opened.readId());
            assertThat(evidence.held()).isTrue();
            assertThat(evidence.drained()).isTrue();
        }
        return new Read(opened.range().manifestSha256(), List.copyOf(values));
    }
}
