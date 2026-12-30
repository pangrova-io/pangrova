package org.pangrova.testing.integration.e2e.connector;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;
import org.pangrova.connector.iceberg.read.IcebergDataFileReader;
import org.pangrova.connector.iceberg.write.IcebergCompactionDataStage;
import org.pangrova.connector.iceberg.write.IcebergCompactionGroupPlanner;
import org.pangrova.connector.iceberg.write.IcebergCompactionMaintenance;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.integration.catalog.IcebergRetainedSortedCompactionFixture;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.worker.maintenance.WorkerCompactionTaskBackend;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/** Real packaged JNI/Velox Worker and official Iceberg SDK under one ordinary exact local fixture. */
@Tag("native-required")
@Tag("native-runtime-owner")
@ResourceLock(ActualNativeTaskFixture.RUNTIME_LOCK)
class NativeIcebergSortedCompactionIntegrationTest {
    private static final long MIB = 1024L * 1024;
    private static final int ROWS = 384;
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "label", Types.StringType.get()),
            Types.NestedField.optional(3, "uuid_key", Types.UUIDType.get()),
            Types.NestedField.optional(4, "nested", Types.StructType.of(
                    Types.NestedField.required(5, "event_id", Types.LongType.get()),
                    Types.NestedField.optional(6, "label", Types.StringType.get()))),
            Types.NestedField.optional(7, "observations", Types.ListType.ofOptional(8, Types.LongType.get())),
            Types.NestedField.optional(9, "attributes",
                    Types.MapType.ofOptional(10, 11, Types.StringType.get(), Types.IntegerType.get())));
    private static final CompactionWorkerResources.NativeSortBudget NATIVE =
            new CompactionWorkerResources.NativeSortBudget(4 * MIB, 32 * MIB, 0, 64 * MIB, 1);

    @TempDir Path root;

    @Test
    void retainedS3StageUsesItsOriginalNativeOwnerAndSealsJoinedReceipts() throws Exception {
        IcebergRetainedSortedCompactionFixture.verify(root,
                NativeIcebergSortedCompactionIntegrationTest::seed, this::verifyNativeStage);
    }

    @Test
    void originalWorkerStageSortsRealSdkRowsThenJoinsBeforeReturningItsReceipt() throws Exception {
        var warehouse = Files.createDirectory(root.resolve("warehouse"));
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            verifyNativeStage(seed(catalog));
        }
    }

    private static Table seed(org.apache.iceberg.catalog.Catalog catalog) throws Exception {
        ((org.apache.iceberg.catalog.SupportsNamespaces) catalog).createNamespace(Namespace.of("native_iceberg_sort"));
        var table = catalog.createTable(TableIdentifier.of("native_iceberg_sort", "rows"), SCHEMA,
                PartitionSpec.unpartitioned(), Map.of("format-version", "2",
                        TableProperties.DEFAULT_FILE_FORMAT, "parquet"));
        table.replaceSortOrder().asc(Expressions.truncate("label", 1), NullOrder.NULLS_FIRST)
                .desc("uuid_key", NullOrder.NULLS_LAST).commit();
        append(table, 0, ROWS / 2);
        append(table, ROWS / 2, ROWS);
        return table;
    }

    private void verifyNativeStage(Table table) throws Exception {
        var scratch = Files.createDirectory(root.resolve("plan-scratch"));
        var spill = Files.createDirectory(root.resolve("native-spill"));
        long snapshot = table.currentSnapshot().snapshotId();
        var owner = IcebergCompactionMaintenance.forSortedWorker(() -> table,
                new IcebergCompactionDataStage.Limits(2, 4 * MIB, 2, 4 * MIB, 2 * MIB),
                new IcebergCompactionGroupPlanner.Window(2, 2, 64 * 1024, 128 * 1024, scratch), () -> {});
        var work = work(table, owner);
        var physicalClosed = new AtomicBoolean();
        try (var fixture = new ActualNativeTaskFixture()) {
            var request = fixture.bindWorker(request(work));
            long beforeNode = fixture.nodePool().getUsedBytes();
            long beforeShared = fixture.arbitrator().getUsedMemory();
            var provider = localOwner(owner, request, work, physicalClosed, NATIVE);
            try (var backend = new WorkerCompactionTaskBackend(List.of(provider), 1, 1, () -> {},
                    fixture::arbitrator, fixture::nodePool, spill::toString)) {
                assertThat(backend.supportsRequest(request)).isTrue();
                long handle = backend.create(request);
                backend.start(handle);
                assertThat(backend.awaitFinished(handle, 60_000)).isTrue();
                assertThat(physicalClosed).isTrue();
                var report = TaskReport.parseFrom(backend.getTaskStatus(handle));
                var receipt = CompactionStageCodec.requireStageReport(request, report);
                assertThat(receipt.identity()).isEqualTo(work.attempt().identity());
                requireSdkOutput(table, receipt, snapshot);
                var drain = CanonicalExecutionDrainReports.decode(backend.release(handle).orElseThrow(),
                        request.getAttempt());
                assertThat(drain.getExecutionDrainState())
                        .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
                assertThat(backend.release(handle)).isEmpty();
            }
            assertThat(fixture.nodePool().getUsedBytes()).isEqualTo(beforeNode);
            assertThat(fixture.arbitrator().getUsedMemory()).isEqualTo(beforeShared);
        }
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
    }

    @Test
    void actualNativeSpillPreservesAllOfficialIcebergRowsAndJoins() throws Exception {
        verifyLargeNativeSort(384 * MIB, true, 1);
    }

    @Test
    void originalFiniteSpillLimitKeepsTheAcceptedSnapshotWhenSortingCannotFinish() throws Exception {
        verifyLargeNativeSort(1 * MIB, false, 1);
    }

    @Test
    void independentOriginalNativeStagesSpillConcurrentlyWithinOneWorker() throws Exception {
        verifyLargeNativeSort(384 * MIB, true, 2);
    }

    // 98,304 rows * 1024 bytes = 96 MiB plain payload alone, independently
    // generated in the SDK. Neither memory pressure nor spill counters are mocked.
    private void verifyLargeNativeSort(long spillBytes, boolean succeeds, int stages) throws Exception {
        final int rows = 98_304;
        final long inputBytes = 256 * MIB;
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.required(2, "group_id", Types.IntegerType.get()),
                Types.NestedField.required(3, "payload", Types.StringType.get()));
        var budget = new CompactionWorkerResources.NativeSortBudget(16 * MIB, 64 * MIB, 0, spillBytes, 1);
        var warehouse = Files.createDirectory(root.resolve("warehouse"));
        var scratch = Files.createDirectory(root.resolve("plan-scratch"));
        var spill = Files.createDirectory(root.resolve("native-spill"));
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("native_iceberg_sort"));
            var table = catalog.createTable(TableIdentifier.of("native_iceberg_sort", "rows"), schema,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2",
                            TableProperties.DEFAULT_FILE_FORMAT, "parquet"));
            table.replaceSortOrder().asc("group_id").desc("id").commit();
            appendLarge(table, 0, rows / 2);
            appendLarge(table, rows / 2, rows);
            long snapshot = table.currentSnapshot().snapshotId();
            assertThat((long) rows * 1024).isGreaterThan(budget.veloxMemoryBytes());
            try (var fixture = new ActualNativeTaskFixture()) {
                long beforeNode = fixture.nodePool().getUsedBytes();
                long beforeShared = fixture.arbitrator().getUsedMemory();
                var ready = new java.util.concurrent.CountDownLatch(stages);
                Runnable beginSort = () -> {
                    ready.countDown();
                    try {
                        assertThat(ready.await(30, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(interrupted);
                    }
                    assertThat(fixture.nodePool().getUsedBytes())
                            .isGreaterThanOrEqualTo(beforeNode + stages * budget.hostArrowBytes());
                };
                var requests = new ArrayList<TaskRequest>();
                var providers = new ArrayList<CompactionWorkerResources>();
                var closed = new ArrayList<AtomicBoolean>();
                for (int i = 0; i < stages; i++) {
                    var stageScratch = Files.createDirectory(scratch.resolve("stage-" + i));
                    var owner = IcebergCompactionMaintenance.forSortedWorker(() -> table,
                            new IcebergCompactionDataStage.Limits(2, inputBytes, 2, inputBytes, 128 * MIB),
                            new IcebergCompactionGroupPlanner.Window(2, 2, 64 * 1024, 128 * 1024, stageScratch),
                            () -> {});
                    var work = work(table, owner, new CompactionPlan.Budget(1, 64 * 1024, 2,
                            inputBytes, inputBytes, 2, inputBytes));
                    var request = fixture.bindWorker(request(work, budget, inputBytes));
                    var physicalClosed = new AtomicBoolean();
                    requests.add(request);
                    closed.add(physicalClosed);
                    providers.add(localOwner(owner, request, work, physicalClosed, budget, beginSort));
                }
                assertThat(requests.stream().map(request -> request.getAttempt().getTaskId()).distinct().count())
                        .isEqualTo(stages);
                try (var backend = new WorkerCompactionTaskBackend(providers, stages, stages, () -> {},
                        fixture::arbitrator, fixture::nodePool, spill::toString)) {
                    var handles = new ArrayList<Long>();
                    for (var request : requests) {
                        assertThat(backend.supportsRequest(request)).isTrue();
                        long handle = backend.create(request);
                        handles.add(handle);
                        backend.start(handle);
                    }
                    for (int i = 0; i < stages; i++) {
                        long handle = handles.get(i);
                        assertThat(backend.awaitFinished(handle, 180_000)).isTrue();
                        assertThat(closed.get(i)).isTrue();
                        var report = TaskReport.parseFrom(backend.getTaskStatus(handle));
                        if (succeeds) {
                            verifyLargeResult(table, rows, budget, backend, handle, requests.get(i), report);
                        } else {
                            assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FAILED);
                            assertThat(report.hasCompactionStageReceipt()).isFalse();
                        }
                        assertThat(backend.release(handle)).isPresent();
                        assertThat(backend.release(handle)).isEmpty();
                    }
                }
                assertThat(fixture.nodePool().getUsedBytes()).isEqualTo(beforeNode);
                assertThat(fixture.arbitrator().getUsedMemory()).isEqualTo(beforeShared);
            }
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
        }
    }

    private static void verifyLargeResult(Table table, int rows,
            CompactionWorkerResources.NativeSortBudget budget, WorkerCompactionTaskBackend backend,
            long handle, TaskRequest request, TaskReport report) throws IOException {
        var receipt = CompactionStageCodec.requireStageReport(request, report);
        var metrics = NativeTaskStats.parseFrom(backend.getTaskStats(handle));
        assertThat(metrics.getSpillBytes()).isPositive().isLessThanOrEqualTo(budget.veloxSpillBytes());
        assertThat(metrics.getPeakMemoryBytes()).isPositive().isLessThanOrEqualTo(budget.veloxMemoryBytes());
        assertThat(metrics.getOperatorStatsList()).anySatisfy(op -> {
            assertThat(op.getOperatorType()).isEqualTo("OrderBy");
            assertThat(op.getInputRows()).isEqualTo(rows);
            assertThat(op.getOutputRows()).isEqualTo(rows);
            assertThat(op.getSpillBytes()).isPositive();
        });
        requireLargeOutput(table, receipt, rows);
    }

    private static void appendLarge(Table table, int start, int end) throws IOException {
        var writer = Parquet.writeData(table.io().newOutputFile(table.location() + "/data/input-" + start + ".parquet"))
                .forTable(table).withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            for (int id = start; id < end; id++) {
                var row = GenericRecord.create(table.schema());
                row.setField("id", (long) id);
                row.setField("group_id", id % 47);
                row.setField("payload", largePayload(id));
                writer.write(row);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static String largePayload(long id) {
        var random = new java.util.Random(id ^ 0x2d83d641L);
        byte[] bytes = new byte[768];
        random.nextBytes(bytes);
        return java.util.Base64.getEncoder().encodeToString(bytes);
    }

    private static void requireLargeOutput(Table table, CompactionStage.Receipt receipt, int rows) throws IOException {
        var expected = java.util.stream.IntStream.range(0, rows).boxed()
                .sorted(Comparator.<Integer>comparingInt(id -> id % 47).thenComparing(Comparator.reverseOrder()))
                .iterator();
        for (String line : receipt.receiptReference().lines().toList()) {
            var file = (DataFile) JsonUtil.parse(line, value -> ContentFileParser.fromJson(value, table.spec()));
            assertThat(file.format()).isEqualTo(FileFormat.PARQUET);
            assertThat(file.sortOrderId()).isEqualTo(table.sortOrder().orderId());
            try (var observed = IcebergDataFileReader.openProjected(table.io().newInputFile(file.location()),
                    file.format(), table.schema(), 0, file.fileSizeInBytes())) {
                for (var row : observed) {
                    assertThat(expected.hasNext()).isTrue();
                    int id = expected.next();
                    assertThat(row.getField("id")).isEqualTo((long) id);
                    assertThat(row.getField("group_id")).isEqualTo(id % 47);
                    assertThat(row.getField("payload")).isEqualTo(largePayload(id));
                }
            }
        }
        assertThat(expected.hasNext()).isFalse();
    }

    @Test
    void exactSortedMetadataOpensWithoutStartingOrPublishingThePhysicalStage() throws Exception {
        var warehouse = Files.createDirectory(root.resolve("warehouse"));
        var scratch = Files.createDirectory(root.resolve("plan-scratch"));
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("native_iceberg_sort"));
            var table = catalog.createTable(TableIdentifier.of("native_iceberg_sort", "rows"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            table.replaceSortOrder().asc(Expressions.truncate("label", 1), NullOrder.NULLS_FIRST)
                    .desc("uuid_key", NullOrder.NULLS_LAST).commit();
            append(table, 0, 3);
            append(table, 3, 6);
            long snapshot = table.currentSnapshot().snapshotId();
            var owner = IcebergCompactionMaintenance.forSortedWorker(() -> table,
                    new IcebergCompactionDataStage.Limits(2, 4 * MIB, 2, 4 * MIB, 2 * MIB),
                    new IcebergCompactionGroupPlanner.Window(2, 2, 64 * 1024, 128 * 1024, scratch), () -> {});
            var work = work(table, owner);
            try (var stage = owner.openSortedStage(request(work), work, () -> {})) {
                assertThat(stage).isNotNull();
                stage.cancel();
                stage.cancel();
                assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
            }
            var data = new org.apache.hadoop.fs.Path(table.location() + "/data").toUri();
            try (var files = Files.list(Path.of(data.getPath()))) {
                assertThat(files.filter(path -> path.getFileName().toString().endsWith(".parquet")).count())
                        .isEqualTo(2);
            }
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
        }
    }

    private static CompactionWorkerResources localOwner(IcebergCompactionMaintenance owner, TaskRequest original,
            CompactionStageCodec.Work work, AtomicBoolean closed,
            CompactionWorkerResources.NativeSortBudget nativeBudget) {
        return localOwner(owner, original, work, closed, nativeBudget, () -> {});
    }

    private static CompactionWorkerResources localOwner(IcebergCompactionMaintenance owner, TaskRequest original,
            CompactionStageCodec.Work work, AtomicBoolean closed,
            CompactionWorkerResources.NativeSortBudget nativeBudget, Runnable beforeSort) {
        // Test-only one-table provider. The production catalog deployment and publication gates remain unchanged.
        return new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest request, CompactionStageCodec.Work selected) {
                return original.equals(request) && work.equals(selected);
            }

            @Override public Lease open(TaskRequest request, CompactionStageCodec.Work selected) {
                assertThat(supports(request, selected)).isTrue();
                var stage = owner.openSortedStage(request, selected, () -> {});
                return new Lease() {
                    @Override public void requireActive() { assertThat(closed).isFalse(); }
                    @Override public Optional<NativeSortBudget> nativeSortBudget() { return Optional.of(nativeBudget); }
                    @Override public void cancel() { stage.cancel(); }
                    @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable active) {
                        throw new IllegalStateException("This test must use the actual Native sorting stage");
                    }
                    @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable active,
                            NativeSortResources resources) {
                        assertThat(attempt).isEqualTo(work.attempt());
                        beforeSort.run();
                        return stage.execute(resources, active);
                    }
                    @Override public void close() {
                        stage.close();
                        closed.set(true);
                    }
                };
            }
        };
    }

    private static CompactionStageCodec.Work work(Table table, IcebergCompactionMaintenance owner) {
        return work(table, owner, new CompactionPlan.Budget(1, 64 * 1024, 2, 4 * MIB, 4 * MIB, 2, 4 * MIB));
    }

    private static CompactionStageCodec.Work work(Table table, IcebergCompactionMaintenance owner,
            CompactionPlan.Budget budget) {
        var metadata = ((HasTableOperations) table).operations().current();
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                IcebergTableIdentity.currentVersion(metadata).token());
        var plan = owner.plan(run, IcebergTableIdentity.of(metadata),
                budget, () -> {});
        var page = owner.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {});
        assertThat(page.groups()).hasSize(1);
        assertThat(page.next()).isEmpty();
        return new CompactionStageCodec.Work(CatalogExecutionBinding.newBuilder()
                .setCatalogName("local_fixture").setConnectorProvider("iceberg")
                .setCatalogIncarnationId(UUID.randomUUID().toString()).setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[] {1})).build(),
                "native_iceberg_sort", "rows", 0,
                new CompactionStage.Attempt(plan, page.groups().get(0), UUID.randomUUID()));
    }

    private static TaskRequest request(CompactionStageCodec.Work work) {
        return request(work, NATIVE, 4 * MIB);
    }

    private static TaskRequest request(CompactionStageCodec.Work work,
            CompactionWorkerResources.NativeSortBudget nativeBudget, long ioBytes) {
        var attempt = TaskAttemptId.newBuilder()
                .setQueryOrJobId(work.attempt().plan().run().runId().toString())
                .setTaskId(UUID.randomUUID().toString()).setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("leader")
                        .setOwnerIncarnation("incarnation").setFencingToken(1))
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId(UUID.randomUUID().toString())
                        .setIncarnationId(UUID.randomUUID().toString()));
        return TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_COMPACT_STAGE)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor"))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("native-sort-grant").setCpuSlots(1)
                        .setCompactionNativeSort(nativeBudget.toWire())
                        .setNativeMemoryBytes(nativeBudget.hostArrowBytes() + nativeBudget.veloxMemoryBytes())
                        .setSpillBytes(nativeBudget.veloxSpillBytes())
                        .setJvmHeapBytes(4 * MIB).setObjectStoreReadBytes(ioBytes).setObjectStoreWriteBytes(ioBytes))
                .setDeadlineEpochMs(Instant.now().plusSeconds(240).toEpochMilli())
                .setCompactionStage(CompactionStageCodec.encode(work)).build();
    }

    private static void requireSdkOutput(Table table, CompactionStage.Receipt receipt, long snapshot) throws IOException {
        List<Long> observed = new ArrayList<>();
        for (String line : receipt.receiptReference().lines().toList()) {
            var file = (DataFile) JsonUtil.parse(line, value -> ContentFileParser.fromJson(value, table.spec()));
            assertThat(file.format()).isEqualTo(FileFormat.PARQUET);
            assertThat(file.sortOrderId()).isEqualTo(table.sortOrder().orderId());
            try (var rows = IcebergDataFileReader.openProjected(table.io().newInputFile(file.location()),
                    file.format(), table.schema(), 0, file.fileSizeInBytes())) {
                rows.forEach(row -> {
                    long id = (Long) row.getField("id");
                    int ordinal = Math.toIntExact(id - 9_007_199_254_740_993L);
                    assertThat(row.getField("label")).isEqualTo(label(ordinal));
                    assertThat(row.getField("uuid_key")).isEqualTo(uuid(ordinal));
                    assertThat(row.getField("nested")).isEqualTo(nested(table.schema(), ordinal));
                    assertThat(row.getField("observations")).isEqualTo(observations(ordinal));
                    assertThat(row.getField("attributes")).isEqualTo(attributes(ordinal));
                    observed.add(id);
                });
            }
        }
        // Independent simple oracle: null/'a'/Chinese prefix, descending
        // signed UUID halves with NULLS LAST, then original physical
        // ordinal (two canonically named source files, repeated UUID keys).
        var cmp = Comparator.<Integer>comparingInt(i -> i % 3)
                .thenComparing(NativeIcebergSortedCompactionIntegrationTest::uuid,
                        Comparator.nullsLast(Comparator.reverseOrder()))
                .thenComparing(Comparator.naturalOrder());
        var expected = java.util.stream.IntStream.range(0, ROWS).boxed().sorted(cmp)
                .map(i -> 9_007_199_254_740_993L + i).toList();
        assertThat(observed).containsExactlyElementsOf(expected);
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
    }

    private static void append(Table table, int start, int end) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/input-" + start + ".parquet");
        var writer = Parquet.writeData(output).forTable(table).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            for (int i = start; i < end; i++) {
                var row = GenericRecord.create(table.schema());
                row.setField("id", 9_007_199_254_740_993L + i);
                row.setField("label", label(i));
                row.setField("uuid_key", uuid(i));
                row.setField("nested", nested(table.schema(), i));
                row.setField("observations", observations(i));
                row.setField("attributes", attributes(i));
                writer.write(row);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static List<Long> observations(int ordinal) {
        if (ordinal % 5 == 0) return null;
        if (ordinal % 7 == 0) return List.of();
        return Arrays.asList(9_007_199_254_740_993L + ordinal, null, -1L);
    }

    private static Map<String, Integer> attributes(int ordinal) {
        if (ordinal % 5 == 0) return null;
        var result = new LinkedHashMap<String, Integer>();
        if (ordinal % 7 != 0) {
            result.put("山😀", ordinal);
            result.put("空", null);
        }
        return result;
    }

    private static GenericRecord nested(Schema schema, int ordinal) {
        if (ordinal % 5 == 0) return null;
        var row = GenericRecord.create(schema.findType("nested").asStructType());
        row.setField("event_id", 9_007_199_254_740_993L + ordinal);
        row.setField("label", label(ordinal));
        return row;
    }

    private static UUID uuid(int ordinal) {
        if (ordinal % 7 == 0) return null;
        long[] halves = {Long.MIN_VALUE, -1L, 0L, Long.MAX_VALUE};
        return new UUID(halves[ordinal % 4], halves[(ordinal / 4) % 4]);
    }

    private static String label(int ordinal) {
        return switch (ordinal % 3) {
            case 0 -> null;
            case 1 -> "a" + ordinal;
            default -> "山" + ordinal;
        };
    }
}
