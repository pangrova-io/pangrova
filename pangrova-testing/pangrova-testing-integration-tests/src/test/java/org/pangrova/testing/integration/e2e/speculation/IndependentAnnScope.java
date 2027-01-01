package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.testing.integration.e2e.index.NativeIndexE2ETestBase.IssuedTask;
import org.pangrova.testing.integration.e2e.index.NativeIndexE2ETestBase.QueryEvidence;
import org.pangrova.testing.integration.e2e.index.VectorIndexChecks;
import org.pangrova.types.value.TypedRow;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Isolated JDBC queries, the issued Worker requests and the matching Native terminal receipts. */
public final class IndependentAnnScope {
    @FunctionalInterface
    public interface Scenario {
        void verify(IndependentAnnScope scope) throws Exception;
    }

    private final IndependentStageStorage storage;
    private final IndependentLocalProcesses processes;
    private final ProcessWorkerHttpRelay proxy;
    private final Path cache;
    private final VectorIndexChecks checks;

    private IndependentAnnScope(IndependentStageStorage storage, IndependentLocalProcesses processes,
            ProcessWorkerHttpRelay proxy) {
        this.storage = storage;
        this.processes = processes;
        this.proxy = proxy;
        cache = processes.warehouse().resolveSibling("local-worker-1-artifact-cache");
        checks = new VectorIndexChecks((fqn,index)->{var reader=processes.stageAuthority();return reader.meta().nativeIndex(reader.coordinator(),fqn,index);}, ProcessSecurityAuthority.TENANT, cache, true);
    }

    public static void run(Scenario scenario) throws Exception {
        run(scenario, false);
    }

    /** Enables periodic maintenance before the first Coordinator process starts. */
    public static void run(Scenario scenario, boolean refresh) throws Exception {
        var target = new AtomicReference<URI>();
        try (var storage = IndependentStageStorage.nativeIndex();
                var proxy = new ProcessWorkerHttpRelay(() -> Objects.requireNonNull(target.get()));
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                processes.reports().mapWorkerHttpPorts(actual -> {
                    target.set(URI.create("http://" + actual.httpHost() + ":" + actual.httpPort()));
                    return proxy.port();
                });
                processes.allowCatalog("index_store", "default");
                processes.configureNativeIndex(storage, refresh);
                processes.startCoordinatorAndFirstWorker();
                NativeIndexFixture.createSourceCatalog(processes, storage);
                scenario.verify(new IndependentAnnScope(storage, processes, proxy));
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                assertThat(proxy.forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("ANN diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    public VectorIndexChecks enroll() throws Exception {
        processes.enrollNativeIndex(NativeIndexFixture.qualify(storage, processes));
        return checks;
    }

    public Set<Path> cachedFiles() throws java.io.IOException {
        if (Files.notExists(cache)) return Set.of();
        try (var paths = Files.walk(cache)) {
            return paths.filter(Files::isRegularFile).collect(Collectors.toUnmodifiableSet());
        }
    }

    /** Compare already-materialized companions with the exact original physical data file. */
    public void assertPhysicalVectorRows(VectorIndexChecks.PublishedIndex index) throws java.io.IOException {
        var raw = index.outputs().stream().filter(output -> output.objectRole().equals("RAW_VECTORS"))
                .collect(Collectors.toMap(org.pangrova.generation.api.output.GenerationOutput::sourceObjectId, output -> output));
        var locators = index.outputs().stream().filter(output -> output.objectRole().equals("ROW_LOCATORS"))
                .collect(Collectors.toMap(org.pangrova.generation.api.output.GenerationOutput::sourceObjectId, output -> output));
        assertThat(raw.keySet()).isEqualTo(index.splits().keySet()).isEqualTo(locators.keySet());
        for (var source : index.splits().entrySet()) {
            var split = org.pangrova.protocol.v2.DataSplit.parseFrom(source.getValue().canonicalSplitBytes());
            assertThat(split.getDataObjectId()).isEqualTo(source.getKey());
            assertThat(split.getSourceSnapshot()).isEqualTo(index.manifest().sourceSnapshot());
            assertThat(split.hasExactSourceRevision()).isTrue();
            assertThat(split.getFileDetail().hasIceberg()).isTrue();
            assertThat(split.getFileDetail().getIceberg().getDeleteFilesCount()).isZero();
            var revision = org.pangrova.protocol.storage.ObjectRevisionCodec.decode(split.getExactSourceRevision());
            assertThat(revision.provider()).isEqualTo(org.pangrova.common.enums.StorageType.S3);
            // Only this fixture's known original data objects, never a current provider HEAD.
            assertThat(URI.create(split.getOpaqueLocation()).getHost()).isEqualTo(storage.managedBucket());
            assertThat(revision.objectKey()).startsWith("native-index-source/");
            assertThat(revision.matchesLocation(split.getOpaqueLocation(), split.getLength())).isTrue();
            assertThat(split.getStartOffset()).isZero();
            assertThat(revision.sizeBytes()).isPositive().isLessThanOrEqualTo(64L << 20);
            var vectors = raw.get(source.getKey());
            var positions = locators.get(source.getKey());
            assertThat(vectors.rowCount()).isEqualTo(positions.rowCount());
            var physical = storage.objects().getObjectAsBytes(request -> request.bucket(storage.managedBucket())
                    .key(revision.objectKey()).versionId(revision.versionId()));
            assertThat(physical.response().versionId()).isEqualTo(revision.versionId());
            var bytes = physical.asByteArray();
            assertThat((long) bytes.length).isEqualTo(revision.sizeBytes());
            Path parquet = Files.createTempFile("ann-original-", ".parquet");
            try {
                Files.write(parquet, bytes);
                OriginalAnnPhysicalRows.verify(parquet, checks.cachedObject(vectors), checks.cachedObject(positions),
                        vectors.rowCount());
            } finally {
                Files.delete(parquet);
            }
        }
    }

    public void execute(String statement) throws SQLException {
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute(statement);
        }
    }

    public QueryEvidence executeObserved(String statement) throws Exception {
        long start = System.nanoTime();
        List<TypedRow> rows = new ArrayList<>();
        OriginalIndexQueryEvidence originalQuery;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                var result = sql.executeQuery(statement)) {
            originalQuery = new OriginalIndexQueryEvidence(start, sql.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class)
                    .lastAcceptedSubmission().orElseThrow());
            var columns = result.getMetaData();
            while (result.next()) {
                var row = TypedRow.builder();
                for (int i = 1; i <= columns.getColumnCount(); i++) {
                    String name = columns.getColumnLabel(i).toLowerCase(Locale.ROOT);
                    row.putRaw(name, name.equals("embedding") ? coordinates(result, i) : result.getObject(i));
                }
                rows.add(row.build());
            }
        }
        List<TaskRequest> requests = new ArrayList<>();
        for (var transfer : proxy.transfers()) {
            if (transfer.receivedNanos() >= start && transfer.isTaskSubmission()) {
                var original=transfer.submittedTask();
                var request=original.taskRequest();
                if (!originalQuery.includes(transfer.receivedNanos(), request.getAttempt())) continue;
                if(org.pangrova.protocol.catalog.NativeAnnTaskEvidence.candidate(request)){
                    // The actual Coordinator→Worker bytes must carry the physical ANN approval,
                    // never a plain COUNT, scalar, model, or generated-value grant.
                    assertThat(original.taskApproval().startsWith(org.pangrova.protocol.rest.task.SubmitTaskRequest.NATIVE_ANN_PREFIX)).isTrue();
                    assertThat(org.pangrova.protocol.catalog.NativeAnnTaskEvidence.require(request,original.taskApproval()))
                            .isEqualTo(org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(request));
                }
                requests.add(request);
            }
        }
        assertThat(requests).as("observed actual Worker submissions").isNotEmpty();
        assertThat(requests).extracting(r -> r.getAttempt().getQueryOrJobId()).containsOnly(originalQuery.submission().queryId());
        List<IssuedTask> issued = new ArrayList<>();
        for (var request : requests) {
            var report = await("matching terminal Native report").atMost(Duration.ofSeconds(10)).until(() ->
                    terminalReport(request), Objects::nonNull);
            assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
            assertThat(report.getReportOrigin()).isEqualTo(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE);
            assertThat(report.getExecutionDrainState())
                    .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED);
            assertThat(report.hasNativeTaskStats()).isTrue();
            assertThat(report.getAttempt()).isEqualTo(request.getAttempt());
            issued.add(new IssuedTask(request, report));
        }
        return new QueryEvidence(List.copyOf(rows), List.copyOf(issued));
    }

    private TaskReport terminalReport(TaskRequest request) {
        return processes.reports().deliveries().stream()
                .map(delivery -> delivery.report().canonicalStatus()).filter(Objects::nonNull)
                .filter(report -> report.getAttempt().equals(request.getAttempt()))
                .filter(report -> report.getExecutionDrainState()
                        == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .findFirst().orElse(null);
    }

    private static float[] coordinates(ResultSet result, int index) throws SQLException {
        var vector = result.getArray(index);
        try {
            Object values = vector.getArray();
            if (values instanceof float[] coords) return coords;
            assertThat(values).isInstanceOf(Float[].class);
            var boxed = (Float[]) values;
            float[] coords = new float[boxed.length];
            for (int i = 0; i < coords.length; i++) coords[i] = boxed[i];
            return coords;
        } finally {
            vector.free();
        }
    }
}
