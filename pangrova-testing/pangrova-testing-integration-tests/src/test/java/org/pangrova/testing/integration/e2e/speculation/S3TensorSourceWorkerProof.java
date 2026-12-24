package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Original HTTP task submissions and accepted Native terminal reports, never PID or synthetic split evidence. */
final class S3TensorSourceWorkerProof implements AutoCloseable {
    private static final String FIRST = "local-worker-1";
    private static final String SECOND = "local-worker-2";
    private final AtomicReference<URI> firstTarget = new AtomicReference<>();
    private final AtomicReference<URI> secondTarget = new AtomicReference<>();
    private final ProcessWorkerHttpRelay first;
    private final ProcessWorkerHttpRelay second;

    S3TensorSourceWorkerProof() throws IOException {
        first = new ProcessWorkerHttpRelay(firstTarget::get);
        try {
            second = new ProcessWorkerHttpRelay(secondTarget::get);
        } catch (IOException failure) {
            try {
                first.close();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                failure.addSuppressed(interrupted);
            }
            throw failure;
        }
    }

    void install(IndependentLocalProcesses processes) {
        processes.reports().mapWorkerHttpPorts(worker -> {
            URI endpoint = URI.create("http://" + worker.httpHost() + ":" + worker.httpPort());
            if (FIRST.equals(worker.workerId())) {
                firstTarget.set(endpoint);
                return first.port();
            }
            if (SECOND.equals(worker.workerId())) {
                secondTarget.set(endpoint);
                return second.port();
            }
            throw new IllegalArgumentException("Unexpected Worker in original two-reader fixture");
        });
    }

    record Issued(String workerId, TaskRequest task) {}

    record Terminal(String workerId, TaskReport report) {}

    record PhysicalSplit(String dataObject, String location, long offset, long length, long scanPartition,
            long rowStart, long rowEnd, String revisionIdentity, String revisionSha256, String scanPartitionSha256,
            String scanManifestSha256) {}

    record FailureBaseline(int first, int second) {}

    record Observation(Set<PhysicalSplit> splits, Map<String, WorkerExecutionIdentity> identities) {
        Observation {
            splits = Set.copyOf(splits);
            identities = Map.copyOf(identities);
        }
    }

    FailureBaseline begin() {
        return new FailureBaseline(first.forwardingFailures().size(), second.forwardingFailures().size());
    }

    Observation observe(IndependentLocalProcesses processes, String queryId, String source, String snapshot,
            FailureBaseline baseline) throws Exception {
        var issued = new ArrayList<Issued>();
        collect(first, FIRST, queryId, issued);
        collect(second, SECOND, queryId, issued);
        var terminal = new ArrayList<Terminal>();
        for (var delivery : processes.reports().deliveries()) {
            var wire = delivery.report();
            var response = delivery.response().get();
            if (!queryId.equals(wire.queryId()) || wire.canonicalTaskReport() == null
                    || response == null || response.statusCode() != 200) continue;
            terminal.add(new Terminal(wire.workerId(), TaskReport.parseFrom(wire.canonicalTaskReport())));
        }
        // Intentional process replacement precedes the read; no forwarding failure is allowed within this read.
        assertThat(first.forwardingFailures()).hasSize(baseline.first());
        assertThat(second.forwardingFailures()).hasSize(baseline.second());
        return verify(queryId, source, snapshot, issued, terminal);
    }

    private static void collect(ProcessWorkerHttpRelay relay, String worker, String queryId, List<Issued> issued)
            throws IOException {
        for (var transfer : relay.transfers()) {
            if (!transfer.isTaskSubmission() || transfer.response().get() == null
                    || transfer.response().get().statusCode() != 200) continue;
            var task = transfer.submittedTask().taskRequest();
            if (queryId.equals(task.getAttempt().getQueryOrJobId()) && task.getSplitsCount() > 0) {
                issued.add(new Issued(worker, task));
            }
        }
    }

    static Observation verify(String queryId, String source, String snapshot, List<Issued> issued, List<Terminal> terminals) {
        Map<TaskAttemptId, Issued> distinctTasks = new HashMap<>();
        for (var task : issued) {
            var attempt = task.task().getAttempt();
            if (!queryId.equals(attempt.getQueryOrJobId()) || task.task().getSplitsCount() == 0) continue;
            var previous = distinctTasks.putIfAbsent(attempt, task);
            if (previous != null) assertThat(task).isEqualTo(previous);
        }
        Set<String> splitIds = new HashSet<>();
        Set<PhysicalSplit> splits = new HashSet<>();
        Map<String, ObjectRanges> ranges = new HashMap<>();
        Map<String, WorkerExecutionIdentity> identities = new HashMap<>();
        for (var entry : distinctTasks.entrySet()) {
            var attempt = entry.getKey();
            var task = entry.getValue();
            assertThat(task.task().getSplitsList()).allSatisfy(split -> {
                assertThat(split.getSourceId()).isEqualTo(source);
                assertThat(split.getSourceSnapshot()).isEqualTo(snapshot);
                assertThat(split.getSplitId()).isNotBlank();
                assertThat(split.getDataObjectId()).isNotBlank();
                assertThat(splitIds.add(split.getSplitId())).as("Distinct original source split ID").isTrue();
                var selected = physical(split);
                assertThat(splits.add(selected)).as("Distinct exact source split identity").isTrue();
                requireNonOverlapping(ranges, selected);
            });
            assertThat(terminals.stream().filter(terminal -> terminal.workerId().equals(task.workerId())
                    && terminal.report().getAttempt().equals(attempt) && released(terminal.report())).toList())
                    .isNotEmpty().allSatisfy(terminal -> requireComplete(terminal.report(), source, snapshot,
                            task.task().getSplitsCount()));
            assertThat(attempt.hasWorkerExecutionIdentity()).isTrue();
            var previous = identities.putIfAbsent(task.workerId(), attempt.getWorkerExecutionIdentity());
            if (previous != null) assertThat(previous).isEqualTo(attempt.getWorkerExecutionIdentity());
        }
        assertThat(identities.keySet()).containsExactlyInAnyOrder(FIRST, SECOND);
        assertThat(identities.values().stream().map(WorkerExecutionIdentity::getIncarnationId).distinct().count())
                .isEqualTo(2);
        assertThat(splits).hasSizeGreaterThanOrEqualTo(2);
        return new Observation(splits, identities);
    }

    private static boolean released(TaskReport report) {
        return report.getState() == TaskState.TASK_STATE_FINISHED
                && report.getReportOrigin() == TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE
                && report.getExecutionDrainState() == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED;
    }

    private static void requireComplete(TaskReport report, String source, String snapshot, int workUnits) {
        assertThat(report.getCoverage().getCompletionState())
                .isEqualTo(org.pangrova.protocol.v2.CompletionState.COMPLETION_STATE_COMPLETE);
        assertThat(report.getCoverage().getExpectedWorkUnits()).isEqualTo(workUnits);
        assertThat(report.getCoverage().getCompletedWorkUnits()).isEqualTo(workUnits);
        assertThat(report.getCoverage().getFailedWorkUnitIdsList()).isEmpty();
        assertThat(report.getCoverage().getSourceSnapshotsList()).singleElement().satisfies(selected -> {
            assertThat(selected.getSourceId()).isEqualTo(source);
            assertThat(selected.getSnapshotId()).isEqualTo(snapshot);
            assertThat(selected.getExpectedWorkUnits()).isEqualTo(workUnits);
            assertThat(selected.getCompletedWorkUnits()).isEqualTo(workUnits);
        });
        assertThat(report.getNativeTaskStats().getRowsRead() > 0
                || report.getNativeTaskStats().getOperatorStatsList().stream()
                        .anyMatch(stat -> "TableScan".equals(stat.getOperatorType()) && stat.getOutputRows() > 0))
                .as("Actual positive Native source rows, not registration or an empty task").isTrue();
    }

    private static PhysicalSplit physical(DataSplit split) {
        var detail = split.getFileDetail();
        return new PhysicalSplit(split.getDataObjectId(), split.getOpaqueLocation(), split.getStartOffset(),
                split.getLength(), detail.hasScanPartition() ? detail.getScanPartition().getPartitionId() : -1,
                detail.hasPhysicalFileScan() ? detail.getPhysicalFileScan().getRowStart() : -1,
                detail.hasPhysicalFileScan() ? detail.getPhysicalFileScan().getRowEnd() : -1,
                split.hasExactSourceRevision() ? Sha256Digests.sha256Hex(
                        split.getExactSourceRevision().toBuilder().clearSizeBytes().build().toByteArray()) : "",
                split.hasExactSourceRevision() ? Sha256Digests.sha256Hex(split.getExactSourceRevision().toByteArray()) : "",
                detail.hasScanPartition() ? Sha256Digests.sha256Hex(detail.getScanPartition().toByteArray()) : "",
                detail.hasScanPartition() && detail.getScanPartition().hasManifestSha256()
                        ? Sha256Digests.sha256Hex(detail.getScanPartition().getManifestSha256().toByteArray()) : "");
    }

    private enum Coordinates { BYTE, ROW, MANIFEST_PARTITION }

    /** Compare only the original format's exact coordinate system for the same immutable physical object. */
    private static void requireNonOverlapping(Map<String, ObjectRanges> ranges, PhysicalSplit split) {
        assertThat(split.location()).isNotBlank();
        Coordinates coordinates = split.scanPartition() >= 0 ? Coordinates.MANIFEST_PARTITION
                : split.rowStart() >= 0 ? Coordinates.ROW : Coordinates.BYTE;
        String key = coordinates == Coordinates.MANIFEST_PARTITION ? "manifest:" + split.location()
                : split.revisionIdentity().isEmpty() ? "file:" + split.location() : "revision:" + split.revisionIdentity();
        ranges.computeIfAbsent(key, ignored -> new ObjectRanges(coordinates, split.scanManifestSha256(),
                        split.revisionSha256()))
                .add(coordinates, split);
    }

    private static final class ObjectRanges {
        private final Coordinates coordinates;
        private final String manifest;
        private final String exactRevision;
        private final TreeMap<Long, Long> intervals = new TreeMap<>();
        private final Set<Long> partitions = new HashSet<>();

        ObjectRanges(Coordinates coordinates, String manifest, String exactRevision) {
            this.coordinates = coordinates;
            this.manifest = manifest;
            this.exactRevision = exactRevision;
        }

        void add(Coordinates observed, PhysicalSplit split) {
            assertThat(observed).as("Comparable original source coordinate system").isEqualTo(coordinates);
            assertThat(split.revisionSha256()).as("One exact immutable revision receipt for this object")
                    .isEqualTo(exactRevision);
            if (coordinates == Coordinates.MANIFEST_PARTITION) {
                assertThat(manifest).isNotBlank().isEqualTo(split.scanManifestSha256());
                assertThat(partitions.add(split.scanPartition())).as("Distinct original manifest partition").isTrue();
                return;
            }
            long start = coordinates == Coordinates.ROW ? split.rowStart() : split.offset();
            long end = coordinates == Coordinates.ROW ? split.rowEnd() : Math.addExact(split.offset(), split.length());
            assertThat(start).isNotNegative();
            assertThat(end).isGreaterThan(start);
            var previous = intervals.floorEntry(start);
            var next = intervals.ceilingEntry(start);
            if (previous != null) assertThat(previous.getValue()).isLessThanOrEqualTo(start);
            if (next != null) assertThat(end).isLessThanOrEqualTo(next.getKey());
            intervals.put(start, end);
        }
    }

    @Override public void close() throws InterruptedException {
        try {
            first.close();
        } finally {
            second.close();
        }
    }
}
