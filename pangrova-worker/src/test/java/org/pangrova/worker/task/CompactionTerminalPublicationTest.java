package org.pangrova.worker.task;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.worker.task.report.TaskStatusReporter;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Receipt publication contract only; not an actual Native executor qualification. */
class CompactionTerminalPublicationTest {
    @TempDir Path root;

    @Test
    void stageAndReleaseAreSeparateOrderedReceiptsRetriedWithSameSequence() throws Exception {
        var work = work(Files.writeString(root.resolve("source"), "one"));
        var request = request(work);
        var stage = CompactionStageCodec.stageReport(request, new CompactionStage.Receipt(
                work.attempt().identity(), Sha256Digests.sha256Hex("output".getBytes(StandardCharsets.UTF_8)),
                "receipt", 1, 3));
        var drain = TaskReport.newBuilder().setAttempt(request.getAttempt())
                .setState(TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setNativeTaskStats(NativeTaskStats.newBuilder().setElapsedTimeMs(3)).build();
        // Deliberate protocol fixture at the Java terminal boundary; no Native execution is asserted.
        var info = new TaskInfo("worker-local", SubmitTaskRequest.from(request), Instant.now());
        info.setTerminalTaskEvidence(TaskCompletionMonitor.validateTerminalEvidence(request, stage.toByteArray()));
        var released = TaskCompletionMonitor.validateTerminalEvidence(request, drain.toByteArray());
        info.claimExecutorRelease(new CompletableFuture<>()).complete(released);
        info.claimResourcesRelease(new CompletableFuture<>()).complete(null);
        var reports = new ArrayList<TaskStatusReport>();
        TaskStatusReporter reporter = value -> {
            reports.add(value);
            if (reports.size() == 1) throw new IllegalStateException("first ACK interrupted");
        };
        var collector = new TaskStatusCollector(reporter, "worker", null);
        assertThatThrownBy(() -> collector.reportStatus(info, "FINISHED", null))
                .hasMessageContaining("first ACK interrupted");
        assertThat(reports).hasSize(1);
        collector.reportStatus(info, "FINISHED", null);
        assertThat(reports).hasSize(3);
        assertThat(reports.get(0)).isEqualTo(reports.get(1));
        assertThat(reports.get(1).canonicalStatus()).isEqualTo(stage);
        assertThat(reports.get(2).canonicalStatus())
                .isEqualTo(CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(drain));
        assertThat(reports.get(2).reportSequence()).isGreaterThan(reports.get(1).reportSequence());
        assertThat(reports).allSatisfy(report -> {
            assertThat(report.supplementalStats()).isNull();
            assertThat(report.writeResult()).isNull();
        });
        CompactionStageCodec.requireStageReport(request, reports.get(1).canonicalStatus());
        CanonicalExecutionDrainReports.decode(reports.get(2).canonicalTaskReport(), request.getAttempt());
        collector.reportStatus(info, "FINISHED", null);
        assertThat(reports).hasSize(3);
    }

    private static CompactionStageCodec.Work work(Path source) throws IOException {
        var hash = Sha256Digests.sha256Hex("bounded fixture".getBytes(StandardCharsets.UTF_8));
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, "1");
        var table = new TableIdentity("fixture", "physical-id", source.toString(), hash);
        var plan = new CompactionPlan(run, table, new TableVersionToken("fixture", "1"), hash,
                new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096));
        var group = new CompactionPlan.Group(0, new CompactionPlan.Scope(hash, hash, OptionalInt.of(0)),
                Sha256Digests.sha256Hex(Files.readAllBytes(source)), source.toString(), 1, Files.size(source), 4096);
        return new CompactionStageCodec.Work(CatalogExecutionBinding.newBuilder()
                .setCatalogName("catalog").setConnectorProvider("fixture")
                .setCatalogIncarnationId(UUID.randomUUID().toString()).setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build(),
                "schema", "table", 0, new CompactionStage.Attempt(plan, group, UUID.randomUUID()));
    }

    private static TaskRequest request(CompactionStageCodec.Work work) {
        var attempt = TaskAttemptId.newBuilder()
                .setQueryOrJobId(work.attempt().plan().run().runId().toString())
                .setTaskId("compact-stage").setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("leader")
                        .setOwnerIncarnation("incarnation").setFencingToken(1))
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId(UUID.randomUUID().toString())
                        .setIncarnationId(UUID.randomUUID().toString()));
        return TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_COMPACT_STAGE)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor"))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setJvmHeapBytes(4096).setObjectStoreReadBytes(4096).setObjectStoreWriteBytes(4096))
                .setDeadlineEpochMs(Instant.now().plusSeconds(600).toEpochMilli())
                .setCompactionStage(CompactionStageCodec.encode(work)).build();
    }
}
