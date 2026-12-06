package org.pangrova.worker.maintenance;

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
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/** Local stage-only fixture; real file I/O and wire round trip, not provider or distributed qualification. */
class WorkerCompactionStageTest {

    @TempDir
    Path root;

    @Test
    void exactWireStageReturnsOnlyAfterItsActualLocalResourcesClose() throws Exception {
        var input = Files.writeString(root.resolve("source"), "one\ntwo\n");
        var output = root.resolve("staged");
        var work = work(input);
        var request = SubmitTaskRequest.decode(SubmitTaskRequest.from(request(work)).encode());
        assertThat(request.taskType()).isEqualTo("COMPACT_STAGE");
        assertThat(CompactionStageCodec.decodeTask(request.taskRequest())).isEqualTo(work);
        var closed = new AtomicBoolean();

        var report = WorkerCompactionStage.executeReport(request.taskRequest(), (admission, selected) -> {
            assertThat(selected).isEqualTo(work);
            return new WorkerCompactionStage.Lease() {
                @Override
                public void requireActive() {
                    assertThat(closed.get()).isFalse();
                }

                @Override
                public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
                    try {
                        requireActive.run();
                        try (var source = Files.newInputStream(input);
                                var target = Files.newOutputStream(output)) {
                            source.transferTo(target);
                        }
                        requireActive.run();
                        byte[] bytes = Files.readAllBytes(output);
                        return new CompactionStage.Receipt(attempt.identity(),
                                Sha256Digests.sha256Hex(bytes), output.toString(), 1, bytes.length);
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    }
                }

                @Override
                public void close() {
                    closed.set(true);
                }
            };
        });
        assertThat(closed.get()).isTrue();
        assertThat(report.hasCompactionStageReceipt()).isTrue();
        assertThat(report.getExecutionDrainState()).isEqualTo(
                org.pangrova.protocol.v2.ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED);
        var receipt = CompactionStageCodec.requireStageReport(request.taskRequest(),
                org.pangrova.protocol.v2.TaskReport.parseFrom(report.toByteArray()));
        assertThat(receipt.identity()).isEqualTo(work.attempt().identity());
        var receiptWire = org.pangrova.protocol.v2.CompactionStageReceipt.parseFrom(
                CompactionStageCodec.encodeReceipt(receipt).toByteArray());
        assertThat(CompactionStageCodec.decodeReceipt(work, receiptWire)).isEqualTo(receipt);
        assertThat(receipt.outputFiles()).isEqualTo(1);
        assertThat(receipt.outputBytes()).isEqualTo(Files.size(input));
        assertThat(Files.readString(input)).isEqualTo(Files.readString(output));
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
