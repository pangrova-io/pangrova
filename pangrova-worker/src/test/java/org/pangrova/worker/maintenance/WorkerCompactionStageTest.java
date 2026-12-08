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
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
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

        var report = WorkerCompactionStage.executeReport(request.taskRequest(), new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest admission, CompactionStageCodec.Work selected) {
                return admission.equals(request.taskRequest()) && selected.equals(work);
            }
            @Override public Lease open(TaskRequest admission, CompactionStageCodec.Work selected) {
                assertThat(selected).isEqualTo(work);
                return new CompactionWorkerResources.Lease() {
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
            }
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

    @Test
    void workerBackendExecutesActualStageAndRetainsFailedLeaseCloseUntilRealDrain() throws Exception {
        var input = Files.writeString(root.resolve("backend-source"), "one\ntwo\n");
        var output = root.resolve("backend-staged");
        var work = work(input);
        var request = request(work);
        var allowClose = new AtomicBoolean();
        var closeAttempted = new java.util.concurrent.CountDownLatch(1);
        var closed = new AtomicBoolean();
        var resources = new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest selected, CompactionStageCodec.Work planned) {
                return request.equals(selected) && work.equals(planned);
            }
            @Override public CompactionWorkerResources.Lease open(TaskRequest selected, CompactionStageCodec.Work planned) {
                assertThat(selected).isEqualTo(request);
                return new CompactionWorkerResources.Lease() {
                    @Override public void requireActive() { assertThat(closed.get()).isFalse(); }
                    @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable checkpoint) {
                        checkpoint.run();
                        try {
                            Files.copy(input, output);
                            byte[] bytes = Files.readAllBytes(output);
                            checkpoint.run();
                            return new CompactionStage.Receipt(attempt.identity(), Sha256Digests.sha256Hex(bytes),
                                    output.toString(), 1, bytes.length);
                        } catch (IOException failure) {
                            throw new UncheckedIOException(failure);
                        }
                    }
                    @Override public void close() {
                        closeAttempted.countDown();
                        if (!allowClose.get()) throw new IllegalStateException("Fixture close not yet joined");
                        closed.set(true);
                    }
                };
            }
        };
        var deploymentCloses = new java.util.concurrent.atomic.AtomicInteger();
        try (var backend = new WorkerCompactionTaskBackend(java.util.List.of(resources), 1, 1, () -> {
            assertThat(closed.get()).isTrue();
            deploymentCloses.incrementAndGet();
        })) {
            assertThat(backend.supportsRequest(request)).isTrue();
            long handle = backend.create(request);
            backend.start(handle);
            assertThat(closeAttempted.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            // A caller timeout cannot retire a stage while its physical lease still fails to close.
            assertThat(backend.awaitFinished(handle, 120)).isFalse();
            assertThat(backend.isFinished(handle)).isFalse();
            assertThat(deploymentCloses).hasValue(0);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> backend.release(handle))
                    .hasMessageContaining("not actually closed");
            allowClose.set(true);
            assertThat(backend.awaitFinished(handle, 5000)).isTrue();
            assertThat(closed.get()).isTrue();
            var stage = org.pangrova.protocol.v2.TaskReport.parseFrom(backend.getTaskStatus(handle));
            var receipt = CompactionStageCodec.requireStageReport(request, stage);
            assertThat(receipt.outputBytes()).isEqualTo(Files.size(input));
            assertThat(stage.getExecutionDrainState()).isEqualTo(
                    org.pangrova.protocol.v2.ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED);
            assertThat(Files.readString(output)).isEqualTo(Files.readString(input));
            var drain = org.pangrova.protocol.task.CanonicalExecutionDrainReports.decode(
                    backend.release(handle).orElseThrow(), request.getAttempt());
            assertThat(drain.hasCompactionStageReceipt()).isFalse();
            assertThat(drain.getExecutionDrainState()).isEqualTo(
                    org.pangrova.protocol.v2.ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
            assertThat(backend.release(handle)).isEmpty();
        } finally {
            allowClose.set(true);
        }
        assertThat(deploymentCloses).hasValue(1);
    }

    @Test
    void deploymentTransportCloseRetainsItsOwnerUntilActualJoinSucceeds() {
        var closes = new java.util.concurrent.atomic.AtomicInteger();
        var resource = new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest request, CompactionStageCodec.Work work) {
                return false;
            }
            @Override public CompactionWorkerResources.Lease open(TaskRequest request, CompactionStageCodec.Work work) {
                throw new AssertionError("No stage is required");
            }
        };
        try (var backend = new WorkerCompactionTaskBackend(java.util.List.of(resource), 1, 1, () -> {
            if (closes.incrementAndGet() == 1) throw new IllegalStateException("Transport not joined");
        })) {
            org.assertj.core.api.Assertions.assertThatThrownBy(backend::close)
                    .hasMessageContaining("Transport not joined");
            backend.close();
            backend.close();
        }
        assertThat(closes).hasValue(2);
    }

    @Test
    void unqualifiedRequestCannotOpenAnyStageResources() throws Exception {
        var request = request(work(Files.writeString(root.resolve("unsupported-source"), "x")));
        try (var backend = new WorkerCompactionTaskBackend(new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest selected, CompactionStageCodec.Work planned) {
                return false;
            }
            @Override public CompactionWorkerResources.Lease open(TaskRequest selected, CompactionStageCodec.Work planned) {
                throw new AssertionError("Unqualified request cannot open stage resources");
            }
        }, 1, 1)) {
            assertThat(backend.supportsRequest(request)).isFalse();
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> backend.create(request))
                    .hasMessageContaining("No qualified");
        }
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
