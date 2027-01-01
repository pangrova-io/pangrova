package org.pangrova.worker.task;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.pangrova.testing.testkit.TestExchangeTransport;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.execution.CompositeTaskExecutor;
import org.pangrova.worker.execution.NativeTaskExecutor;
import org.pangrova.worker.maintenance.WorkerCompactionTaskBackend;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.RootMemoryPool;
import org.pangrova.worker.resource.tenant.TenantResourceTracker;
import org.pangrova.worker.resource.spill.SpillManager;
import org.pangrova.worker.resource.thread.ThreadBudgetTracker;
import org.pangrova.worker.task.memory.MemoryRefs;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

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
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build();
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
        var collector = new TaskStatusCollector(reporter, "worker");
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

    @Test
    void actualSuccessfulStageRetirementCapturesReportBeforeReleaseAndPublishesInOrder() throws Exception {
        Path input = Files.writeString(root.resolve("retirement-source"), "one\ntwo\n");
        Path output = root.resolve("retirement-staged");
        var work = work(input);
        var request = request(work);
        var actualClose = new AtomicBoolean();
        var resources = new CompactionWorkerResources() {
            @Override public boolean supports(TaskRequest selected, CompactionStageCodec.Work planned) {
                return request.equals(selected) && work.equals(planned);
            }

            @Override public Lease open(TaskRequest selected, CompactionStageCodec.Work planned) {
                return new Lease() {
                    @Override public void cancel() { }
                    @Override public void requireActive() { assertThat(actualClose.get()).isFalse(); }

                    @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable active) {
                        active.run();
                        try {
                            Files.copy(input, output);
                            var bytes = Files.readAllBytes(output);
                            active.run();
                            return new CompactionStage.Receipt(attempt.identity(), Sha256Digests.sha256Hex(bytes),
                                    output.toString(), 1, bytes.length);
                        } catch (IOException failure) {
                            throw new java.io.UncheckedIOException(failure);
                        }
                    }

                    @Override public void close() { actualClose.set(true); }
                };
            }
        };
        var reports = new ArrayList<TaskStatusReport>();
        TaskStatusReporter reporter = report -> {
            reports.add(report);
            if (reports.size() == 1) throw new IllegalStateException("stage acknowledgement interrupted");
        };
        var collector = new TaskStatusCollector(reporter, "worker");
        var backend = new WorkerCompactionTaskBackend(resources, 1, 1);
        var monitor = Executors.newSingleThreadExecutor();
        // Actual Worker backend and local file I/O. The Native executor owns no stage in this fixture.
        try (var executor = new CompositeTaskExecutor(new NativeTaskExecutor(), java.util.List.of(backend))) {
            var tenants = new TenantResourceTracker();
            var manager = new ResourceManager(new MemoryArbitrator(64L * 1024 * 1024, 0, tenants),
                    new ThreadBudgetTracker(8, 4, 2), new SpillManager());
            var deps = new TaskManagerContext(reporter, executor, new MemoryRefs(manager),
                    new TransportRefs(null, null, null), monitor);
            var info = new TaskInfo("worker-local", SubmitTaskRequest.from(request), Instant.now());
            long handle = executor.createTask(request);
            info.setExecutorHandle(handle);
            executor.startTask(handle);
            assertThat(executor.awaitFinished(handle, 5_000)).isTrue();
            assertThat(actualClose.get()).isTrue();
            assertThat(info.initialTerminalTaskEvidence()).isNull();
            assertThat(Files.readString(output)).isEqualTo(Files.readString(input));

            // A successful ordinary retirement uses the same immutable publication sequence,
            // regardless of whether the completion monitor has already captured metadata.
            info.compareAndSetState(org.pangrova.worker.enums.TaskState.RECEIVED,
                    org.pangrova.worker.enums.TaskState.INITIALIZING);
            info.compareAndSetState(org.pangrova.worker.enums.TaskState.INITIALIZING,
                    org.pangrova.worker.enums.TaskState.RUNNING);
            var releaser = new TaskResourceReleaser(null, deps, ignored -> {});
            var callback = new TaskLifecycleManager.LifecycleCallback() {
                @Override public boolean transition(String taskId, org.pangrova.worker.enums.TaskState target) {
                    return info.compareAndSetState(info.getState(), target);
                }
                @Override public void clearCoordinatorIndex(TaskInfo task) {}
                @Override public void watchFinishedResult(TaskInfo task) {}
                @Override public void notifyCompletion(String queryId) {}
            };
            assertThatThrownBy(() -> TaskRetirement.release(info, callback, collector,
                    () -> releaser.releaseAllResources(info, info.taskId(), () -> {})))
                    .hasMessageContaining("stage acknowledgement interrupted");
            assertThat(info.getState()).isEqualTo(org.pangrova.worker.enums.TaskState.FINISHED);
            assertThat(info.resourcesReleased()).isTrue();
            assertThat(info.executorHandle()).isZero();
            var captured = info.initialTerminalTaskEvidence().report();
            var receipt = CompactionStageCodec.requireStageReport(request, captured);
            assertThat(receipt.outputBytes()).isEqualTo(Files.size(input));
            assertThat(receipt.receiptReference()).isEqualTo(output.toString());
            assertThat(reports).hasSize(1);
            assertThat(reports.get(0).canonicalStatus()).isEqualTo(captured);
            // The asynchronous release visitor retries the same original stage envelope
            // before sending the genuine independent drain; the retained cleanup is idempotent.
            collector.reportReleasedTerminalAsync(info).toCompletableFuture().join();
            assertThat(info.retryCleanup()).isTrue();
            assertThat(reports).hasSize(3);
            assertThat(reports.get(1)).isEqualTo(reports.get(0));
            CanonicalExecutionDrainReports.decode(reports.get(2).canonicalTaskReport(), request.getAttempt());
            assertThat(reports.get(2).canonicalStatus().hasCompactionStageReceipt()).isFalse();
            assertThat(reports.get(2).reportSequence()).isGreaterThan(reports.get(1).reportSequence());
            collector.reportStatus(info, "FINISHED", null);
            assertThat(reports).hasSize(3);
        } finally {
            monitor.shutdownNow();
        }
    }

    @Test
    void firstCompactionSealChecksItsOwnOriginalAndReplaysOnlyLocalClosure() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var source = Files.writeString(root.resolve("not-submitted"), "input");
            var original = queueRequest(work(source), manager.workerExecutionIdentity().toProto());
            var request = CanonicalTaskAdmissionSeals.create(original);
            var calls = new java.util.concurrent.atomic.AtomicInteger();
            manager.configureMetaTaskAdmission(new org.pangrova.worker.task.admission.TaskAdmissionAuthority.CompactionExit() {
                @Override public org.pangrova.worker.task.admission.TaskAdmissionProof verify(
                        org.pangrova.protocol.v2.TaskAdmissionSealRequest seal) {
                    throw new AssertionError("Closure cannot issue a task credential");
                }

                @Override public void requireCompactionSeal(org.pangrova.protocol.v2.TaskAdmissionSealRequest seal) {
                    calls.incrementAndGet();
                    if (!request.equals(seal)) throw new SecurityException("Foreign compaction dispatch");
                }
            });
            var changed = request.toBuilder().setDeadlineEpochMs(request.getDeadlineEpochMs() - 1).build();
            assertThatThrownBy(() -> manager.sealAdmission(changed)).isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> manager.verifyControlEpochForAdmission(1L))
                    .isInstanceOf(org.pangrova.worker.exception.ControlEpochFenceException.class);
            assertThat(manager.taskAdmissions.knownIdentity(request)).isFalse();
            var receipt = manager.sealAdmission(request);
            assertThat(receipt).contains(CanonicalTaskAdmissionSeals.closedWithoutOwner(request));
            assertThatThrownBy(() -> manager.verifyControlEpochForAdmission(1L))
                    .isInstanceOf(org.pangrova.worker.exception.ControlEpochFenceException.class);
            assertThat(manager.sealAdmission(request)).isEqualTo(receipt);
            assertThat(calls.get()).isEqualTo(2);
            manager.observeControlEpoch(1);
            var different = request.toBuilder().setAttempt(request.getAttempt().toBuilder()
                    .setTaskId("compact-" + UUID.randomUUID())).build();
            assertThatThrownBy(() -> manager.sealAdmission(different)).isInstanceOf(SecurityException.class);
            assertThat(manager.taskAdmissions.knownIdentity(different)).isFalse();
            assertThat(calls.get()).isEqualTo(3);
        }
    }

    @Test
    void metaPlacementBeforeFirstIssuanceCannotInstallAnEpochOrAdmitWork() throws Exception {
        var input = Files.writeString(root.resolve("preflight"), "first");
        var resources = new QueueStageResources(root, input);
        var backend = new WorkerCompactionTaskBackend(resources, 1, 1);
        var executor = new CompositeTaskExecutor(new NativeTaskExecutor(), java.util.List.of(backend));
        var incarnation = ProcessIncarnationStore.open(root.resolve("preflight-incarnation"));
        var memory = new MemoryArbitrator(64L * 1024 * 1024, 0, new TenantResourceTracker());
        var pool = new ResourceManager(memory, new ThreadBudgetTracker(8, 4, 2), new SpillManager());
        var context = new TaskManagerContext(report -> { throw new AssertionError("unexpected stage report"); },
                executor, new MemoryRefs(pool), new TransportRefs(null, null, null),
                Executors.newSingleThreadExecutor());
        var manager = new TaskManager(context, "placement", incarnation, TaskLifecycleMetrics.disabled());
        try {
            var ready = new AtomicBoolean();
            var stage = queueRequest(work(input), manager.workerExecutionIdentity().toProto());
            var issued = new AtomicBoolean();
            var authority = new org.pangrova.worker.task.admission.TaskAdmissionAuthority.Placement() {
                @Override public boolean admissionOpen() { return ready.get(); }

                @Override public org.pangrova.worker.task.admission.TaskAdmissionProof verify(
                        org.pangrova.protocol.v2.TaskAdmissionSealRequest seal) {
                    assertThat(seal).isEqualTo(CanonicalTaskAdmissionSeals.create(stage));
                    if (!issued.get()) throw new SecurityException("No selection");
                    return new org.pangrova.worker.task.admission.TaskAdmissionProof(
                            stage.getAttempt().getControlEpoch(), Instant.ofEpochMilli(stage.getDeadlineEpochMs()));
                }
            };
            manager.configureMetaTaskAdmission(authority);
            var insecure = new WorkerHttpServer.WorkerHttpConfig(0, "127.0.0.1", 0, " ".repeat(32));
            assertThatThrownBy(() -> new WorkerHttpServer(insecure, manager, TestExchangeTransport.INSTANCE))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("authenticated Worker HTTP");
            assertThat(manager.qualifiesCompactionStage(stage)).isFalse();
            ready.set(true);
            assertThat(manager.qualifiesCompactionStage(stage)).isTrue();
            assertThat(manager.qualifiesCompactionStage(request(work(input)))).isFalse();
            assertThatThrownBy(() -> manager.verifyNetworkAdmission(SubmitTaskRequest.from(stage), authority))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> manager.verifyControlEpochForAdmission(1L))
                    .isInstanceOf(org.pangrova.worker.exception.ControlEpochFenceException.class);
            issued.set(true);
            manager.verifyNetworkAdmission(SubmitTaskRequest.from(stage), authority);
            manager.verifyControlEpochForAdmission(1L);
            var next = stage.toBuilder().setAttempt(stage.getAttempt().toBuilder().setControlEpoch(2)).build();
            assertThat(manager.qualifiesCompactionStage(next)).isFalse();
            manager.verifyControlEpochForAdmission(1L);
            ready.set(false);
            assertThat(manager.qualifiesCompactionStage(stage)).isFalse();
            assertThat(resources.firstEntered.getCount()).isOne();
            assertThat(manager.tasks.get(stage.getAttempt().getTaskId())).isNull();
        } finally {
            incarnation.closeAfterDrain(manager::close);
        }
    }

    @Test
    void normalQueuedCompactionCancellationReleasesResourcesBeforeNextStage() throws Exception {
        var firstInput = Files.writeString(root.resolve("queue-first"), "first");
        var cancelledInput = Files.writeString(root.resolve("queue-cancelled"), "cancelled");
        var nextInput = Files.writeString(root.resolve("queue-next"), "next");
        var resource = new QueueStageResources(root, firstInput);
        var reports = new CopyOnWriteArrayList<TaskStatusReport>();
        var tenants = new TenantResourceTracker();
        var node = new RootMemoryPool("queue", 64L * 1024 * 1024)
                .createNodePool("queue-worker", 64L * 1024 * 1024);
        var arbitrator = new MemoryArbitrator(64L * 1024 * 1024, 0, tenants);
        var resourceManager = new ResourceManager(arbitrator, new ThreadBudgetTracker(8, 4, 2), new SpillManager());
        var backend = new WorkerCompactionTaskBackend(resource, 1, 1);
        var executor = new CompositeTaskExecutor(new NativeTaskExecutor(), java.util.List.of(backend));
        var incarnation = ProcessIncarnationStore.open(root.resolve("queue-incarnation"));
        var deps = new TaskManagerContext(reports::add, executor, new MemoryRefs(resourceManager, node, null),
                new TransportRefs(null, null, null), Executors.newFixedThreadPool(2));
        var manager = new TaskManager(deps, "ordinary-queue-worker", incarnation,
                TaskLifecycleMetrics.disabled());
        manager.setQuotaEnforcer(new TenantExecutionQuotaEnforcer(tenants));
        manager.requireControlEpochHandshake();
        manager.observeControlEpoch(1);
        try {
            var actualWorker = manager.workerExecutionIdentity();
            var identity = WorkerExecutionIdentity.newBuilder()
                    .setAdmissionDomainId(actualWorker.admissionDomainId())
                    .setIncarnationId(actualWorker.incarnationId()).build();
            var first = queueRequest(work(firstInput), identity);
            var cancelled = queueRequest(work(cancelledInput), identity);
            var next = queueRequest(work(nextInput), identity);
            String firstId = manager.submitTask(SubmitTaskRequest.from(first));
            assertThat(resource.firstEntered.await(5, TimeUnit.SECONDS)).isTrue();
            String cancelledId = manager.submitTask(SubmitTaskRequest.from(cancelled));
            assertThat(manager.cancelTask(cancelledId).isSuccess()).isTrue();
            await().atMost(Duration.ofSeconds(10)).until(() ->
                    manager.tasks.get(cancelledId).resourcesReleased());
            assertThat(node.getUsedBytes()).isEqualTo(first.getResourceGrant().getJvmHeapBytes());
            assertThat(arbitrator.getUsedMemory()).isEqualTo(node.getUsedBytes());
            assertThat(tenants.getMemoryUsage("tenant")).isEqualTo(node.getUsedBytes());
            String nextId = manager.submitTask(SubmitTaskRequest.from(next));
            resource.finishFirst.countDown();
            await().atMost(Duration.ofSeconds(10)).until(() -> manager.tasks.get(firstId).resourcesReleased()
                    && manager.tasks.get(nextId).resourcesReleased());
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                requireReports(reports, first);
                requireReports(reports, next);
            });
            assertThat(resource.joined).containsExactlyInAnyOrder(firstInput, nextInput);
            assertThat(Files.readString(root.resolve(first.getAttempt().getTaskId()))).isEqualTo("first");
            assertThat(Files.readString(root.resolve(next.getAttempt().getTaskId()))).isEqualTo("next");
            assertThat(root.resolve(cancelled.getAttempt().getTaskId())).doesNotExist();
            assertThat(node.getUsedBytes()).isZero();
            assertThat(arbitrator.getUsedMemory()).isZero();
            assertThat(tenants.getMemoryUsage("tenant")).isZero();
        } finally {
            resource.finishFirst.countDown();
            incarnation.closeAfterDrain(manager::close);
        }
    }

    private static TaskRequest queueRequest(CompactionStageCodec.Work work, WorkerExecutionIdentity identity) {
        var original = request(work);
        return original.toBuilder().setAttempt(original.getAttempt().toBuilder()
                .setTaskId("compact-" + work.attempt().attemptId()).setWorkerExecutionIdentity(identity)).build();
    }

    private static void requireReports(java.util.List<TaskStatusReport> reports, TaskRequest request) {
        var terminal = reports.stream().filter(report -> report.canonicalStatus() != null
                && report.canonicalStatus().getAttempt().equals(request.getAttempt())).toList();
        var stage = terminal.stream().filter(report -> report.canonicalStatus().hasCompactionStageReceipt())
                .findFirst().orElseThrow(() -> new AssertionError("Ordinary stage report not yet observed"));
        assertThat(CompactionStageCodec.requireStageReport(request, stage.canonicalStatus()).outputBytes())
                .isPositive();
        var drain = terminal.stream().filter(report -> report.canonicalStatus().getExecutionDrainState()
                == ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).findFirst()
                .orElseThrow(() -> new AssertionError("Ordinary stage drain not yet observed"));
        assertThat(drain.reportSequence()).isGreaterThan(stage.reportSequence());
    }

    private static final class QueueStageResources implements CompactionWorkerResources {
        private final Path root;
        private final Path firstInput;
        private final CountDownLatch firstEntered = new CountDownLatch(1);
        private final CountDownLatch finishFirst = new CountDownLatch(1);
        private final java.util.Set<Path> joined = java.util.concurrent.ConcurrentHashMap.newKeySet();

        private QueueStageResources(Path root, Path firstInput) {
            this.root = root;
            this.firstInput = firstInput;
        }

        @Override public boolean supports(TaskRequest request, CompactionStageCodec.Work work) {
            return work.equals(CompactionStageCodec.decodeTask(request));
        }

        @Override public Lease open(TaskRequest request, CompactionStageCodec.Work work) {
            var input = Path.of(work.attempt().plan().table().location());
            var output = root.resolve(request.getAttempt().getTaskId());
            return new Lease() {
                @Override public void cancel() { }
                @Override public void requireActive() { }
                @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable active) {
                    active.run();
                    if (firstInput.equals(input)) awaitFirst();
                    try {
                        Files.copy(input, output);
                        active.run();
                        return new CompactionStage.Receipt(attempt.identity(),
                                Sha256Digests.sha256Hex(Files.readAllBytes(output)), output.toString(),
                                1, Files.size(output));
                    } catch (IOException failure) {
                        throw new java.io.UncheckedIOException(failure);
                    }
                }
                @Override public void close() { joined.add(input); }
            };
        }

        private void awaitFirst() {
            firstEntered.countDown();
            try {
                assertThat(finishFirst.await(15, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(failure);
            }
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
