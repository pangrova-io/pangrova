package org.pangrova.worker.task;

import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.worker.task.memory.TaskMemoryAllocator;
import org.pangrova.worker.task.memory.TaskMemoryRequestor;
import org.pangrova.worker.memory.NativeMemoryCoordinator;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies unified memory accounting: the MemoryArbitrator is the single
 * source of truth for memory usage per task. No dual accounting exists.
 */
class UnifiedMemoryAccountingTest {

    private static final long BUDGET = 1L * 1024 * 1024 * 1024; // 1GB

    @Test
    void allocateAndFree_singleCounterTracksCorrectly() {
        MemoryArbitrator arbitrator = new MemoryArbitrator(BUDGET, 0);
        TaskMemoryRequestor requestor = new TaskMemoryRequestor(arbitrator, 0.0);
        TaskMemoryAllocator allocator = new TaskMemoryAllocator(arbitrator);

        TaskInfo info = buildTaskInfo(64 * 1024 * 1024L); // 64MB

        var nativeMemory = new NativeMemoryCoordinator(BUDGET, arbitrator);
        requestor.requestMemoryForTask(info.memoryAccount());
        long limit = allocator.resolveNativeMemoryLimit(info.memoryAccount());
        assertThat(limit).isEqualTo(64 * 1024 * 1024L);
        assertThat(allocator.resolveCurrentMemoryUsage(info.memoryAccount())).isZero();
        assertThat(arbitrator.getUsedMemory()).isZero();

        long allocated = nativeMemory.reserve(limit);
        assertThat(allocated).isEqualTo(limit);
        allocator.assertMemoryConsistency(allocated);
        requestor.releaseTaskMemory(info.memoryAccount());
        assertThat(arbitrator.getUsedMemory()).isEqualTo(allocated);
        nativeMemory.unreserve(allocated);
        assertThat(arbitrator.getUsedMemory()).isZero();
    }

    @Test
    void multipleAllocationsAndReleases_counterRemainsConsistent() {
        var arbitrator = new MemoryArbitrator(BUDGET, 0);
        var nativeMemory = new NativeMemoryCoordinator(BUDGET, arbitrator);
        var allocator = new TaskMemoryAllocator(arbitrator);
        var first = buildTaskInfo("q1", "t1", 32 * 1024 * 1024L);
        var second = buildTaskInfo("q2", "t2", 48 * 1024 * 1024L);
        long firstBytes = nativeMemory.reserve(allocator.resolveNativeMemoryLimit(first.memoryAccount()));
        long secondBytes = nativeMemory.reserve(allocator.resolveNativeMemoryLimit(second.memoryAccount()));
        assertThat(firstBytes).isEqualTo(32 * 1024 * 1024L);
        assertThat(secondBytes).isEqualTo(48 * 1024 * 1024L);
        assertThat(arbitrator.getUsedMemory()).isEqualTo(firstBytes + secondBytes);
        nativeMemory.unreserve(firstBytes);
        assertThat(arbitrator.getUsedMemory()).isEqualTo(secondBytes);
        nativeMemory.unreserve(secondBytes);
        assertThat(arbitrator.getUsedMemory()).isZero();
    }

    @Test
    void bufferMemory_trackedInSameArbitrator() {
        var arbitrator = new MemoryArbitrator(BUDGET, 0);
        var requestor = new TaskMemoryRequestor(arbitrator, 0.0);
        var nativeMemory = new NativeMemoryCoordinator(BUDGET, arbitrator);
        long buffer = 16L * 1024 * 1024;
        var task = buildShuffleTaskInfo(buffer);
        requestor.requestMemoryForTask(task.memoryAccount());
        requestor.requestBufferMemory(task.memoryAccount());
        assertThat(task.allocatedBufferMemory()).isEqualTo(buffer);
        long actual = nativeMemory.reserve(8L * 1024 * 1024);
        assertThat(actual).isEqualTo(8L * 1024 * 1024);
        assertThat(arbitrator.getUsedMemory()).isEqualTo(actual + buffer);
        requestor.releaseBufferMemory(task.memoryAccount());
        assertThat(arbitrator.getUsedMemory()).isEqualTo(actual);
        nativeMemory.unreserve(actual);
        assertThat(arbitrator.getUsedMemory()).isZero();
    }

    @Test
    void shuffleBufferRequiresExactAdmittedGrant() {
        long grant = 16L * 1024 * 1024;
        MemoryArbitrator arbitrator = new MemoryArbitrator(64L * 1024 * 1024, 0);
        TaskMemoryRequestor requestor = new TaskMemoryRequestor(arbitrator, 0.0);
        TaskInfo info = buildShuffleTaskInfo(grant);

        requestor.requestBufferMemory(info.memoryAccount());
        assertThat(info.allocatedBufferMemory()).isEqualTo(grant);
        assertThat(arbitrator.getUsedMemory()).isEqualTo(grant);
        requestor.releaseBufferMemory(info.memoryAccount());
        assertThat(arbitrator.getUsedMemory()).isZero();
    }

    @Test
    void partialShuffleBufferAllocationIsRejectedAndRolledBack() {
        MemoryArbitrator arbitrator = new MemoryArbitrator(8L * 1024 * 1024, 0);
        TaskMemoryRequestor requestor = new TaskMemoryRequestor(arbitrator, 0.0);
        TaskInfo info = buildShuffleTaskInfo(16L * 1024 * 1024);

        assertThatThrownBy(() -> requestor.requestBufferMemory(info.memoryAccount()))
                .hasMessageContaining("complete buffer grant");
        assertThat(info.allocatedBufferMemory()).isZero();
        assertThat(arbitrator.getUsedMemory()).isZero();
    }

    @Test
    void canonicalNativeLimitIsNotChargedBeforeActualNativeGrowth() {
        MemoryArbitrator arbitrator = new MemoryArbitrator(8L * 1024 * 1024, 0);
        TaskMemoryRequestor requestor = new TaskMemoryRequestor(arbitrator, 0.0);
        TaskInfo info = buildShuffleTaskInfo(16L * 1024 * 1024);

        requestor.requestMemoryForTask(info.memoryAccount());
        assertThat(info.allocatedMemory()).isZero();
        assertThat(arbitrator.getUsedMemory()).isZero();
        assertThat(new TaskMemoryAllocator(arbitrator).resolveNativeMemoryLimit(info.memoryAccount()))
                .isEqualTo(32L * 1024 * 1024);
        NativeMemoryCoordinator nativeMemory = new NativeMemoryCoordinator(8L * 1024 * 1024,
                arbitrator);
        assertThat(nativeMemory.reserve(4L * 1024 * 1024)).isEqualTo(4L * 1024 * 1024);
        assertThat(arbitrator.getUsedMemory()).isEqualTo(4L * 1024 * 1024);
        nativeMemory.unreserve(4L * 1024 * 1024);
        assertThat(arbitrator.getUsedMemory()).isZero();
    }

    @Test
    void insufficientNodePoolRejectsShuffleWithoutArbitratorCharge() {
        MemoryArbitrator arbitrator = new MemoryArbitrator(BUDGET, 0);
        TaskMemoryRequestor requestor = new TaskMemoryRequestor(arbitrator, 0.0);
        var root = new org.pangrova.worker.resource.memory.RootMemoryPool(
                "shuffle-root", 8L * 1024 * 1024);
        var node = root.createNodePool("shuffle-node", 8L * 1024 * 1024);
        requestor.setNodeMemoryPool(node);

        assertThatThrownBy(() -> requestor.requestBufferMemory(
                buildShuffleTaskInfo(16L * 1024 * 1024).memoryAccount()))
                .hasMessageContaining("insufficient node buffer budget");
        assertThat(node.getUsedBytes()).isZero();
        assertThat(arbitrator.getUsedMemory()).isZero();
    }

    @Test
    void missingShuffleBufferGrantIsRejected() {
        MemoryArbitrator arbitrator = new MemoryArbitrator(BUDGET, 0);
        TaskMemoryRequestor requestor = new TaskMemoryRequestor(arbitrator, 0.0);
        assertThatThrownBy(() -> requestor.requestBufferMemory(buildShuffleTaskInfo(0).memoryAccount()))
                .hasMessageContaining("positive serialized-buffer grant");
        assertThat(arbitrator.getUsedMemory()).isZero();
    }

    @Test
    void allocatorAndRequestor_shareExactlySameArbitrator() {
        MemoryArbitrator arbitrator = new MemoryArbitrator(BUDGET, 0);
        TaskMemoryAllocator allocator = new TaskMemoryAllocator(arbitrator);

        // Verify the allocator exposes the same arbitrator instance
        assertThat(allocator.getArbitrator()).isSameAs(arbitrator);
    }

    @Test
    void compactionHeapUsesUnifiedBudgetAndRemainsSeparateFromNativeStats() {
        long grant = 8L * 1024 * 1024;
        var arbitrator = new MemoryArbitrator(3 * grant, 0);
        var requestor = new TaskMemoryRequestor(arbitrator, 0.0);
        var node = new org.pangrova.worker.resource.memory.RootMemoryPool("compact-root", 3 * grant)
                .createNodePool("compact-node", 3 * grant);
        requestor.setNodeMemoryPool(node);
        var first = buildCompactionTaskInfo(grant);
        var second = buildCompactionTaskInfo(grant);
        requestor.requestMemoryForTask(first.memoryAccount());
        requestor.requestMemoryForTask(second.memoryAccount());
        assertThat(first.memoryAccount().reservedJvmHeap()).isEqualTo(grant);
        assertThat(second.memoryAccount().reservedJvmHeap()).isEqualTo(grant);
        assertThat(arbitrator.getUsedMemory()).isEqualTo(2 * grant);
        assertThat(node.getUsedBytes()).isEqualTo(2 * grant);
        assertThat(new TaskMemoryAllocator(arbitrator).resolvePeakMemoryUsage(first.memoryAccount())).isZero();
        requestor.releaseTaskMemory(first.memoryAccount());
        requestor.releaseTaskMemory(first.memoryAccount());
        assertThat(arbitrator.getUsedMemory()).isEqualTo(grant);
        requestor.releaseTaskMemory(second.memoryAccount());
        assertThat(arbitrator.getUsedMemory()).isZero();
        assertThat(node.getUsedBytes()).isZero();
    }

    @Test
    void compactionWaitsForItsCompleteWorkingSetWithoutPartialReservation() {
        long grant = 8L * 1024 * 1024;
        var arbitrator = new MemoryArbitrator(grant, 0);
        var requestor = new TaskMemoryRequestor(arbitrator, 0.0);
        var node = new org.pangrova.worker.resource.memory.RootMemoryPool("compact-root", 2 * grant)
                .createNodePool("compact-node", 2 * grant);
        requestor.setNodeMemoryPool(node);
        var fixture = buildCompactionTaskInfo(grant);
        assertThat(arbitrator.requestMemory("foreground", grant / 2)).isEqualTo(grant / 2);
        assertThatThrownBy(() -> requestor.requestMemoryForTask(fixture.memoryAccount()))
                .hasMessageContaining("complete JVM heap grant");
        assertThat(fixture.memoryAccount().reservedJvmHeap()).isZero();
        assertThat(arbitrator.getUsedMemory()).isEqualTo(grant / 2);
        assertThat(node.getUsedBytes()).isZero();
        arbitrator.release("foreground", grant / 2);
        requestor.requestMemoryForTask(fixture.memoryAccount());
        requestor.releaseTaskMemory(fixture.memoryAccount());
        assertThat(node.getUsedBytes()).isZero();
        assertThat(arbitrator.getUsedMemory()).isZero();
    }

    // --- Helpers ---

    @Test
    void compactionCleanupReturnsBothGrantsWhenReleaseReportingFails() {
        long bytes = 4096;
        var failure = new IllegalStateException("grant release reporting failed");
        var arbitrator = new MemoryArbitrator(2 * bytes, 0) {
            @Override
            public void release(String owner, long released) {
                super.release(owner, released);
                throw failure;
            }
        };
        var node = new org.pangrova.worker.resource.memory.RootMemoryPool("root", 2 * bytes)
                .createNodePool("node", 2 * bytes);
        var requestor = new TaskMemoryRequestor(arbitrator, 0.0);
        requestor.setNodeMemoryPool(node);
        var account = buildCompactionTaskInfo(bytes).memoryAccount();
        requestor.requestMemoryForTask(account);
        assertThat(node.getUsedBytes()).isEqualTo(bytes);
        assertThatThrownBy(() -> requestor.releaseTaskMemory(account)).isSameAs(failure);
        requestor.releaseTaskMemory(account);
        assertThat(node.getUsedBytes()).isZero();
        assertThat(node.getDoubleReleaseCount()).isZero();
        assertThat(arbitrator.getUsedMemory()).isZero();
        assertThat(account.reservedJvmHeap()).isZero();
    }

    @Test
    void compactionReleaseFailureRetiresTenantSlotAndRetainsOriginalError() {
        long bytes = 4096;
        var failure = new IllegalStateException("release notification failed");
        var arbitrator = new MemoryArbitrator(2 * bytes, 0) {
            @Override
            public void release(String owner, long released) {
                super.release(owner, released);
                throw failure;
            }
        };
        var resources = new org.pangrova.worker.resource.ResourceManager(arbitrator,
                new org.pangrova.worker.resource.thread.ThreadBudgetTracker(1, 0, 0),
                new org.pangrova.worker.resource.spill.SpillManager());
        var monitor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            var context = new TaskManagerContext(new RecordingTaskStatusReporter(),
                    new org.pangrova.worker.execution.NativeTaskExecutor(),
                    new org.pangrova.worker.task.memory.MemoryRefs(resources),
                    new TransportRefs(null, null, null), monitor);
            var requestor = new TaskMemoryRequestor(arbitrator, 0.0);
            var lifecycle = new TaskLifecycleManager(context, requestor, null);
            var quotas = new TenantExecutionQuotaEnforcer(new org.pangrova.worker.resource.tenant.TenantResourceTracker());
            lifecycle.setQuotaEnforcer(quotas);
            var task = buildCompactionTaskInfo(bytes);
            assertThat(quotas.tryReserveTask(task.taskId(), "tenant", bytes)).isTrue();
            lifecycle.reserveAdmissionResources(task);
            var unowned = new TaskDrainExecutor(null, null, null);
            assertThatThrownBy(() -> unowned.releaseTerminalTask(task)).hasMessageContaining("release authority");
            assertThatThrownBy(() -> lifecycle.releaseMemoryIfNeeded(task)).isSameAs(failure);
            assertThat(quotas.getTenantMemoryUsage("tenant")).isZero();
            assertThat(quotas.getTenantActiveQueryCount("tenant")).isZero();
            assertThat(arbitrator.getUsedMemory()).isZero();
            unowned.releaseTerminalTask(task);
            lifecycle.releaseMemoryIfNeeded(task);
        } finally {
            monitor.shutdownNow();
        }
    }

    private TaskInfo buildTaskInfo(long memoryBytes) {
        return buildTaskInfo("test-query", "test-task", memoryBytes);
    }

    private TaskInfo buildTaskInfo(String queryId, String taskId, long memoryBytes) {
        var request = org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.builder(
                        taskId, queryId, 0, 0,
                        TaskKind.TASK_KIND_READ,
                        "plan".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                .setResourceGrant(StageResourceGrant.newBuilder()
                        .setGrantId(taskId + ":grant").setNativeMemoryBytes(memoryBytes)
                        .setCpuSlots(1))
                .build();
        return new TaskInfo(taskId, SubmitTaskRequest.from(request), Instant.now());
    }

    private TaskInfo buildShuffleTaskInfo(long bufferBytes) {
        String taskId = "shuffle-task";
        String queryId = "shuffle-query";
        long memoryBytes = 32L * 1024 * 1024;
        var shuffle = org.pangrova.protocol.v2.ShuffleTaskOptions.newBuilder()
                .setSerde(org.pangrova.protocol.v2.BatchSerde.BATCH_SERDE_ARROW_BATCH)
                .setCompressionCodec("none").setBatchSize(1000).setPartitionCount(1)
                .setPersistenceMode(org.pangrova.protocol.v2.ShufflePersistenceMode
                        .SHUFFLE_PERSISTENCE_MODE_MEMORY_ONLY);
        var canonical = org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.builder(
                        taskId, queryId, 0, 0,
                        org.pangrova.protocol.v2.TaskKind.TASK_KIND_SHUFFLE_WRITE,
                        "plan".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                .setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                        .setGrantId(taskId + ":grant").setNativeMemoryBytes(memoryBytes)
                        .setShuffleBufferBytes(bufferBytes).setCpuSlots(1))
                .setExecutionOptions(org.pangrova.protocol.v2.TaskExecutionOptions
                        .newBuilder().setShuffle(shuffle));
        return new TaskInfo(taskId, SubmitTaskRequest.from(canonical.build()), Instant.now());
    }

    private static TaskInfo buildCompactionTaskInfo(long grant) {
        String digest = "a".repeat(64);
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, "1");
        var table = new TableIdentity("fixture", "physical", "warehouse", digest);
        var plan = new CompactionPlan(run, table, new TableVersionToken("fixture", "1"), digest,
                new CompactionPlan.Budget(1, 65536, 4, 4096, grant, 4, 4096));
        var group = new CompactionPlan.Group(0, new CompactionPlan.Scope(digest, digest, OptionalInt.of(0)),
                digest, "exact-input", 2, 4096, grant);
        var stage = new CompactionStage.Attempt(plan, group, UUID.randomUUID());
        var work = new CompactionStageCodec.Work(CatalogExecutionBinding.newBuilder()
                .setCatalogName("catalog").setConnectorProvider("fixture")
                .setCatalogIncarnationId(UUID.randomUUID().toString()).setCatalogRevision(1)
                .setConfigurationFingerprint(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[]{1}))
                .build(), "schema", "table", 0, stage);
        var taskId = "compact-" + stage.attemptId();
        var request = org.pangrova.protocol.v2.TaskRequest.newBuilder()
                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                .setTaskKind(TaskKind.TASK_KIND_COMPACT_STAGE)
                .setAttempt(org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setTaskId(taskId)
                        .setQueryOrJobId(run.runId().toString()).setPlanEpoch(1).setControlEpoch(1).setFencingToken(1)
                        .setExecutionOwner(org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                                .setOwnerId("leader").setOwnerIncarnation("instance").setFencingToken(1))
                        .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                                .setAdmissionDomainId(UUID.randomUUID().toString())
                                .setIncarnationId(UUID.randomUUID().toString())))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId(taskId + ":grant").setCpuSlots(1)
                        .setJvmHeapBytes(grant).setObjectStoreReadBytes(4096).setObjectStoreWriteBytes(4096))
                .setSecurity(org.pangrova.protocol.v2.SecurityContext.newBuilder()
                        .setTenantId("tenant").setPrincipal("actor"))
                .setCompactionStage(CompactionStageCodec.encode(work))
                .setDeadlineEpochMs(Instant.now().plusSeconds(60).toEpochMilli()).build();
        return new TaskInfo(taskId, SubmitTaskRequest.from(request), Instant.now());
    }
}
