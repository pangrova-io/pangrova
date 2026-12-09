package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.scheduler.placement.DefaultWorkerSelector;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;
import org.pangrova.scheduler.api.resource.SpillBudget;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.CapabilityDescriptor;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetReadServiceTest {
    private static final String MANIFEST = "a".repeat(64);
    private static final TrainingDatasetLifecycleStore.ReadRequest REQUEST =
            new TrainingDatasetLifecycleStore.ReadRequest(new TrainingDatasetLifecycleStore.Key(
                    new TrainingDatasetId("tenant", "cat", "db", "dataset"), 1), MANIFEST, "trainer", "read",
                    0, 10, List.of("id"), "worker", "worker-incarnation", "owner", "owner-incarnation",
                    43, Instant.parse("2026-01-01T01:00:00Z"));
    private static final TaskAttemptId ATTEMPT = TaskAttemptId.newBuilder().setQueryOrJobId("read")
            .setTaskId("task").setPlanEpoch(1).setFencingToken(TaskAttemptDescriptor.of(1, 0).fencingToken())
            .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                    .setOwnerIncarnation("owner-incarnation").setFencingToken(43))
            .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                    .setAdmissionDomainId("worker-domain").setIncarnationId("worker-incarnation")).build();

    @Test
    void acceptedPhysicalDrainHasExactPriorOwnerAndWorkerNotMerelyLogicalFinish() {
        var status = TaskReport.newBuilder().setAttempt(ATTEMPT).setState(TaskState.TASK_STATE_FINISHED).build();
        assertThatThrownBy(() -> TrainingDatasetReadService.verifyDrain(REQUEST, status))
                .isInstanceOf(IllegalStateException.class);
        var drained = status.toBuilder().setExecutionDrainState(
                ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
        assertThatCode(() -> TrainingDatasetReadService.verifyDrain(REQUEST, drained)).doesNotThrowAnyException();
        var stale = drained.toBuilder().setAttempt(ATTEMPT.toBuilder().setExecutionOwner(
                ATTEMPT.getExecutionOwner().toBuilder().setOwnerIncarnation("replacement"))).build();
        assertThatThrownBy(() -> TrainingDatasetReadService.verifyDrain(REQUEST, stale))
                .isInstanceOf(IllegalStateException.class);
        var replacement = drained.toBuilder().setAttempt(ATTEMPT.toBuilder().setWorkerExecutionIdentity(
                ATTEMPT.getWorkerExecutionIdentity().toBuilder().setIncarnationId("replacement"))).build();
        assertThatThrownBy(() -> TrainingDatasetReadService.verifyDrain(REQUEST, replacement))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> TrainingDatasetReadService.verifyDrain(REQUEST, drained.toBuilder()
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void pageWorkerAdmissionRequiresExactCapabilitiesAndReportedCacheCeiling() {
        long bytes = 64L * 1024 * 1024;
        var inventory = CapabilityInventory.newBuilder().addCapabilities(CapabilityDescriptor.newBuilder()
                        .setRef(BuiltInCapabilityCatalog.tabularExportPlanRef())
                        .addSupportedArtifactFormats(BuiltInCapabilityCatalog.tabularExportFormat()))
                .addCapabilities(CapabilityDescriptor.newBuilder()
                        .setRef(BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef()));
        assertThat(TrainingDatasetReadService.canReadPage(inventory.build(), bytes)).isFalse();
        assertThat(TrainingDatasetReadService.canReadPage(inventory.setImmutableArtifactCacheCapacityBytes(bytes - 1)
                .build(), bytes)).isFalse();
        assertThat(TrainingDatasetReadService.canReadPage(inventory.setImmutableArtifactCacheCapacityBytes(bytes)
                .build(), bytes)).isTrue();
        assertThat(TrainingDatasetReadService.canReadPage(inventory.clearCapabilities().build(), bytes)).isFalse();
    }

    @Test
    void pageFitRequiresARealCpuSlotBothMemoryPoolsAndEnoughReadBudget() {
        var grant = StageResourceGrant.newBuilder().setCpuSlots(1).setNativeMemoryBytes(1).setShuffleBufferBytes(1)
                .setObjectStoreReadBytes(7);
        assertThat(DatasetReadPageTasks.fitsPage(grant.build(), 7)).isTrue();
        assertThat(DatasetReadPageTasks.fitsPage(grant.build(), 8)).isFalse();
        assertThat(DatasetReadPageTasks.fitsPage(grant.clone().clearCpuSlots().build(), 7)).isFalse();
        assertThat(DatasetReadPageTasks.fitsPage(grant.clone().clearNativeMemoryBytes().build(), 7)).isFalse();
        assertThat(DatasetReadPageTasks.fitsPage(grant.clone().clearShuffleBufferBytes().build(), 7)).isFalse();
    }

    @Test
    void physicalPageSelectsAWorkerWithEnoughReadBudgetBeforeApplyingLoadRanking() {
        long mib = 1024L * 1024;
        var workers = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
        workers.registerWorker(TestWorkerInfoBuilder.withMetrics("idle", "host-a", 8080, 9090, 0, 0, 64 * mib, 1));
        workers.registerWorker(TestWorkerInfoBuilder.withMetrics("busy", "host-b", 8080, 9090, .5, 1, 512 * mib, 1));
        var selector = new DefaultWorkerSelector(workers,
                new TaskScheduler(new LoadBalancedStrategy(), tenant -> Optional.empty()), null, new SpillBudget(100))
                .bindStagePlacement("tenant");
        var chosen = TrainingDatasetReadService.selectPageWorker(selector, "tenant", 128 * mib,
                PhysicalLocatorPagePlan::supportsPage);
        assertThat(chosen.worker().workerId()).isEqualTo("busy");
        assertThat(chosen.grant().getObjectStoreReadBytes()).isGreaterThanOrEqualTo(128 * mib);
        assertThat(chosen.grant().getCpuSlots()).isOne();
        assertThat(chosen.grant().getObjectStoreWriteBytes()).isZero();
        assertThatThrownBy(() -> TrainingDatasetReadService.selectPageWorker(selector, "tenant", 513 * mib,
                PhysicalLocatorPagePlan::supportsPage)).isInstanceOf(NoAvailableWorkerException.class);
    }

    @Test
    void physicalPageRechecksSelectedGrantBeforeIssuance() {
        var selected = TestWorkerInfoBuilder.active("worker", "host", 8080, 9090);
        var selector = new WorkerSelector() {
            private long readAllowance = 8;

            @Override public WorkerInfo select(String tenant) { return selected; }

            @Override public StageResourceGrant computeResourceLimit(int parallelism, int stages, WorkerInfo worker) {
                assertThat(worker).isSameAs(selected);
                return StageResourceGrant.newBuilder().setCpuSlots(1).setNativeMemoryBytes(64).setShuffleBufferBytes(4)
                        .setObjectStoreReadBytes(readAllowance--).build();
            }
        };
        assertThatThrownBy(() -> TrainingDatasetReadService.selectPageWorker(selector, "tenant", 8,
                PhysicalLocatorPagePlan::supportsPage)).isInstanceOf(NoAvailableWorkerException.class)
                .hasMessageContaining("no longer fits");
    }

    @Test
    void physicalPageUsesAnAvailableAlternativeBeforeIssuingTheSameGrant() {
        var first = TestWorkerInfoBuilder.active("first", "host-one", 8080, 9090);
        var second = TestWorkerInfoBuilder.active("second", "host-two", 8081, 9091);
        var checks = new java.util.HashMap<String, Integer>();
        var selections = new java.util.ArrayList<String>();
        var selector = new WorkerSelector() {
            @Override public WorkerInfo select(String tenant) {
                return selectMatching(tenant, candidate -> true);
            }

            @Override public WorkerInfo selectMatching(String tenant,
                    java.util.function.Predicate<WorkerInfo> requirement) {
                assertThat(tenant).isEqualTo("tenant");
                var selected = List.of(first, second).stream().filter(requirement).findFirst().orElseThrow(
                        () -> new NoAvailableWorkerException("No ordinary page Worker"));
                selections.add(selected.workerId());
                return selected;
            }

            @Override public StageResourceGrant computeResourceLimit(int parallelism, int stages, WorkerInfo worker) {
                assertThat(parallelism).isOne();
                assertThat(stages).isOne();
                int observation = checks.merge(worker.workerId(), 1, Integer::sum);
                long allowance = worker == first && observation == 2 ? 4 : 8;
                return StageResourceGrant.newBuilder().setCpuSlots(2).setNativeMemoryBytes(64)
                        .setShuffleBufferBytes(4).setObjectStoreReadBytes(allowance).setObjectStoreWriteBytes(7).build();
            }
        };
        var chosen = TrainingDatasetReadService.selectPageWorker(selector, "tenant", 8,
                PhysicalLocatorPagePlan::supportsPage);
        assertThat(selections).containsExactly("first", "second");
        assertThat(checks).containsEntry("first", 2).containsEntry("second", 2);
        assertThat(chosen.worker()).isSameAs(second);
        assertThat(chosen.grant().getCpuSlots()).isOne();
        assertThat(chosen.grant().getObjectStoreReadBytes()).isEqualTo(8);
        assertThat(chosen.grant().getObjectStoreWriteBytes()).isZero();
    }

    @Test
    void physicalReceiptRetainsTheExactActivatedReadAndPageScope() {
        var now = REQUEST.expiresAt();
        var lease = TrainingDatasetLifecycleStore.ReadRequest.snapshot(REQUEST.key(), MANIFEST, REQUEST.principal(),
                REQUEST.readId(), REQUEST.columns(), REQUEST.ownerId(), REQUEST.ownerIncarnation(),
                REQUEST.ownerFence(), now);
        var checkpoint = new DatasetPhysicalSplitPlan.Checkpoint("b".repeat(64), "c".repeat(64), 7);
        var scope = TrainingDatasetReadService.PhysicalPageScope.of(lease, "d".repeat(64), checkpoint, 64);
        var endpoint = new org.pangrova.common.client.result.ResultEndpoint("worker", 9000, "ticket", "grpc");
        var opened = new TrainingDatasetReadService.OpenedSnapshot(MANIFEST, REQUEST.readId(), endpoint,
                now.toEpochMilli());
        var receipt = scope.receipt(opened, lease);
        assertThat(receipt.read()).isEqualTo(opened);
        assertThat(receipt.scope().checkpointToken()).isEqualTo(checkpoint.token());
        assertThat(receipt.scope().schemaSha256()).isEqualTo("d".repeat(64));
        assertThat(receipt.scope().columns()).containsExactlyElementsOf(REQUEST.columns());
        assertThat(receipt.scope().maxRows()).isEqualTo(64);
        assertThat(receipt.scope().version()).isEqualTo(REQUEST.key().version());
    }

    @Test
    void projectedPhysicalReceiptKeepsOrdinaryFullLeaseAndChosenResultOrder() {
        var lease = TrainingDatasetLifecycleStore.ReadRequest.snapshot(REQUEST.key(), MANIFEST, REQUEST.principal(),
                REQUEST.readId(), List.of("id", "image", "text"), REQUEST.ownerId(), REQUEST.ownerIncarnation(),
                REQUEST.ownerFence(), REQUEST.expiresAt());
        var checkpoint = new DatasetPhysicalSplitPlan.Checkpoint("b".repeat(64), "c".repeat(64), 7);
        var scope = TrainingDatasetReadService.PhysicalPageScope.of(lease, "d".repeat(64), checkpoint, 64,
                List.of("text", "id"));
        var endpoint = new org.pangrova.common.client.result.ResultEndpoint("worker", 9000, "ticket", "grpc");
        var opened = new TrainingDatasetReadService.OpenedSnapshot(MANIFEST, REQUEST.readId(), endpoint,
                REQUEST.expiresAt().toEpochMilli());
        assertThat(scope.receipt(opened, lease).scope().columns()).containsExactly("text", "id");
        assertThat(lease.columns()).containsExactly("id", "image", "text");
    }

    @Test
    void physicalDiscoveryKeepsExactCanonicalMemberAndContinuationIdentities() {
        String plan = "b".repeat(64);
        String firstMember = "c".repeat(64);
        String lastMember = "d".repeat(64);
        var first = new DatasetPhysicalSplitPlan.Checkpoint(plan, firstMember, -1);
        var second = new DatasetPhysicalSplitPlan.Checkpoint(plan, lastMember, -1);
        var member = new TrainingDatasetReadService.PhysicalMember(MANIFEST, plan, first.token(), false);
        var page = new TrainingDatasetReadService.PhysicalMemberPage(
                MANIFEST, plan, List.of(first.token(), second.token()), lastMember);
        assertThat(member.checkpointToken()).isEqualTo(first.token());
        assertThat(page.checkpointTokens()).containsExactly(first.token(), second.token());
        assertThat(page.nextMemberId()).isEqualTo(lastMember);
        assertThat(new TrainingDatasetReadService.PhysicalMember(MANIFEST, plan, null, true).complete()).isTrue();
        assertThat(new TrainingDatasetReadService.PhysicalMemberPage(
                MANIFEST, plan, List.of(), null).checkpointTokens()).isEmpty();
    }

    @Test
    void immutableRangeRejectsLatestAliasUnknownSplitOrEmptyProjection() {
        assertThatCode(() -> new TrainingDatasetReadService.Range("cat", "db", "dataset", 1, MANIFEST,
                "all", 0, TrainingDatasetLifecycleStore.ORDER_VERSION, 0, 10, List.of("id")))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> new TrainingDatasetReadService.Range("cat", "db", "dataset", 0, MANIFEST,
                "all", 0, TrainingDatasetLifecycleStore.ORDER_VERSION, 0, 10, List.of("id")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrainingDatasetReadService.Range("cat", "db", "dataset", 1, MANIFEST,
                "train", 0, TrainingDatasetLifecycleStore.ORDER_VERSION, 0, 10, List.of("id")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrainingDatasetReadService.Range("cat", "db", "dataset", 1, MANIFEST,
                "all", 0, TrainingDatasetLifecycleStore.ORDER_VERSION, 0, 10, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
