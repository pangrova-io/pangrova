package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.query.runtime.QueryManager.RetainedHistoryAction;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.StagePartitionDispatcher;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.task.TaskCancelRetrier;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.lifecycle.QueryStateMachine;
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
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadLease;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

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
    void historyFingerprintBindsTheExactPurposeAndPublishedManifest() {
        var key = new TrainingDatasetLifecycleStore.Key(new TrainingDatasetId("tenant", "lake", "raw", "events"), 1);
        String enrollment = "0".repeat(64);
        assertThat(TrainingDatasetReadService.historyFingerprint(RetainedHistoryAction.ENROLL, key, enrollment))
                .isEqualTo("9fe16b830296eafa9bb2cd674148fa7532278b00f40518caee2f9586d2b9ae1f");
        assertThat(TrainingDatasetReadService.historyFingerprint(RetainedHistoryAction.MERGE, key, MANIFEST))
                .isEqualTo("0414763b284603e134ea52368388f04e0a962a336611cf37a1ead4835d471f92");
        assertThat(TrainingDatasetReadService.historyFingerprint(RetainedHistoryAction.STAGE, key, MANIFEST))
                .isEqualTo("90666d5a75aeb03c2d9ab32760dd071e2d16c5a03ae7988bfc645cd074a1ea26");
        assertThat(TrainingDatasetReadService.historyFingerprint(RetainedHistoryAction.SUCCESSOR, key, MANIFEST))
                .isEqualTo("2608de18d92e84f782e89a6d01ac47b13524db3f883ddc1dd415f34ea94332df");
        assertThatThrownBy(() -> TrainingDatasetReadService.historyFingerprint(
                RetainedHistoryAction.MERGE, key, enrollment)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TrainingDatasetReadService.historyFingerprint(
                RetainedHistoryAction.ENROLL, key, MANIFEST)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void successfulNativeCompletionBeforeHttpAckStillPublishesItsHeldFlightResult() {
        var read = new DirectReadFixture();
        read.finish();
        assertThat(read.issued.acknowledgement()).isNotDone();
        assertThat(read.query.getState()).isEqualTo(QueryState.SCHEDULING);
        assertThat(read.query.resultEndpointReady()).isNotDone();

        var original = read.acknowledge();
        var outcome = original.admit(read.query, () -> read.stillHeld(original), () -> true);
        assertThat(outcome.resultEndpoint()).isEqualTo(read.endpoint);
        read.publish(outcome.resultEndpoint());
        assertThat(read.query.getState()).isEqualTo(QueryState.FINISHED);
        assertThat(read.query.status().endpoint()).isEqualTo(read.endpoint);
        assertThat(read.tracker.executionDrainReceipt("bounded-read-task")).isEmpty();
        assertThat(read.stillHeld(original)).isTrue();
        var deadline = Instant.ofEpochMilli(read.issued.request().taskRequest().getDeadlineEpochMs());
        assertThat(original.stillHeld(read.endpoint, read.tracker::retainsDirectReadResult, deadline)).isFalse();

        read.release();
        assertThat(read.stillHeld(original)).isFalse();
        assertThatThrownBy(() -> original.admit(read.query, () -> read.stillHeld(original), () -> true))
                .hasMessageContaining("exact Flight result");
    }

    @Test
    void acknowledgementBeforeNativeCompletionUsesTheSameOwnedFlightResult() {
        var read = new DirectReadFixture();
        var original = read.acknowledge();
        var outcome = original.admit(read.query, () -> read.stillHeld(original), () -> true);
        read.publish(outcome.resultEndpoint());
        assertThat(read.query.getState()).isEqualTo(QueryState.RUNNING);

        read.finish();
        assertThat(read.query.getState()).isEqualTo(QueryState.FINISHED);
        assertThat(read.query.status().endpoint()).isEqualTo(read.endpoint);
    }

    @Test
    void normalCloseBeforeAckCannotActivateOrReopenTheRetainedFlightResult() {
        var read = new DirectReadFixture();
        read.finish();
        assertThat(read.query.tryTransition(QueryState.CANCELLED)).isTrue();
        var original = read.acknowledge();
        var activations = new AtomicInteger();

        assertThatThrownBy(() -> original.admit(read.query, () -> read.stillHeld(original),
                () -> activations.incrementAndGet() > 0)).hasMessageContaining("no longer available");
        assertThat(activations).hasValue(0);
        assertThat(read.query.getState()).isEqualTo(QueryState.CANCELLED);
    }

    @Test
    void exactLeaseClosureOrNativeReleaseDuringActivationCannotReturnFlight() {
        var read = new DirectReadFixture();
        read.finish();
        var original = read.acknowledge();
        assertThatThrownBy(() -> original.admit(read.query, () -> read.stillHeld(original), () -> false))
                .hasMessageContaining("original prepared lease");
        assertThatThrownBy(() -> original.admit(read.query, () -> read.stillHeld(original), () -> {
            read.release();
            return true;
        })).hasMessageContaining("exact Flight result");
    }

    @Test
    void explicitCloseAndReconcilerQueueOneOriginalFinishedResultAndWaitForItsDrain() {
        var read = new DirectReadFixture();
        read.finish();
        var result = read.acknowledge();
        var outcome = result.admit(read.query, () -> read.stillHeld(result), () -> true);
        read.publish(outcome.resultEndpoint());
        var task = read.issued.request().taskRequest();
        var owner = task.getAttempt().getExecutionOwner();
        var request = TrainingDatasetLifecycleStore.ReadRequest.snapshot(REQUEST.key(), MANIFEST,
                task.getSecurity().getPrincipal(), task.getAttempt().getQueryOrJobId(), REQUEST.columns(),
                owner.getOwnerId(),
                owner.getOwnerIncarnation(), owner.getFencingToken(), Instant.ofEpochMilli(task.getDeadlineEpochMs()));
        var closing = new ReadLease(request, null, TrainingDatasetReadState.CLOSING);
        var active = new ReadLease(request, null, TrainingDatasetReadState.ACTIVE);
        var sends = new AtomicInteger();
        var confirmed = new AtomicInteger();
        var receipt = read.releaseReceipt();
        read.tracker.addExecutionDrainListener(observed -> {
            assertThat(observed).isEqualTo(receipt);
            confirmed.incrementAndGet();
        });
        var retrier = new TaskCancelRetrier(new TaskDispatcher() {
            @Override public DispatchResult dispatch(SubmitTaskRequest issued, WorkerInfo worker) {
                throw new AssertionError("Finishing a Dataset read must not submit another task");
            }

            @Override public SchedulerCancelResult cancelTask(SubmitTaskRequest issued, String host, int port) {
                assertThat(issued).isEqualTo(read.issued.request());
                assertThat(host).isEqualTo(read.worker.host());
                assertThat(port).isEqualTo(read.worker.httpPort());
                return sends.incrementAndGet() == 1 ? SchedulerCancelResult.pending()
                        : SchedulerCancelResult.drained(receipt);
            }
        }, read.tracker);

        result.releaseIfClosed(active, request, ignored -> true, retrier::requestDirectReadRelease);
        result.releaseIfClosed(closing, request, ignored -> false, retrier::requestDirectReadRelease);
        assertThat(retrier.pendingCount()).isZero();

        Runnable observeClose = () -> result.releaseIfClosed(closing, request,
                ignored -> read.query.getState() == QueryState.FINISHED, retrier::requestDirectReadRelease);
        observeClose.run();
        observeClose.run();
        assertThat(retrier.pendingCount()).isOne();
        assertThat(sends).hasValue(0);
        assertThat(retrier.retryPendingCancels()).isZero();
        assertThat(retrier.pendingCount()).isOne();
        assertThat(confirmed).hasValue(0);
        assertThat(read.stillHeld(result)).isTrue();

        observeClose.run();
        assertThat(retrier.retryPendingCancels()).isOne();
        assertThat(retrier.pendingCount()).isZero();
        assertThat(confirmed).hasValue(1);
        assertThat(read.tracker.executionDrainReceipt(task.getAttempt().getTaskId())).contains(receipt);

        observeClose.run();
        assertThat(retrier.retryPendingCancels()).isZero();
        assertThat(sends).hasValue(2);
    }

    private static final class DirectReadFixture {
        private static final String READ_ID = "bounded-read";
        private static final String TASK_ID = "bounded-read-task";
        private final CoordinatorTaskTracker tracker = new CoordinatorTaskTracker();
        private final WorkerInfo worker = TestWorkerInfoBuilder.active("worker-result", "localhost", 8080, 8081);
        private final ResultEndpoint endpoint = new ResultEndpoint("localhost", 8081, "normal-ticket", "grpc");
        private final CompletableFuture<DispatchResult> response = new CompletableFuture<>();
        private final QueryStateMachine query = new QueryStateMachine();
        private final StagePartitionDispatcher.Issued issued;

        private DirectReadFixture() {
            TaskDispatcher transport = new TaskDispatcher() {
                @Override public DispatchResult dispatch(SubmitTaskRequest request, WorkerInfo target) {
                    throw new AssertionError("Expected ordinary asynchronous dispatch");
                }

                @Override public CompletableFuture<DispatchResult> dispatchAsync(
                        SubmitTaskRequest request, WorkerInfo target) {
                    return response;
                }
            };
            var task = SubmitTaskRequest.from(CanonicalTaskRequestTestFixture.builder(TASK_ID, READ_ID,
                            0, 0, TaskKind.TASK_KIND_READ, new byte[] {1})
                    .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("read")
                            .setCpuSlots(1).setNativeMemoryBytes(1024))
                    .setExecutionOptions(TaskExecutionOptions.newBuilder().setDirectResultOutput(true))
                    .setDeadlineEpochMs(System.currentTimeMillis() + 10_000).build());
            query.tryTransition(QueryState.PLANNING);
            query.tryTransition(QueryState.SCHEDULING);
            query.markReadOnlyTaskExecution();
            query.requireStreamResultBeforeFinish();
            issued = new StagePartitionDispatcher(transport, new DispatchCanceller(transport, tracker), request -> request)
                    .dispatch(task, worker);
        }

        private void finish() {
            assertThat(tracker.updateTaskState(READ_ID, TASK_ID, "FINISHED")).isTrue();
            if (!query.deferStreamCompletion()) query.toFinisher().run();
        }

        private void publish(ResultEndpoint acknowledged) {
            query.setResultEndpoint(acknowledged);
            if (query.takeDeferredStreamCompletion()) query.toFinisher().run();
        }

        private TrainingDatasetReadService.DirectReadResult acknowledge() {
            response.complete(new DispatchResult(worker.host(), TASK_ID, endpoint, worker.workerId()));
            return TrainingDatasetReadService.DirectReadResult.require(
                    issued.request(), worker, issued.acknowledgement().join());
        }

        private boolean stillHeld(TrainingDatasetReadService.DirectReadResult result) {
            return result.stillHeld(endpoint, tracker::retainsDirectReadResult, Instant.now());
        }

        private void release() {
            tracker.recordExecutionDrain(issued.request(), releaseReceipt());
        }

        private TaskReport releaseReceipt() {
            return TaskReport.newBuilder().setAttempt(issued.request().taskRequest().getAttempt())
                    .setState(TaskState.TASK_STATE_FINISHED)
                    .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                    .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
        }
    }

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
    void ossFlightSelectsOnlyItsOwnSignedWorkerWithoutRestQualification() {
        var restWorker = TestWorkerInfoBuilder.active("rest", "host-rest", 8080, 9090);
        var flightWorker = TestWorkerInfoBuilder.active("flight", "host-flight", 8081, 9091);
        String inventory = org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                flightWorker.capabilityInventory().toByteArray());
        var flight = new TrainingDatasetReadService.BlobFlightRole("flight", "a".repeat(64), inventory);
        var s3 = new TrainingDatasetReadService.BlobFlightRole("rest", "b".repeat(64), inventory);
        var grantChecks = new java.util.ArrayList<WorkerInfo>();
        var selector = new WorkerSelector() {
            @Override public WorkerInfo select(String tenant) {
                throw new AssertionError("Blob admission must use the independently qualified Worker");
            }

            @Override public WorkerInfo selectMatching(String tenant,
                    java.util.function.Predicate<WorkerInfo> requirement) {
                assertThat(tenant).isEqualTo("tenant");
                return List.of(restWorker, flightWorker).stream().filter(requirement).findFirst().orElseThrow();
            }

            @Override public StageResourceGrant computeResourceLimit(int parallelism, int stages, WorkerInfo worker) {
                grantChecks.add(worker);
                return StageResourceGrant.newBuilder().setCpuSlots(1).setNativeMemoryBytes(64).setShuffleBufferBytes(4)
                        .setObjectStoreReadBytes(
                                org.pangrova.protocol.catalog.NativeLanceBlobCodec.MAX_OBJECT_READ_BYTES).build();
            }
        };
        var admitted = TrainingDatasetReadService.requireBlobFlightRole(true, Optional.of(flight), Optional.of(s3));
        assertThat(TrainingDatasetReadService.selectBlobFlightCandidate(selector, "tenant", admitted, ignored -> true))
                .isSameAs(flightWorker);
        assertThat(grantChecks).containsExactly(flightWorker);
        assertThatThrownBy(() -> TrainingDatasetReadService.requireBlobFlightRole(true, Optional.empty(),
                Optional.of(s3))).hasMessageContaining("own Blob Flight qualification");
        assertThat(TrainingDatasetReadService.requireBlobFlightRole(false, Optional.empty(), Optional.of(s3)))
                .isEqualTo(s3);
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
