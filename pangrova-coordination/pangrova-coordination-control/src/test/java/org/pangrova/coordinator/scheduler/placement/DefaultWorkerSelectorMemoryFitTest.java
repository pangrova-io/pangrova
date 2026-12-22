package org.pangrova.coordinator.scheduler.placement;

import org.pangrova.coordinator.exception.CohortCapacityPendingException;

import org.pangrova.scheduler.api.resource.SpillBudget;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.coordination.api.heartbeat.CacheCatalogSummary;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression for the fit-filter bypass in {@link DefaultWorkerSelector}: select/selectExcluding
 * previously passed a {@code 0L} estimate, which made {@code TaskScheduler.isMemoryAcceptable}
 * fall through to the pressure-only heuristic and admit workers that cannot hold even a minimal
 * task. The selector now passes the {@code MIN_TASK_MEMORY_BYTES} (64MB) floor so under-provisioned
 * workers are excluded.
 */
class DefaultWorkerSelectorMemoryFitTest {
    @org.junit.jupiter.api.Test
    void sdkHeapComesFromTheWriterBudgetAndKeepsTheOutputQueue() {
        var limit = TaskMemoryGrant.serializedOutput(128L << 20).setCandidateBytes(80L << 20).build();
        var writer = TaskMemoryGrant.forWrite(limit, 68L << 20, 256L << 20);
        assertThat(writer.getJvmHeapBytes()).isEqualTo(68L << 20);
        assertThat(writer.getNativeMemoryBytes()).isEqualTo(28L << 20);
        assertThat(writer.getCandidateBytes()).isEqualTo(28L << 20);
        assertThat(writer.getShuffleBufferBytes()).isEqualTo(32L << 20);
        assertThat(TaskMemoryGrant.totalBytes(writer)).isEqualTo(TaskMemoryGrant.totalBytes(limit));
        assertThat(TaskMemoryGrant.forWrite(writer, 68L << 20, 256L << 20)).isEqualTo(writer);
        assertThatThrownBy(() -> TaskMemoryGrant.forWrite(limit, 96L << 20, 256L << 20))
                .isInstanceOf(IllegalArgumentException.class);
    }


    private static final long MIN_TASK_MEMORY_BYTES = 64L * 1024 * 1024;

    @Test
    void selectExcludesWorkerBelowMinTaskMemoryFloor() {
        WorkerManager wm = buildWorkerManager();
        // Available memory below the 64MB floor: must be excluded even though pressure is NONE.
        wm.registerWorker(worker("tiny", MIN_TASK_MEMORY_BYTES - 1));
        DefaultWorkerSelector selector = newSelector(wm);

        assertThatThrownBy(() -> selector.select(null))
                .isInstanceOf(NoAvailableWorkerException.class);
    }

    @Test
    void selectAdmitsWorkerAtOrAboveFloor() {
        WorkerManager wm = buildWorkerManager();
        wm.registerWorker(worker("ok", MIN_TASK_MEMORY_BYTES));
        DefaultWorkerSelector selector = newSelector(wm);

        WorkerInfo chosen = selector.select(null);

        assertThat(chosen.workerId()).isEqualTo("ok");
    }

    @Test
    void capabilityFilterRetainsMemoryAdmissionAndFindsAnotherEligibleWorker() {
        WorkerManager wm = buildWorkerManager();
        wm.registerWorker(worker("incompatible", MIN_TASK_MEMORY_BYTES * 2));
        wm.registerWorker(worker("tiny-compatible", MIN_TASK_MEMORY_BYTES - 1));
        wm.registerWorker(worker("compatible", MIN_TASK_MEMORY_BYTES));
        var selector = newSelector(wm);
        assertThat(selector.selectMatching(null, candidate -> !candidate.workerId().equals("incompatible"))
                .workerId()).isEqualTo("compatible");
        assertThatThrownBy(() -> selector.selectMatching(
                null, candidate -> candidate.workerId().equals("tiny-compatible")))
                .isInstanceOf(NoAvailableWorkerException.class);
    }

    @Test
    void exactReadCohortUsesBothQualifiedSlotsWithoutBorrowingUnqualifiedCapacity() {
        var manager = buildWorkerManager();
        var first = worker("qualified-a", MIN_TASK_MEMORY_BYTES);
        var second = worker("qualified-b", MIN_TASK_MEMORY_BYTES, null, false, 0, 0.7);
        manager.registerWorker(first);
        manager.registerWorker(second);
        manager.registerWorker(worker("unqualified", MIN_TASK_MEMORY_BYTES * 16));
        var selector = newSelector(manager).bindStagePlacement(null);
        var qualified = java.util.Set.of(first.workerExecutionIdentity(), second.workerExecutionIdentity());
        Predicate<WorkerInfo> contract = worker -> qualified.contains(worker.workerExecutionIdentity());
        // The former path picked the same highest-ranked live Worker twice, before either issue.
        assertThat(selector.selectMatching(null, contract).workerExecutionIdentity())
                .isEqualTo(first.workerExecutionIdentity());
        assertThat(selector.selectMatching(null, contract).workerExecutionIdentity())
                .isEqualTo(first.workerExecutionIdentity());
        Map<WorkerExecutionIdentity, Integer> assigned = new HashMap<>();
        Map<WorkerExecutionIdentity, Double> work = new HashMap<>();
        for (int partition = 0; partition < 2; partition++) {
            var chosen = selector.selectMatchingCohortWorker(null, List.of(), List.of(), 1, work, assigned, contract);
            assigned.merge(chosen.workerExecutionIdentity(), 1, Integer::sum);
            work.merge(chosen.workerExecutionIdentity(), 1.0, Double::sum);
        }
        assertThat(assigned).containsOnlyKeys(first.workerExecutionIdentity(), second.workerExecutionIdentity());
        assertThat(assigned.values()).containsExactlyInAnyOrder(1, 1);
        assertThatThrownBy(() -> selector.selectMatchingCohortWorker(
                null, List.of(), List.of(), 1, work, assigned, contract))
                .isInstanceOf(NoAvailableWorkerException.class);
        assertThatThrownBy(() -> selector.selectMatchingScanWorker(
                null, List.of(), List.of(), 1, work, ignored -> false))
                .isInstanceOf(NoAvailableWorkerException.class);
    }

    @Test
    void selectExcludingAppliesMemoryFloorToo() {
        WorkerManager wm = buildWorkerManager();
        wm.registerWorker(worker("tiny", MIN_TASK_MEMORY_BYTES - 1));
        DefaultWorkerSelector selector = newSelector(wm);

        assertThatThrownBy(() -> selector.selectExcluding(null, "some-other-worker"))
                .isInstanceOf(NoAvailableWorkerException.class);
    }

    @Test
    void registeredWorkerWithoutResourceHeartbeatDoesNotInflateStageCapacity() {
        WorkerManager wm = buildWorkerManager();
        wm.registerWorker(worker("ready", 2L * 1024 * 1024 * 1024));
        wm.registerWorker(worker("registered-only", 0));
        DefaultWorkerSelector selector = newSelector(wm);

        assertThat(wm.getActiveWorkers()).hasSize(2);
        assertThat(selector.activeWorkerCount()).isEqualTo(1);
        var grant = selector.computeResourceLimit(1, 1, wm.getWorker("ready"));
        assertThat(grant.getNativeMemoryBytes() + grant.getShuffleBufferBytes())
                .isEqualTo(2L * 1024 * 1024 * 1024);
        assertThat(grant.getShuffleBufferBytes()).isEqualTo(32L * 1024 * 1024);
    }

    @Test
    void resourceGrantFitsTheExactSelectedWorker() {
        WorkerManager wm = buildWorkerManager();
        wm.registerWorker(worker("large", 2L * 1024 * 1024 * 1024));
        wm.registerWorker(worker("small", 512L * 1024 * 1024));
        DefaultWorkerSelector selector = newSelector(wm);

        var small = selector.computeResourceLimit(1, 1, wm.getWorker("small"));
        var large = selector.computeResourceLimit(1, 1, wm.getWorker("large"));
        assertThat(small.getNativeMemoryBytes() + small.getShuffleBufferBytes())
                .isEqualTo(512L * 1024 * 1024);
        assertThat(large.getNativeMemoryBytes() + large.getShuffleBufferBytes())
                .isEqualTo(2L * 1024 * 1024 * 1024);
    }

    @Test
    void completeCohortGrantsFitEachHeterogeneousTarget() {
        var manager = buildWorkerManager();
        long mib = 1024L * 1024;
        manager.registerWorker(worker("large", 2048 * mib));
        manager.registerWorker(worker("small", 512 * mib));
        var selector = new DefaultWorkerSelector(manager,
                new TaskScheduler(new LoadBalancedStrategy(), tenant -> Optional.of("default")),
                null, new SpillBudget(0L), null, ignored -> 0,
                worker -> worker.workerId().equals("small") ? 128 * mib : 0).bindStagePlacement("tenant");
        Map<WorkerExecutionIdentity, Integer> assigned = new HashMap<>();
        Map<WorkerExecutionIdentity, Double> work = new HashMap<>();
        for (int partition = 0; partition < 8; partition++) {
            var target = selector.selectCohortWorker("tenant", List.of(), List.of(), 1, work, assigned);
            assigned.merge(target.workerExecutionIdentity(), 1, Integer::sum);
            work.merge(target.workerExecutionIdentity(), 1.0, Double::sum);
        }
        assertThat(assigned).hasSize(2);
        assertThat(assigned.values()).containsExactlyInAnyOrder(4, 4);
        for (var worker : manager.getActiveWorkers()) {
            int count = assigned.get(worker.workerExecutionIdentity());
            var grant = selector.computeCohortResourceLimit(8, 1, worker, count);
            long total = grant.getNativeMemoryBytes() + grant.getShuffleBufferBytes();
            assertThat(total).isGreaterThanOrEqualTo(MIN_TASK_MEMORY_BYTES);
            assertThat(total * count).isLessThanOrEqualTo(worker.availableMemoryBytes()
                    - (worker.workerId().equals("small") ? 128 * mib : 0));
            assertThat(grant.getNativeMemoryBytes()).isPositive();
            assertThat(grant.getShuffleBufferBytes()).isPositive();
        }
        var small = manager.getWorker("small");
        var oldSizing = selector.computeResourceLimit(8, 1, small);
        assertThat((oldSizing.getNativeMemoryBytes() + oldSizing.getShuffleBufferBytes()) * 4)
                .as("the former whole-cluster per-task estimate oversubscribes this target")
                .isGreaterThan(small.availableMemoryBytes());
    }

    @Test
    void completeCohortPlacementExcludesTargetsWithoutTheFullMinimumGrant() {
        var manager = buildWorkerManager();
        manager.registerWorker(worker("fit", 3 * MIN_TASK_MEMORY_BYTES));
        var selector = new DefaultWorkerSelector(manager,
                new TaskScheduler(new LoadBalancedStrategy(), tenant -> Optional.of("default")),
                null, new SpillBudget(0L), null, ignored -> 0,
                ignored -> 2 * MIN_TASK_MEMORY_BYTES).bindStagePlacement("tenant");
        var worker = selector.selectCohortWorker("tenant", List.of(), List.of(), 0, Map.of(), Map.of());
        var grant = selector.computeCohortResourceLimit(2, 1, worker, 1);
        assertThat(grant.getNativeMemoryBytes() + grant.getShuffleBufferBytes()).isEqualTo(MIN_TASK_MEMORY_BYTES);
        assertThatThrownBy(() -> selector.selectCohortWorker("tenant", List.of(), List.of(), 0, Map.of(),
                Map.of(worker.workerExecutionIdentity(), 1))).isInstanceOf(NoAvailableWorkerException.class);
        assertThatThrownBy(() -> selector.computeCohortResourceLimit(2, 1, worker, 2))
                .isInstanceOf(NoAvailableWorkerException.class);
    }

    @Test
    void onlyLocallyPreparedGrantContentionIsTransientAndCapacityIsNeverRelaxed() {
        var manager = buildWorkerManager();
        manager.registerWorker(worker("fit", 2 * MIN_TASK_MEMORY_BYTES));
        var prepared = new java.util.concurrent.atomic.AtomicLong(2 * MIN_TASK_MEMORY_BYTES);
        var selector = new DefaultWorkerSelector(manager,
                new TaskScheduler(new LoadBalancedStrategy(), tenant -> Optional.of("default")),
                null, new SpillBudget(0L), null, ignored -> 0, ignored -> prepared.get())
                .bindStagePlacement("tenant");
        var worker = manager.getWorker("fit");
        assertThatThrownBy(() -> selector.selectCohortWorker("tenant", List.of(), List.of(), 0, Map.of(), Map.of()))
                .isInstanceOfSatisfying(CohortCapacityPendingException.class, pending -> {
                    assertThat(pending.canDeferWholeCohort(2, "query")).isFalse();
                    assertThat(pending.canDeferWholeCohort(3, "query")).isFalse();
                });
        assertThatThrownBy(() -> selector.computeCohortResourceLimit(1, 1, worker, 1))
                .isExactlyInstanceOf(CohortCapacityPendingException.class);
        assertThatThrownBy(() -> selector.selectCohortWorker("tenant", List.of(), List.of(), 0, Map.of(),
                Map.of(worker.workerExecutionIdentity(), 2))).isExactlyInstanceOf(NoAvailableWorkerException.class);
        assertThatThrownBy(() -> selector.computeCohortResourceLimit(3, 1, worker, 3))
                .isExactlyInstanceOf(NoAvailableWorkerException.class);

        prepared.set(0);
        assertThat(selector.selectCohortWorker("tenant", List.of(), List.of(), 0, Map.of(), Map.of()))
                .isEqualTo(worker);
        var grant = selector.computeCohortResourceLimit(2, 1, worker, 2);
        assertThat(grant.getNativeMemoryBytes() + grant.getShuffleBufferBytes()).isEqualTo(MIN_TASK_MEMORY_BYTES);
    }

    @Test
    void zeroWorkCohortUsesExactLocalAndAssignedLoadBeforeOrdinaryTiePolicy() {
        var manager = buildWorkerManager();
        manager.registerWorker(worker("first", 3 * MIN_TASK_MEMORY_BYTES, null, false, 0, 0.1));
        manager.registerWorker(worker("second", 3 * MIN_TASK_MEMORY_BYTES, null, false, 0, 0.8));
        manager.registerWorker(worker("too-small", MIN_TASK_MEMORY_BYTES - 1, null, false, 0, 0.0));
        var locallyBusy = new java.util.concurrent.atomic.AtomicReference<String>();
        var selector = new DefaultWorkerSelector(manager,
                new TaskScheduler(new LoadBalancedStrategy(), tenant -> Optional.of("default")),
                null, new SpillBudget(0L), null,
                target -> target.workerId().equals(locallyBusy.get()) ? 10 : 0);
        var ordinary = selector.selectForBindings("tenant", List.of(), List.of());
        assertThat(ordinary.workerId()).isEqualTo("first");
        assertThat(selector.selectCohortWorker("tenant", List.of(), List.of(), 0, Map.of(), Map.of()).workerId())
                .isEqualTo("first");
        locallyBusy.set(ordinary.workerId());
        assertThat(selector.selectScanWorker("tenant", List.of(), List.of(), 1, Map.of()).workerId())
                .isEqualTo("second");
        assertThat(selector.selectCohortWorker("tenant", List.of(), List.of(), 0, Map.of(), Map.of()).workerId())
                .isEqualTo("second");
        // The less-busy worker cannot be selected when its complete memory grant no longer fits.
        var second = manager.getWorker("second");
        assertThat(selector.selectCohortWorker("tenant", List.of(), List.of(), 0, Map.of(),
                Map.of(second.workerExecutionIdentity(), 3)).workerId()).isEqualTo("first");
        locallyBusy.set(null);
        assertThat(selector.selectCohortWorker("tenant", List.of(), List.of(), 0, Map.of(),
                Map.of(ordinary.workerExecutionIdentity(), 1)).workerId()).isEqualTo("second");
    }

    @Test
    void zeroWorkCohortDoesNotDoubleCountHeartbeatAndLocalTasks() {
        var manager = buildWorkerManager();
        manager.registerWorker(worker("first", 3 * MIN_TASK_MEMORY_BYTES, null, false, 2, 0.1));
        manager.registerWorker(worker("second", 3 * MIN_TASK_MEMORY_BYTES, null, false, 3, 0.8));
        var selector = new DefaultWorkerSelector(manager,
                new TaskScheduler(new LoadBalancedStrategy(), tenant -> Optional.of("default")),
                null, new SpillBudget(0L), null,
                target -> target.workerId().equals("first") ? 2 : 0);
        assertThat(selector.selectCohortWorker("tenant", List.of(), List.of(), 0, Map.of(), Map.of()).workerId())
                .isEqualTo("first");
    }

    @Test
    void zeroWorkCohortBalancesPendingAssignmentsAcrossEligibleTargets() {
        var manager = buildWorkerManager();
        manager.registerWorker(worker("first", 8 * MIN_TASK_MEMORY_BYTES, null, false, 0, 0.1));
        manager.registerWorker(worker("second", 8 * MIN_TASK_MEMORY_BYTES, null, false, 0, 0.8));
        var selector = newSelector(manager).bindStagePlacement("tenant");
        Map<WorkerExecutionIdentity, Integer> assigned = new HashMap<>();
        for (int i = 0; i < 8; i++) {
            var worker = selector.selectCohortWorker("tenant", List.of(), List.of(), 0, Map.of(), assigned);
            assigned.merge(worker.workerExecutionIdentity(), 1, Integer::sum);
        }
        assertThat(assigned.values()).containsExactlyInAnyOrder(4, 4);
        for (var worker : manager.getActiveWorkers()) {
            int count = assigned.get(worker.workerExecutionIdentity());
            var grant = selector.computeCohortResourceLimit(8, 1, worker, count);
            assertThat((grant.getNativeMemoryBytes() + grant.getShuffleBufferBytes()) * count)
                    .isLessThanOrEqualTo(worker.availableMemoryBytes());
        }
    }

    @Test
    void completeCohortGrantRevalidatesCapacityBeforeIssuance() {
        var manager = buildWorkerManager();
        manager.registerWorker(worker("fit", 2 * MIN_TASK_MEMORY_BYTES));
        var selector = newSelector(manager).bindStagePlacement(null);
        var worker = manager.getWorker("fit");
        var identity = worker.workerExecutionIdentity();
        manager.onHeartbeat(new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(
                worker.workerId(), identity.admissionDomainId(), identity.incarnationId()),
                new WorkerManager.HeartbeatData(MemoryPressure.NONE, 0.0, 0, MIN_TASK_MEMORY_BYTES));
        assertThatThrownBy(() -> selector.computeCohortResourceLimit(2, 1, worker, 2))
                .isInstanceOf(NoAvailableWorkerException.class);
    }

    @Test
    void noResourceHeartbeatFailsStageGrantClosed() {
        WorkerManager wm = buildWorkerManager();
        wm.registerWorker(worker("registered-only", 0));
        DefaultWorkerSelector selector = newSelector(wm);

        assertThat(selector.activeWorkerCount()).isZero();
        assertThatThrownBy(() -> selector.computeResourceLimit(
                1, 1, wm.getWorker("registered-only")))
                .isInstanceOf(NoAvailableWorkerException.class);
    }

    @Test
    void selectedWorkerIsRevalidatedAfterItsAvailableMemoryFalls() {
        WorkerManager wm = buildWorkerManager();
        wm.registerWorker(worker("selected", 2L * 1024 * 1024 * 1024));
        WorkerInfo staleSelection = wm.getWorker("selected");
        DefaultWorkerSelector selector = newSelector(wm);
        wm.onHeartbeat(new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity("selected", wm.getWorker("selected").workerExecutionIdentity().admissionDomainId(), wm.getWorker("selected").workerExecutionIdentity().incarnationId()), new WorkerManager.HeartbeatData(
                MemoryPressure.CRITICAL, 1.0, 1, 0));

        assertThatThrownBy(() -> selector.computeResourceLimit(
                1, 1, staleSelection))
                .isInstanceOf(NoAvailableWorkerException.class);
    }

    @Test
    void stageSharesCapacityAcrossPartitionsAndRechecksTheSelectedWorker() {
        WorkerManager wm = buildWorkerManager();
        long twoGiB = 2L * 1024 * 1024 * 1024;
        wm.registerWorker(worker("selected", twoGiB));
        DefaultWorkerSelector selector = newSelector(wm);
        WorkerSelector stage = selector.bindStagePlacement(null);
        var selected = wm.getWorker("selected");
        var before = stage.computeResourceLimit(2, 1, selected);

        wm.registerWorker(worker("arrived-later", twoGiB));
        var sameStage = stage.computeResourceLimit(2, 1, selected);
        var nextStage = selector.bindStagePlacement(null).computeResourceLimit(2, 1, selected);
        assertThat(sameStage).isEqualTo(before);
        assertThat(nextStage.getNativeMemoryBytes()).isGreaterThan(sameStage.getNativeMemoryBytes());

        var identity = selected.workerExecutionIdentity();
        wm.onHeartbeat(new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(
                selected.workerId(), identity.admissionDomainId(), identity.incarnationId()),
                new WorkerManager.HeartbeatData(MemoryPressure.CRITICAL, 1.0, 1, 0));
        assertThatThrownBy(() -> stage.computeResourceLimit(2, 1, selected))
                .isInstanceOf(NoAvailableWorkerException.class);
    }

    @Test
    void cacheAffinityCannotBypassMemoryAdmission() {
        WorkerManager wm = buildWorkerManager();
        String path = "/data/cached.parquet";
        wm.registerWorker(worker(
                "tiny",
                MIN_TASK_MEMORY_BYTES - 1,
                new CacheCatalogSummary(
                        List.of(path))));
        wm.registerWorker(worker("fit", MIN_TASK_MEMORY_BYTES, null));
        CacheAffinityAssigner affinity = new CacheAffinityAssigner();
        affinity.updateTopology(wm.getActiveWorkers());
        DefaultWorkerSelector selector = new DefaultWorkerSelector(
                wm,
                new TaskScheduler(new LoadBalancedStrategy(), ignoredTenantForPlacement -> java.util.Optional.of("default")),
                affinity,
                new SpillBudget(0L));

        WorkerInfo selected = selector.selectWithCacheAffinity(
                null, List.of(path));

        assertThat(selected.workerId()).isEqualTo("fit");
        assertThat(selector.selectScanWorker(null, List.of(path), List.of(), 100L, Map.of()).workerId())
                .isEqualTo("fit");
    }

    @Test
    void scanWorkerUsesCacheOnlyWhenProjectedWorkIsTied() {
        var manager = buildWorkerManager();
        String path = "/data/cached.parquet";
        var cached = worker("cached", MIN_TASK_MEMORY_BYTES,
                new CacheCatalogSummary(List.of(path)));
        manager.registerWorker(cached);
        manager.registerWorker(worker("idle", MIN_TASK_MEMORY_BYTES));
        var localActive = new AtomicInteger(1);
        var placementResolutions = new AtomicInteger();
        var selector = new DefaultWorkerSelector(manager,
                new TaskScheduler(new LoadBalancedStrategy(), tenant -> {
                    placementResolutions.incrementAndGet();
                    return Optional.of("default");
                }),
                null, new SpillBudget(0L), null,
                worker -> worker.workerId().equals("cached") ? localActive.get() : 0)
                .bindStagePlacement("tenant");
        var paths = List.of(path);

        assertThat(selector.selectScanWorker("tenant", paths, List.of(), 100L, Map.of()).workerId())
                .isEqualTo("idle");
        localActive.decrementAndGet();
        assertThat(selector.selectScanWorker("tenant", paths, List.of(), 100L, Map.of()).workerId())
                .isEqualTo("cached");
        assertThat(selector.selectScanWorker("tenant", paths, List.of(), 100L,
                Map.of(cached.workerExecutionIdentity(), 300.0)).workerId()).isEqualTo("idle");
        assertThat(placementResolutions.get()).isOne();
    }

    @Test
    void scanWorkerDoesNotDoubleCountLocalTasksSeenInTheHeartbeat() {
        var manager = buildWorkerManager();
        manager.registerWorker(worker("two", MIN_TASK_MEMORY_BYTES, null, false, 2));
        manager.registerWorker(worker("three", MIN_TASK_MEMORY_BYTES, null, false, 3));
        var selector = new DefaultWorkerSelector(manager,
                new TaskScheduler(new LoadBalancedStrategy(), tenant -> Optional.of("default")),
                null, new SpillBudget(0L), null, worker -> worker.workerId().equals("two") ? 2 : 0);

        assertThat(selector.selectScanWorker("tenant", List.of(), List.of(), 100L, Map.of()).workerId())
                .isEqualTo("two");
    }

    @Test
    void exclusionNeverFallsBackToTheOnlyOrOnlyFittingWorker() {
        WorkerManager wm = buildWorkerManager();
        wm.registerWorker(worker("excluded", MIN_TASK_MEMORY_BYTES));
        var selector = newSelector(wm);
        assertThatThrownBy(() -> selector.selectExcluding(null, "excluded"))
                .isInstanceOf(NoAvailableWorkerException.class);
        wm.registerWorker(worker("too-small", MIN_TASK_MEMORY_BYTES - 1));
        assertThatThrownBy(() -> selector.selectExcluding(null, "excluded"))
                .isInstanceOf(NoAvailableWorkerException.class);
        wm.registerWorker(worker("alternative", MIN_TASK_MEMORY_BYTES));
        assertThat(selector.selectExcluding(null, "excluded").workerId()).isEqualTo("alternative");
    }

    @Test
    void defaultSelectorCannotIgnoreExclusionOrExactBindings() {
        var candidate = worker("fixed", MIN_TASK_MEMORY_BYTES);
        WorkerSelector selector = new WorkerSelector() {
            @Override public WorkerInfo select(String tenantId) { return candidate; }
            @Override public org.pangrova.protocol.v2.StageResourceGrant computeResourceLimit(
                    int parallelism, int concurrentStages, WorkerInfo selectedWorker) {
                throw new UnsupportedOperationException("Not used by selection contract test");
            }
        };
        assertThatThrownBy(() -> selector.selectExcluding(null, "fixed"))
                .isInstanceOf(NoAvailableWorkerException.class);
        assertThat(selector.selectExcluding(null, "different")).isSameAs(candidate);
        var unsupported = org.pangrova.protocol.v2.OperatorBinding.newBuilder()
                .setCapability(org.pangrova.protocol.v2.CapabilityRef.newBuilder()
                        .setCapabilityId("unavailable.test.capability").setSemanticVersion("1")
                        .setSignatureSha256(com.google.protobuf.ByteString.copyFrom(new byte[32])))
                .build();
        assertThatThrownBy(() -> selector.selectForBindings(null, List.of(), List.of(unsupported)))
                .isInstanceOf(NoAvailableWorkerException.class);
        assertThat(selector.selectForBindings(null, List.of(), List.of())).isSameAs(candidate);
    }

    @Test
    void selectsCdcWorkerFromMixedTopologyRecoveredFromMembership() {
        var registry = new InMemoryWorkerRegistry();
        var first = new WorkerManager(20_000, 60_000, registry);
        first.registerWorker(worker("general", 2 * MIN_TASK_MEMORY_BYTES));
        first.registerWorker(worker("cdc-small", MIN_TASK_MEMORY_BYTES - 1, null, true));
        first.registerWorker(worker("cdc-ready", MIN_TASK_MEMORY_BYTES, null, true));
        var recovered = new WorkerManager(20_000, 60_000, registry);
        recovered.loadFromRegistry();

        var selector = new DefaultWorkerSelector(recovered,
                new TaskScheduler(new LoadBalancedStrategy(), tenant -> java.util.Optional.empty()),
                null, new SpillBudget(0L));
        assertThat(selector.selectForCdc("tenant", MIN_TASK_MEMORY_BYTES).workerId()).isEqualTo("cdc-ready");
    }

    @Test
    void fixedCdcGrantFollowsUnreservedWorkerCapacityBeforeIssuance() {
        var manager = buildWorkerManager();
        long bytes = 4 * MIN_TASK_MEMORY_BYTES;
        manager.registerWorker(worker("general", bytes * 2));
        manager.registerWorker(worker("cdc-small", bytes - 1, null, true));
        manager.registerWorker(worker("cdc-ready", bytes, null, true));
        var reserved = new java.util.concurrent.atomic.AtomicLong(1L);
        var selector = new DefaultWorkerSelector(manager,
                new TaskScheduler(new LoadBalancedStrategy(), tenant -> java.util.Optional.of("default")),
                null, new SpillBudget(0L), null, ignored -> 0,
                worker -> worker.workerId().equals("cdc-ready") ? reserved.get() : 0L);
        assertThat(selector.eligibleCdcWorkers("tenant", bytes)).isZero();
        assertThatThrownBy(() -> selector.selectForCdc("tenant", bytes))
                .isInstanceOf(NoAvailableWorkerException.class);
        reserved.set(0);
        assertThat(selector.eligibleCdcWorkers("tenant", bytes)).isOne();
        manager.registerWorker(worker("cdc-second", bytes, null, true));
        assertThat(selector.eligibleCdcWorkers("tenant", bytes)).isEqualTo(2);
        manager.removeWorker("cdc-second");
        assertThat(selector.selectForCdc("tenant", bytes).workerId()).isEqualTo("cdc-ready");
        reserved.set(bytes);
        assertThat(selector.selectForCdc("tenant", 0).workerId()).isEqualTo("cdc-small");
        assertThatThrownBy(() -> selector.selectForCdc("tenant", -1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void eventMemoryPressureAndRecoveryAffectPreflightAndPlacementTogether() {
        var manager = buildWorkerManager();
        long bytes = 512L * 1024 * 1024;
        var worker = worker("cdc", bytes, null, true);
        manager.registerWorker(worker);
        var identity = worker.workerExecutionIdentity();
        var peer = new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(
                worker.workerId(), identity.admissionDomainId(), identity.incarnationId());
        var selector = new DefaultWorkerSelector(manager,
                new TaskScheduler(new LoadBalancedStrategy(), tenant -> java.util.Optional.of(
                        tenant.equals("tenant-a") ? "default" : "restricted")),
                null, new SpillBudget(0L));
        assertThat(selector.eligibleCdcWorkers("tenant-b", bytes)).isZero();
        assertThat(selector.eligibleCdcWorkers("tenant-a", bytes)).isOne();
        manager.onHeartbeat(peer, new WorkerManager.HeartbeatData(MemoryPressure.CRITICAL, 0, 0, bytes));
        assertThat(selector.eligibleCdcWorkers("tenant-a", bytes)).isZero();
        assertThatThrownBy(() -> selector.selectForCdc("tenant-a", bytes))
                .isInstanceOf(NoAvailableWorkerException.class);
        manager.onHeartbeat(peer, new WorkerManager.HeartbeatData(MemoryPressure.NONE, 0, 0, bytes - 1));
        assertThat(selector.eligibleCdcWorkers("tenant-a", bytes)).isZero();
        manager.onHeartbeat(peer, new WorkerManager.HeartbeatData(MemoryPressure.NONE, 0, 0, bytes));
        assertThat(selector.eligibleCdcWorkers("tenant-a", bytes)).isOne();
        assertThat(selector.selectForCdc("tenant-a", bytes).workerId()).isEqualTo("cdc");
        assertThat(selector.eligibleCdcWorkers("tenant-b", bytes)).isZero();
    }

    @Test
    void rejectsCdcWhenOnlyGeneralWorkersAreEligible() {
        var manager = buildWorkerManager();
        manager.registerWorker(worker("general", 2 * MIN_TASK_MEMORY_BYTES));
        manager.registerWorker(worker("cdc-small", MIN_TASK_MEMORY_BYTES - 1, null, true));

        assertThatThrownBy(() -> newSelector(manager).selectForCdc("tenant", MIN_TASK_MEMORY_BYTES))
                .isInstanceOf(NoAvailableWorkerException.class)
                .hasMessageContaining("CDC backend");
    }

    private static DefaultWorkerSelector newSelector(WorkerManager wm) {
        return new DefaultWorkerSelector(
                wm,
                new TaskScheduler(new LoadBalancedStrategy(), ignoredTenantForPlacement -> java.util.Optional.of("default")),
                null,
                new SpillBudget(0L));
    }

    private static WorkerManager buildWorkerManager() {
        return new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
    }

    private static WorkerInfo worker(String id, long availableMemoryBytes) {
        return worker(id, availableMemoryBytes, null);
    }

    private static WorkerInfo worker(
            String id,
            long availableMemoryBytes,
            CacheCatalogSummary cacheSummary) {
        return worker(id, availableMemoryBytes, cacheSummary, false);
    }

    private static WorkerInfo worker(String id, long availableMemoryBytes,
                                     CacheCatalogSummary cacheSummary, boolean cdcIngestSupported) {
        return worker(id, availableMemoryBytes, cacheSummary, cdcIngestSupported, 0);
    }

    private static WorkerInfo worker(String id, long availableMemoryBytes, CacheCatalogSummary cacheSummary,
                                     boolean cdcIngestSupported, int runningTasks) {
        return worker(id, availableMemoryBytes, cacheSummary, cdcIngestSupported, runningTasks, 0.1);
    }

    private static WorkerInfo worker(String id, long availableMemoryBytes, CacheCatalogSummary cacheSummary,
                                     boolean cdcIngestSupported, int runningTasks, double cpuUtilization) {
        return new WorkerInfo(
                id, "host-" + id, 8080, 9090, 9091,
                HealthState.ACTIVE, MemoryPressure.NONE, cpuUtilization, runningTasks,
                availableMemoryBytes, Instant.now(), 1.0,
                "default", 2, null, List.of(), cacheSummary,
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.canonicalInventory(), 0,
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity(id), null,
                cdcIngestSupported);
    }
}
