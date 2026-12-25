package org.pangrova.worker.task;

import org.pangrova.worker.exception.TaskAdmissionException;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.TaskRequest;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real compact admission authority tests; these are not Native or distributed E2E tests. */
class TaskAdmissionRegistryTest {
    private static final Clock NOW = Clock.fixed(Instant.ofEpochMilli(1000), ZoneOffset.UTC);

    @Test
    void retainedFileTransferRequiresTheExactLiveNativeReservationBeforeHandoff() {
        var clock = new AdmissionClock(1000);
        var registry = new TaskAdmissionRegistry(3, clock);
        var task = request("file-task", 2000);
        var seal = sealRequest(task);
        assertThatThrownBy(() -> registry.requireActiveRetainedFileCopy(seal))
                .isInstanceOf(IllegalStateException.class);
        var reservation = registry.reserve(task, "file-worker");
        registry.requireActiveRetainedFileCopy(seal);
        assertThatThrownBy(() -> registry.requireActiveRetainedFileCopy(
                seal.toBuilder().setDeadlineEpochMs(2100).build())).isInstanceOf(TaskAdmissionException.class);
        assertThat(registry.seal(seal, true).noOwnerExited()).isFalse();
        assertThatThrownBy(() -> registry.requireActiveRetainedFileCopy(seal))
                .isInstanceOf(IllegalStateException.class);
        reservation.rejectedBeforeOwnership(new IllegalStateException("Provider joined after cancellation"));
        assertThat(registry.seal(seal, true).noOwnerExited()).isTrue();

        var second = request("second-file", 2000);
        registry.reserve(second, "other-worker");
        clock.time.set(2000);
        assertThatThrownBy(() -> registry.requireActiveRetainedFileCopy(sealRequest(second)))
                .isInstanceOf(TaskAdmissionException.class);
    }

    @Test
    void inFlightCountIncludesSetupAndTerminalCleanupAndExcludesReplays() {
        var registry = new TaskAdmissionRegistry(3, NOW);
        var task = request("task", 2000).toBuilder().setAttempt(TaskAttemptId.newBuilder().setTaskId("task")
                .setQueryOrJobId("query").setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("instance").setFencingToken(1))).build();
        var admitted = registry.reserve(task, "worker-task");
        registry.reserve(task, "duplicate");
        assertThat(registry.inFlightTaskCount()).isEqualTo(1);
        admitted.admitted();
        assertThat(registry.inFlightTaskCount()).isEqualTo(1);

        var failedSetup = registry.reserve(request("blocked", 2000), "blocked-worker-task");
        assertThat(registry.inFlightTaskCount()).isEqualTo(2);
        failedSetup.rejectedBeforeOwnership(new IllegalStateException("setup rejected"));
        assertThat(registry.inFlightTaskCount()).isEqualTo(1);

        var receipt = TaskReport.newBuilder().setAttempt(task.getAttempt())
                .setState(TaskState.TASK_STATE_FINISHED).setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
        registry.retainDrainReceipt("worker-task", receipt, 2000);
        registry.retainDrainReceipt("worker-task", receipt, 2000);
        assertThat(registry.inFlightTaskCount()).isZero();
        assertThat(registry.size()).isEqualTo(1);
    }

    @Test
    void retainedStageFileExpiryAndSealCannotClaimExitWhileItsProviderIsOpen() {
        var clock = new AdmissionClock(1000);
        var registry = new TaskAdmissionRegistry(3, clock);
        var attempt = TaskAttemptId.newBuilder().setTaskId("retained-stage-file").setQueryOrJobId("query")
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("process").setFencingToken(7));
        var request = request("retained-stage-file", 2000).toBuilder().setAttempt(attempt).build();
        var seal = sealRequest(request).toBuilder().setProtocol(CanonicalProtocolIdentity.current()).build();
        var accepted = registry.reserveRetainedStageFileRead(seal);
        assertThat(accepted.first()).isTrue();
        assertThat(registry.reserveRetainedStageFileRead(seal).first()).isFalse();
        assertThatThrownBy(() -> registry.reserveSourcePreparation(seal))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("different execution owner kind");
        accepted.admitted();
        assertThat(registry.seal(seal, true).exitReceipt(seal)).isEmpty();
        assertThatThrownBy(accepted::checkCanPublish).isInstanceOf(TaskAdmissionException.class);
        clock.time.set(3000);
        assertThat(registry.seal(seal, true).exitReceipt(seal)).isEmpty();
        assertThat(registry.inFlightTaskCount()).isOne();

        var receipt = TaskReport.newBuilder().setAttempt(seal.getAttempt()).setState(TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build();
        registry.retainedStageFileReadJoined(seal, receipt);
        registry.retainedStageFileReadJoined(seal, receipt);
        assertThat(registry.inFlightTaskCount()).isZero();
        assertThat(registry.seal(seal, true).exitReceipt(seal).orElseThrow().getExecutionDrainState())
                .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
    }

    @Test
    void failedRetainedFileReadDrainsOnlyUnderItsOriginalSealAfterLocalJoin() {
        var registry = new TaskAdmissionRegistry(3, NOW);
        var attempt = TaskAttemptId.newBuilder().setTaskId("failed-retained-file").setQueryOrJobId("query")
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("process").setFencingToken(7));
        var request = request("failed-retained-file", 2000).toBuilder().setAttempt(attempt).build();
        var seal = sealRequest(request).toBuilder().setProtocol(CanonicalProtocolIdentity.current()).build();
        registry.reserveRetainedStageFileRead(seal).admitted();
        assertThat(registry.seal(seal, true).exitReceipt(seal)).isEmpty();
        assertThat(registry.inFlightTaskCount()).isOne();
        var receipt = CanonicalTaskAdmissionSeals.closedWithoutOwner(seal);
        registry.retainedStageFileReadJoined(seal, receipt);
        registry.retainedStageFileReadJoined(seal, receipt);
        assertThat(registry.seal(seal, true).exitReceipt(seal)).contains(receipt);
        assertThat(registry.inFlightTaskCount()).isZero();
    }

    @Test
    void recordedPlanningSealingWaitsForTheActualNativeOwner() {
        var registry = new TaskAdmissionRegistry(3, NOW);
        var run = java.util.UUID.randomUUID();
        var locator = new org.pangrova.protocol.catalog.LanceRecordedPlanningCommand(1, run, "a".repeat(64));
        var worker = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                java.util.UUID.randomUUID().toString(), java.util.UUID.randomUUID().toString());
        var attempt = TaskAttemptId.newBuilder().setTaskId(locator.taskId()).setQueryOrJobId(run.toString())
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(1).setWorkerExecutionIdentity(worker.toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("instance").setFencingToken(1)).build();
        var seal = locator.seal(attempt, 2000);
        var admitted = registry.reserveRecordedLancePlanning(seal);
        assertThat(registry.reserveRecordedLancePlanning(seal).first()).isFalse();
        assertThatThrownBy(() -> registry.reserveSourcePreparation(seal))
                .hasMessageContaining("different execution owner kind");
        admitted.admitted();
        var cancelled = new java.util.concurrent.atomic.AtomicInteger();
        registry.bindRecordedPlanningCancellation(seal, cancelled::incrementAndGet);
        assertThat(registry.seal(seal, true).exitReceipt(seal)).isEmpty();
        assertThat(registry.cancelRecordedPlanning(seal)).isTrue();
        assertThat(cancelled.get()).isEqualTo(1);
        assertThat(registry.inFlightTaskCount()).isEqualTo(1);
        assertThatThrownBy(() -> registry.recordedLancePlanningJoined(
                seal, CanonicalTaskAdmissionSeals.closedWithoutOwner(seal)))
                .hasMessageContaining("actual Native release evidence");
        assertThat(registry.seal(seal, true).exitReceipt(seal)).isEmpty();
        var released = TaskReport.newBuilder().setAttempt(seal.getAttempt()).setState(TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
        registry.recordedLancePlanningJoined(seal, released);
        registry.recordedLancePlanningJoined(seal, released);
        assertThat(registry.seal(seal, true).exitReceipt(seal)).contains(released);
        assertThat(registry.cancelRecordedPlanning(seal)).isTrue();
        assertThat(cancelled.get()).isEqualTo(1);
        assertThat(registry.inFlightTaskCount()).isZero();
    }

    @Test
    void originalFinalizationRemainsOwnedUntilItsOwnNativeRelease() {
        var registry = new TaskAdmissionRegistry(3, NOW);
        var run = java.util.UUID.randomUUID();
        var role = org.pangrova.protocol.catalog.enums.LanceFinalizationRole.PRODUCER;
        var command = new org.pangrova.protocol.catalog.LanceCompactionFinalCommand(1, role,
                run, "a".repeat(64), "b".repeat(32), "c".repeat(64));
        var execution = new org.pangrova.execution.api.ownership.ExecutionAnchor(run.toString(), "owner", "instance",
                1, Instant.ofEpochMilli(1000), Instant.ofEpochMilli(3000));
        var producer = finalizationTarget("producer");
        var lease = new org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease(execution, 1, 2000, producer,
                finalizationTarget("observer"), role, 4096, 4096);
        var attempt = TaskAttemptId.newBuilder().setTaskId(command.taskId()).setQueryOrJobId(run.toString())
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                .setWorkerExecutionIdentity(producer.identity().toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("instance").setFencingToken(1)).build();
        var seal = command.seal(attempt, lease);
        var kind = org.pangrova.worker.enums.TaskAdmissionOwnerKind.RECORDED_LANCE_FINALIZATION;
        var owner = registry.reserveLanceMaintenance(seal, kind);
        owner.admitted();
        var cancelled = new java.util.concurrent.atomic.AtomicInteger();
        registry.bindLanceMaintenanceCancellation(seal, kind, cancelled::incrementAndGet);
        assertThat(registry.seal(seal, true).exitReceipt(seal)).isEmpty();
        assertThat(registry.cancelLanceMaintenance(seal)).isTrue();
        assertThat(cancelled.get()).isEqualTo(1);
        assertThat(registry.inFlightTaskCount()).isEqualTo(1);
        var released = TaskReport.newBuilder().setAttempt(seal.getAttempt()).setState(TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
        assertThatThrownBy(() -> registry.recordedLancePlanningJoined(seal, released))
                .hasMessageContaining("no original joined owner");
        registry.lanceMaintenanceJoined(seal, kind, released);
        assertThat(registry.seal(seal, true).exitReceipt(seal)).contains(released);
        assertThat(registry.inFlightTaskCount()).isZero();
    }

    private static org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Target finalizationTarget(
            String worker) {
        return new org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Target(worker,
                new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                        java.util.UUID.randomUUID().toString(), java.util.UUID.randomUUID().toString()));
    }

    @Test
    void duplicateWaitsForSetupWhileControlCanAlreadyResolveTheOwner() throws Exception {
        var registry = new TaskAdmissionRegistry(2, NOW);
        var original = registry.reserve(request("task", 2000), "worker-task");
        var duplicate = registry.reserve(request("task", 2000), "unused-worker-task");
        assertThat(original.first()).isTrue();
        assertThat(duplicate.first()).isFalse();
        var executor = Executors.newSingleThreadExecutor(r -> new Thread(r, "admission-wait-test"));
        try {
            var waiting = executor.submit(duplicate::awaitAdmission);
            assertThat(waiting).isNotDone();
            original.publish(() -> {});
            assertThat(waiting).isNotDone();
            original.handOff();
            assertThat(registry.resolve("task")).isEqualTo("worker-task");
            assertThat(waiting).isNotDone();
            registry.sealAndAwaitAdmissions();
            assertThat(waiting).isNotDone();
            original.completeTaskSetup();
            assertThat(waiting.get(10, TimeUnit.SECONDS)).isEqualTo("worker-task");
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void anObserverDeadlineDoesNotSettleTheActualAdmission() throws Exception {
        var registry = new TaskAdmissionRegistry(1, NOW);
        var original = registry.reserve(request("task", 2000), "worker-task");
        var duplicate = registry.reserve(request("task", 2000), "ignored");
        original.publish(() -> {});
        original.handOff();

        var observer = duplicate.completion().toCompletableFuture();
        assertThat(observer.completeExceptionally(new java.util.concurrent.TimeoutException())).isTrue();
        assertThat(original.completed()).isFalse();

        original.completeTaskSetup();
        assertThat(duplicate.completion().toCompletableFuture().get(10, TimeUnit.SECONDS)).isEqualTo("worker-task");
        assertThat(observer.isCompletedExceptionally()).isTrue();
    }

    @Test
    void concurrentDuplicatesElectExactlyOneOwner() throws Exception {
        var registry = new TaskAdmissionRegistry(2, NOW);
        var barrier = new CyclicBarrier(4);
        var executor = Executors.newFixedThreadPool(4, r -> new Thread(r, "admission-race-test"));
        try {
            var futures = java.util.stream.IntStream.range(0, 4)
                    .mapToObj(index -> executor.submit(() -> {
                        barrier.await(10, TimeUnit.SECONDS);
                        return registry.reserve(request("same-task", 2000), "worker-" + index);
                    })).toList();
            var reservations = new java.util.ArrayList<TaskAdmissionRegistry.Reservation>();
            for (var future : futures) reservations.add(future.get(10, TimeUnit.SECONDS));
            assertThat(reservations.stream().filter(TaskAdmissionRegistry.Reservation::first).count()).isEqualTo(1);
            var winner = reservations.stream().filter(TaskAdmissionRegistry.Reservation::first).findFirst().orElseThrow();
            winner.publish(() -> {});
            winner.admitted();
            String actual = winner.awaitAdmission();
            for (var reservation : reservations) assertThat(reservation.awaitAdmission()).isEqualTo(actual);
            assertThat(registry.size()).isEqualTo(1);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void sameIdentityCannotChangePayloadOrAttempt() {
        var registry = new TaskAdmissionRegistry(2, NOW);
        var original = request("task", 2000);
        registry.reserve(original, "worker-task");
        var changedPayload = original.toBuilder().getResourceGrantBuilder().setNativeMemoryBytes(99).build();
        assertConflict(() -> registry.reserve(original.toBuilder().setResourceGrant(changedPayload).build(), "other"));
        assertConflict(() -> registry.reserve(original.toBuilder()
                .setAttempt(original.getAttempt().toBuilder().setAttemptId(2)).build(), "other"));
        assertThat(registry.size()).isEqualTo(1);
    }

    @Test
    void protobufMapInsertionOrderDoesNotChangeCanonicalIdentity() {
        var registry = new TaskAdmissionRegistry(2, NOW);
        var first = request("task", 2000).toBuilder();
        first.getExecutionOptionsBuilder().putSessionProperties("alpha", "a").putSessionProperties("beta", "b");
        var second = request("task", 2000).toBuilder();
        second.getExecutionOptionsBuilder().putSessionProperties("beta", "b").putSessionProperties("alpha", "a");
        assertThat(registry.reserve(first.build(), "worker-task").first()).isTrue();
        assertThat(registry.reserve(second.build(), "unused").first()).isFalse();
    }

    @Test
    void expiredRequestIsRejectedBeforeRegistryMutation() {
        var registry = new TaskAdmissionRegistry(2, NOW);
        for (long deadline : List.of(0L, -1L, 999L, 1000L)) {
            assertThatThrownBy(() -> registry.reserve(request("task", deadline), "worker-task"))
                    .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("deadline has expired");
        }
        assertThat(registry.size()).isZero();
    }

    @Test
    void deadlineReachedBeforePublicationPreventsItsSideEffects() {
        var clock = new AdmissionClock(1000);
        var registry = new TaskAdmissionRegistry(1, clock);
        var reservation = registry.reserve(request("task", 2000), "worker-task");
        clock.time.set(2000);
        assertThatThrownBy(() -> reservation.publish(() -> {
            throw new AssertionError("Expired admission must not publish resources");
        })).isInstanceOf(TaskAdmissionException.class).hasMessageContaining("deadline has expired");
        assertThat(registry.resolve("task")).isNull();
    }

    @Test
    void deadlineReachedAfterPublicationPreventsExecutionHandoff() {
        var clock = new AdmissionClock(1000);
        var registry = new TaskAdmissionRegistry(1, clock);
        var task = request("task", 2000);
        var reservation = registry.reserve(task, "worker-task");
        reservation.publish(() -> {});
        clock.time.set(2000);
        assertThatThrownBy(reservation::admitted).isInstanceOf(TaskAdmissionException.class)
                .hasMessageContaining("deadline has expired");
        assertThat(registry.resolve("task")).isNull();
        var pending = registry.seal(sealRequest(task), true);
        assertThat(pending.expiredAbsent()).isFalse();
        assertThat(pending.noOwnerExited()).isFalse();
        reservation.rejectedBeforeOwnership(new IllegalStateException("Resources actually refunded"));
        assertThat(registry.seal(sealRequest(task), true).noOwnerExited()).isTrue();

        registry.removeExpired("task", "worker-task");
        assertThat(registry.size()).isZero();
        clock.time.set(1000);
        assertThatThrownBy(() -> registry.reserve(task, "late"))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("deadline has expired");
    }

    @Test
    void liveIdentityIsNotEvictedWhenCapacityIsReached() {
        var registry = new TaskAdmissionRegistry(1, NOW);
        var first = registry.reserve(request("task", 2000), "worker-task");
        first.publish(() -> {});
        first.admitted();
        assertThatThrownBy(() -> registry.reserve(request("another-task", 2000), "other"))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("identity limit reached");
        registry.removeExpired("task", "worker-task");
        assertThat(registry.resolve("task")).isEqualTo("worker-task");
    }

    @Test
    void failedReservationPropagatesOriginalFailureAndLeavesNoOwner() {
        var registry = new TaskAdmissionRegistry(1, NOW);
        var first = registry.reserve(request("task", 2000), "worker-task");
        var duplicate = registry.reserve(request("task", 2000), "unused");
        var failure = new IllegalStateException("actual pre-owner reservation failure");
        first.rejectedBeforeOwnership(failure);
        assertThatThrownBy(duplicate::awaitAdmission).isSameAs(failure);
        assertThat(registry.size()).isZero();
        assertThat(registry.reserve(request("task", 2000), "retry").first()).isTrue();
    }

    @Test
    void setupExceptionReachesDuplicatesWithoutLosingTheExactCleanupOwner() {
        var registry = new TaskAdmissionRegistry(1, NOW);
        var request = request("task", 2000);
        var first = registry.reserve(request, "worker-task");
        var duplicate = registry.reserve(request, "unused");
        first.publish(() -> {});
        first.handOff();
        var failure = new IllegalStateException("native setup threw after ownership");
        first.failAfterHandoff(failure);

        assertThatThrownBy(duplicate::awaitAdmission).isSameAs(failure);
        assertThat(registry.resolve("task")).isEqualTo("worker-task");
        var sealed = registry.seal(sealRequest(request), true);
        assertThat(sealed.workerTaskId()).isEqualTo("worker-task");
        assertThat(sealed.noOwnerExited()).isFalse();
        assertThat(sealed.receipt()).isEmpty();
    }

    @Test
    void sealDuringSetupStopsUnfinishedAcknowledgementAndRetainsTheOwner() {
        var registry = new TaskAdmissionRegistry(1, NOW);
        var request = request("task", 2000);
        var first = registry.reserve(request, "worker-task");
        var duplicate = registry.reserve(request, "unused");
        first.publish(() -> {});
        first.handOff();
        assertThat(registry.seal(sealRequest(request), true).workerTaskId()).isEqualTo("worker-task");

        var rejection = org.assertj.core.api.Assertions.catchThrowableOfType(
                first::completeTaskSetup, TaskAdmissionException.class);
        assertThat(rejection).hasMessageContaining("admission is sealed");
        first.failAfterHandoff(rejection);
        assertThatThrownBy(duplicate::awaitAdmission).isSameAs(rejection);
        assertThat(registry.resolve("task")).isEqualTo("worker-task");
    }

    @Test
    void closedRegistryCannotPublishOrAcceptAReservation() {
        var registry = new TaskAdmissionRegistry(1, NOW);
        registry.sealAndAwaitAdmissions();
        assertThatThrownBy(() -> registry.reserve(request("task", 2000), "worker-task"))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("admission is closed");
        assertThat(registry.size()).isZero();
    }

    @Test
    void sealBeforeSubmissionPreventsLateAdmission() {
        var registry = new TaskAdmissionRegistry(1, NOW);
        var task = request("task", 2000);
        var actual = registry.seal(sealRequest(task), false);
        assertThat(actual.noOwnerExited()).isTrue();
        assertThat(registry.inFlightTaskCount()).isZero();
        assertThat(actual.workerTaskId()).isEmpty();
        assertThat(actual.receipt()).isEmpty();
        assertThatThrownBy(() -> registry.reserve(task, "late-worker-task"))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("admission is sealed");
        assertThat(registry.size()).isEqualTo(1);
    }

    @Test
    void pendingSealCannotProveExitUntilPreOwnerRollbackActuallyCompletes() {
        var registry = new TaskAdmissionRegistry(1, NOW);
        var task = request("task", 2000);
        var reserved = registry.reserve(task, "worker-task");
        assertThat(registry.seal(sealRequest(task), true).noOwnerExited()).isFalse();
        assertThatThrownBy(() -> reserved.publish(() -> {
            throw new AssertionError("A sealed pending admission must not publish TaskInfo");
        })).isInstanceOf(TaskAdmissionException.class).hasMessageContaining("admission is sealed");
        assertThat(registry.seal(sealRequest(task), true).noOwnerExited()).isFalse();
        reserved.rejectedBeforeOwnership(new IllegalStateException("pre-owner resources actually refunded"));
        assertThat(registry.seal(sealRequest(task), true).noOwnerExited()).isTrue();
        assertThat(registry.size()).isEqualTo(1);
        assertThatThrownBy(() -> registry.reserve(task, "replay"))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("admission is sealed");
    }

    @Test
    void expiredAbsentIdentityDoesNotReopenAfterClockRollbackOrConsumeCapacity() {
        var clock = new AdmissionClock(2000);
        var registry = new TaskAdmissionRegistry(1, clock, () -> 0L);
        var expired = request("forgotten", 2000);
        var result = registry.seal(sealRequest(expired), true);
        assertThat(result.expiredAbsent()).isTrue();
        assertThat(result.noOwnerExited()).isFalse();
        assertThat(result.receipt()).isEmpty();
        assertThat(registry.size()).isZero();

        clock.time.set(1000);
        assertThatThrownBy(() -> registry.reserve(expired, "late"))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("deadline has expired");
        assertThat(registry.seal(sealRequest(expired), true)).isEqualTo(result);
        assertThat(registry.reserve(request("fresh", 2001), "worker-task").first()).isTrue();
    }

    @Test
    void expiredHandedOffAdmissionStaysPendingAndRetainsItsCleanupOwner() {
        var clock = new AdmissionClock(1000);
        var registry = new TaskAdmissionRegistry(1, clock);
        var task = request("active", 2000);
        var admission = registry.reserve(task, "worker-task");
        admission.publish(() -> {});
        admission.admitted();

        clock.time.set(2000);
        registry.removeExpired("active", "worker-task");
        assertThatThrownBy(() -> registry.reserve(request("fresh", 3000), "new-worker-task"))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("identity limit reached");
        var pending = registry.seal(sealRequest(task), true);
        assertThat(pending.workerTaskId()).isEqualTo("worker-task");
        assertThat(pending.expiredAbsent()).isFalse();
        assertThat(pending.exitReceipt(sealRequest(task))).isEmpty();
    }

    @Test
    void sealMustMatchBothAttemptAndOriginalCanonicalPayload() {
        var registry = new TaskAdmissionRegistry(1, NOW);
        var task = request("task", 2000);
        registry.reserve(task, "worker-task");
        var seal = sealRequest(task);
        assertThatThrownBy(() -> registry.seal(seal.toBuilder()
                .setAttempt(seal.getAttempt().toBuilder().setAttemptId(9)).build(), true))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("issued task");
        assertThatThrownBy(() -> registry.seal(seal.toBuilder().setDeadlineEpochMs(3000).build(), true))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("issued task");
        assertThat(registry.reserve(task, "duplicate").first()).isFalse();
    }

    @Test
    void nativeExecutionAndSourcePreparationKeepTheirOwnHandlesAndTerminalOutcomes() {
        var registry = new TaskAdmissionRegistry(4, NOW);
        var task = exactDeadlineTask();
        var nativeOwner = registry.reserve(task, "worker-task");
        nativeOwner.admitted();
        var protocol = CanonicalProtocolIdentity.current();
        var sourceTask = task.toBuilder().setAttempt(
                task.getAttempt().toBuilder().setTaskId("source-preparation")).setProtocol(protocol).build();
        var authority = sealRequest(sourceTask).toBuilder().setProtocol(protocol).build();
        var preparation = registry.reserveSourcePreparation(authority);
        preparation.admitted();
        assertThat(registry.isSourcePreparation(authority)).isTrue();
        assertThat(registry.isSourcePreparation(sealRequest(task))).isFalse();
        assertThat(registry.resolve(task.getAttempt().getTaskId())).isEqualTo("worker-task");
        assertThat(registry.resolveRuntimeFilterAttempt(task.getAttempt())).isEqualTo("worker-task");
        assertThat(registry.resolve(sourceTask.getAttempt().getTaskId())).isNull();
        assertThat(registry.resolveRuntimeFilterAttempt(sourceTask.getAttempt())).isNull();
        assertThat(registry.inFlightTaskCount()).isEqualTo(2);

        // Model the preparation owner joining and releasing its actual resources. Its exit
        // evidence is independent from the still-live Native execution.
        var exit = CanonicalTaskAdmissionSeals.closedWithoutOwner(authority);
        var result = SourcePreparationResult.newBuilder().setAttempt(authority.getAttempt())
                .setError(exit.getError()).setIoJoined(true).build();
        registry.preparationFinished(authority, exit, result);
        assertThat(registry.preparationTerminal(authority)).isPresent();
        assertThat(registry.seal(authority, true).exitReceipt(authority))
                .contains(CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(exit));
        assertThat(registry.inFlightTaskCount()).isOne();
        assertThat(registry.resolveRuntimeFilterAttempt(task.getAttempt())).isEqualTo("worker-task");
    }

    @Test
    void runtimeFiltersCanOnlyResolveAnExactLiveHandedOffAttempt() {
        var registry = new TaskAdmissionRegistry(2, NOW);
        var task = request("task", 2000);
        var actual = task.getAttempt();
        var admitted = registry.reserve(task, "worker-task");
        admitted.publish(() -> {});
        assertThat(registry.resolveRuntimeFilterAttempt(actual)).isNull();
        admitted.handOff();
        assertThat(registry.resolveRuntimeFilterAttempt(actual)).isEqualTo("worker-task");
        assertThat(registry.resolveRuntimeFilterAttempt(actual.toBuilder().setAttemptId(1).build())).isNull();
        registry.seal(sealRequest(task), true);
        assertThat(registry.resolveRuntimeFilterAttempt(actual)).isNull();
    }

    @Test
    void expiredExecutionReplaysActualNativeReleaseUntilTerminalDeliveryIsOver() {
        var clock = new AdmissionClock(1000);
        var ticker = new java.util.concurrent.atomic.AtomicLong(100);
        var registry = new TaskAdmissionRegistry(1, clock, ticker::get);
        var task = exactDeadlineTask();
        var seal = sealRequest(task).toBuilder()
                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current()).build();
        var receipt = deadlineReceipt(task);
        registry.reserve(task, "local").admitted();
        clock.time.set(2000);
        registry.retainDrainReceipt("local", receipt, 2000);
        registry.removeExpired("task", "local");
        assertThat(registry.seal(seal, true).exitReceipt(seal)).contains(receipt);
        assertThat(registry.inFlightTaskCount()).isZero();

        long horizon = org.pangrova.protocol.constants.TerminalReportDeliveryPolicy.ACK_RETENTION.toNanos();
        long freshDeadline = 3000 + TimeUnit.NANOSECONDS.toMillis(horizon);
        ticker.addAndGet(horizon - 1);
        clock.time.set(1000); // A wall-clock rollback cannot readmit the expired attempt.
        assertThatThrownBy(() -> registry.reserve(task, "again")).isInstanceOf(TaskAdmissionException.class)
                .hasMessageContaining("deadline has expired");
        assertThatThrownBy(() -> registry.reserve(request("fresh", freshDeadline), "new"))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("identity limit reached");
        registry.retainDrainReceipt("local", receipt, 2000); // Replay does not extend retention.
        ticker.incrementAndGet();
        assertThat(registry.reserve(request("fresh", freshDeadline), "new").first()).isTrue();
        assertThat(registry.seal(seal, true).expiredAbsent()).isTrue();
    }

    @Test
    void exactPhysicalReceiptCannotBeReplacedOrReboundToAnotherDeadline() {
        var registry = new TaskAdmissionRegistry(1, NOW);
        var task = exactDeadlineTask();
        var receipt = deadlineReceipt(task);
        registry.reserve(task, "local").admitted();
        assertThatThrownBy(() -> registry.retainDrainReceipt("local", receipt, 2001))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact admitted task");
        assertThatThrownBy(() -> registry.retainDrainReceipt("other", receipt, 2000))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact admitted task");
        registry.retainDrainReceipt("local", receipt, 2000);
        var changed = receipt.toBuilder().setError(receipt.getError().toBuilder().setCode("OTHER")).build();
        assertThatThrownBy(() -> registry.retainDrainReceipt("local", changed, 2000))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("changed after first acceptance");
        var seal = sealRequest(task);
        assertThat(registry.seal(seal, true).exitReceipt(seal)).contains(receipt);
    }

    private static TaskRequest exactDeadlineTask() {
        var worker = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002");
        return request("task", 2000).toBuilder().setAttempt(TaskAttemptId.newBuilder().setTaskId("task")
                .setQueryOrJobId("query").setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("instance").setFencingToken(1))
                .setWorkerExecutionIdentity(worker.toProto())).build();
    }

    private static TaskReport deadlineReceipt(TaskRequest task) {
        return TaskReport.newBuilder().setAttempt(task.getAttempt()).setState(TaskState.TASK_STATE_FAILED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setError(org.pangrova.protocol.v2.ExecutionError.newBuilder()
                        .setErrorClass(org.pangrova.protocol.v2.ErrorClass.ERROR_CLASS_DEADLINE)
                        .setCode("TASK_DEADLINE_EXCEEDED").setMessage("Task deadline exceeded")
                        .setFailedComponent("native")).build();
    }

    @Test
    void originalHandoffIsExactNotReusableAdmissionAndExpiresOrRetires() {
        var clock = new AdmissionClock(1000);
        var registry = new TaskAdmissionRegistry(4, clock);
        var worker = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002");
        var attempt = TaskAttemptId.newBuilder().setTaskId("existing").setQueryOrJobId("query")
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(1).setWorkerExecutionIdentity(worker.toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("process").setFencingToken(7)).build();
        var request = request("existing", 2000).toBuilder().setAttempt(attempt).build();
        var original = sealRequest(request).toBuilder().setProtocol(CanonicalProtocolIdentity.current()).build();
        assertThatThrownBy(() -> registry.originalHandoff(original)).isInstanceOf(TaskAdmissionException.class);
        var reservation = registry.reserve(request, "physical-worker-task");
        assertThatThrownBy(() -> registry.originalHandoff(original)).isInstanceOf(TaskAdmissionException.class);
        reservation.handOff();
        var active = registry.originalHandoff(original);
        registry.closeAdmissions();
        assertThat(active.requireCurrent()).isEqualTo(original);
        assertThatThrownBy(() -> registry.reserve(request, "new-owner")).isInstanceOf(TaskAdmissionException.class);
        var other = original.toBuilder().setAttempt(attempt.toBuilder().setPlanEpoch(2)).build();
        assertThatThrownBy(() -> registry.originalHandoff(other)).isInstanceOf(TaskAdmissionException.class);
        var shortened = original.toBuilder().setDeadlineEpochMs(1999).build();
        assertThatThrownBy(() -> registry.originalHandoff(shortened)).isInstanceOf(TaskAdmissionException.class);
        registry.seal(original, true);
        assertThatThrownBy(active::requireCurrent).isInstanceOf(TaskAdmissionException.class);

        var expiring = new TaskAdmissionRegistry(4, clock);
        expiring.reserve(request, "physical-worker-task").handOff();
        var live = expiring.originalHandoff(original);
        clock.time.set(2000);
        assertThatThrownBy(live::requireCurrent).isInstanceOf(TaskAdmissionException.class);
        var restarted = new TaskAdmissionRegistry(4, new AdmissionClock(1000));
        assertThatThrownBy(() -> restarted.originalHandoff(original)).isInstanceOf(TaskAdmissionException.class);
    }

    @Test
    void backwardsWallClockCannotReopenOriginalReplyOrRefreshADuplicateAdmission() {
        var wall = new AdmissionClock(1000);
        var ticks = new java.util.concurrent.atomic.AtomicLong(25);
        var registry = new TaskAdmissionRegistry(2, wall, ticks::get);
        var request = request("original-monotonic-reply", 2000);
        var first = registry.reserve(request, "physical-worker");
        first.installOriginalReply(null);
        first.admitted();
        wall.time.set(500);
        ticks.addAndGet(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(999));
        assertThat(first.originalReply("physical-worker")).isNull();
        assertThat(registry.reserve(request, "unused").first()).isFalse();
        ticks.addAndGet(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(1));
        assertThatThrownBy(() -> first.originalReply("physical-worker")).isInstanceOf(TaskAdmissionException.class);
        assertThatThrownBy(() -> registry.reserve(request, "cannot-refresh")).isInstanceOf(TaskAdmissionException.class);
    }

    @Test
    void aWallRollbackCannotStartOrPublishWorkAfterTheOriginalBudget() {
        var wall = new AdmissionClock(1000);
        var ticks = new java.util.concurrent.atomic.AtomicLong(50);
        var registry = new TaskAdmissionRegistry(1, wall, ticks::get);
        var builder = org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.builder(
                "source-execution-budget", "query", 0, 0, org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ,
                new byte[] {1});
        var request = builder.setDeadlineEpochMs(2000).setAttempt(builder.getAttempt().toBuilder()
                .setWorkerExecutionIdentity(exactDeadlineTask().getAttempt().getWorkerExecutionIdentity())).build();
        var pending = registry.reserve(request, "physical-worker");
        var duplicate = registry.reserve(request, "unused");
        var exact = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(request);
        var published = new java.util.concurrent.atomic.AtomicBoolean();
        wall.time.set(500);
        ticks.addAndGet(java.util.concurrent.TimeUnit.SECONDS.toNanos(1));
        assertThatThrownBy(pending::checkCanPublish).isInstanceOf(TaskAdmissionException.class);
        assertThatThrownBy(() -> pending.publish(() -> published.set(true))).isInstanceOf(TaskAdmissionException.class);
        assertThat(published).isFalse();
        assertThatThrownBy(pending::handOff).isInstanceOf(TaskAdmissionException.class);
        assertThatThrownBy(pending::completeTaskSetup).isInstanceOf(TaskAdmissionException.class);
        assertThatThrownBy(duplicate::awaitAdmission).isInstanceOf(TaskAdmissionException.class);
        assertThatThrownBy(() -> registry.requireActiveRetainedFileCopy(exact))
                .isInstanceOf(TaskAdmissionException.class);
        // Cleanup without a physical owner remains legal after the grant expires.
        pending.rejectedBeforeOwnership(new IllegalStateException("never started"));
        assertThat(registry.inFlightTaskCount()).isZero();
        assertThatThrownBy(() -> registry.reserve(request, "cannot-restart")).isInstanceOf(TaskAdmissionException.class);
        assertThat(registry.reserve(request("next", 3000), "next-worker").first()).isTrue();
    }

    @Test
    void preOwnerRetryUsesTheRemainingTimeNotTheOriginalDuration() {
        var wall = new AdmissionClock(1000);
        var ticks = new java.util.concurrent.atomic.AtomicLong(50);
        var registry = new TaskAdmissionRegistry(1, wall, ticks::get);
        var request = request("not-physically-started", 2000);
        var first = registry.reserve(request, "first");
        ticks.addAndGet(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(800));
        wall.time.set(500);
        first.rejectedBeforeOwnership(new IllegalStateException("no native owner"));
        var retry = registry.reserve(request, "retry");
        assertThat(retry.first()).isTrue();
        ticks.addAndGet(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(199));
        retry.checkCanPublish();
        ticks.addAndGet(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(1));
        assertThatThrownBy(retry::handOff).isInstanceOf(TaskAdmissionException.class);
    }

    @Test
    void shortenedOrExpiredGrantCannotReturnAfterEitherClockMovesBackwards() {
        var wall = new AdmissionClock(1000);
        var ticks = new java.util.concurrent.atomic.AtomicLong(100);
        var registry = new TaskAdmissionRegistry(3, wall, ticks::get);
        var request = request("shortening", 2000);
        var first = registry.reserve(request, "worker");
        wall.time.set(1999);
        first.checkCanPublish();
        wall.time.set(1100);
        ticks.addAndGet(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(1));
        assertThatThrownBy(first::handOff).isInstanceOf(TaskAdmissionException.class);
        assertThatThrownBy(first::checkCanPublish).isInstanceOf(TaskAdmissionException.class);

        var second = registry.reserve(request("second", 3000), "worker2");
        wall.time.set(3000);
        assertThatThrownBy(second::checkCanPublish).isInstanceOf(TaskAdmissionException.class);
        wall.time.set(1200);
        assertThatThrownBy(second::handOff).isInstanceOf(TaskAdmissionException.class);
        var third = registry.reserve(request("third", 4000), "worker3");
        ticks.decrementAndGet();
        assertThatThrownBy(third::checkCanPublish).isInstanceOf(TaskAdmissionException.class);
        ticks.incrementAndGet();
        assertThatThrownBy(third::handOff).isInstanceOf(TaskAdmissionException.class);
        third.rejectedBeforeOwnership(new IllegalStateException("original work never started"));
        assertThatThrownBy(() -> registry.reserve(request("third", 4000), "late-retry"))
                .isInstanceOf(TaskAdmissionException.class);
        assertThatThrownBy(() -> registry.reserve(request("fourth", 5000), "different"))
                .isInstanceOf(TaskAdmissionException.class);
    }

    @Test
    void releasedReservationCallbacksCannotPublishIntoALaterRetry() {
        var wall = new AdmissionClock(1000);
        var registry = new TaskAdmissionRegistry(1, wall, () -> 20L);
        var request = request("same-original", 2000);
        var old = registry.reserve(request, "old");
        old.rejectedBeforeOwnership(new IllegalStateException("admission refunded"));
        var live = registry.reserve(request, "new");
        var publications = new java.util.concurrent.atomic.AtomicInteger();
        assertThatThrownBy(old::checkCanPublish).isInstanceOf(TaskAdmissionException.class);
        assertThatThrownBy(() -> old.publish(publications::incrementAndGet)).isInstanceOf(TaskAdmissionException.class);
        assertThatThrownBy(old::handOff).isInstanceOf(TaskAdmissionException.class);
        assertThatThrownBy(old::completeTaskSetup).isInstanceOf(TaskAdmissionException.class);
        assertThat(publications.get()).isZero();
        live.publish(publications::incrementAndGet);
        live.admitted();
        assertThat(live.awaitAdmission()).isEqualTo("new");
        assertThat(publications.get()).isEqualTo(1);
    }

    private static org.pangrova.protocol.v2.TaskAdmissionSealRequest sealRequest(TaskRequest request) {
        return org.pangrova.protocol.v2.TaskAdmissionSealRequest.newBuilder()
                .setAttempt(request.getAttempt()).setDeadlineEpochMs(request.getDeadlineEpochMs())
                .setCanonicalRequestChecksum(org.pangrova.protocol.v2.Checksum.newBuilder()
                        .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(
                                org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.digest(request))))
                .build();
    }

    private static void assertConflict(org.assertj.core.api.ThrowableAssert.ThrowingCallable operation) {
        assertThatThrownBy(operation).isInstanceOf(TaskAdmissionException.class)
                .hasMessageContaining("different request");
    }

    private static TaskRequest request(String taskId, long deadline) {
        return TaskRequest.newBuilder().setDeadlineEpochMs(deadline)
                .setAttempt(TaskAttemptId.newBuilder().setTaskId(taskId)).build();
    }

    private static final class AdmissionClock extends Clock {
        private final java.util.concurrent.atomic.AtomicLong time;
        private final ZoneId zone;

        private AdmissionClock(long time) {
            this(new java.util.concurrent.atomic.AtomicLong(time), ZoneOffset.UTC);
        }

        private AdmissionClock(java.util.concurrent.atomic.AtomicLong time, ZoneId zone) {
            this.time = time;
            this.zone = zone;
        }

        @Override public ZoneId getZone() { return zone; }
        @Override public Clock withZone(ZoneId newZone) {
            return new AdmissionClock(time, java.util.Objects.requireNonNull(newZone));
        }
        @Override public Instant instant() { return Instant.ofEpochMilli(millis()); }
        @Override public long millis() { return time.get(); }
    }

    @Test
    void membershipFenceClosesReservationAndPendingPublicationWithoutClaimingDrain() {
        var registry = new TaskAdmissionRegistry(4, NOW);
        var request = request("fenced-task", 2000);
        var pending = registry.reserve(request, "worker-task");
        registry.closeAdmissions();
        registry.closeAdmissions();
        var published = new java.util.concurrent.atomic.AtomicBoolean();
        assertThatThrownBy(() -> registry.reserve(request("new-task", 2000), "new-worker-task"))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("closed");
        assertThatThrownBy(() -> pending.publish(() -> published.set(true)))
                .isInstanceOf(TaskAdmissionException.class).hasMessageContaining("closed");
        assertThat(published).isFalse();
        pending.rejectedBeforeOwnership(new IllegalStateException("membership fenced"));
        registry.sealAndAwaitAdmissions();
    }

}
