package org.pangrova.worker.task;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.protocol.http.TaskSubmitAck;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.worker.exception.TaskAdmissionException;
import org.pangrova.worker.http.endpoint.TaskResource;

import java.io.ByteArrayInputStream;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

@Tag("native-required")
@ResourceLock(ActualNativeTaskFixture.RUNTIME_LOCK)
class TaskSetupAdmissionTest {
    private enum Invalidation { EXACT_SEAL, ADVANCED_CONTROL_EPOCH }

    @Test
    void byteAllowanceStaysWithTheSetupOwnerUntilItExits() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var manager = TaskManager.forHttpWiringOnly()) {
            try (var body = manager.admitTaskBody()) {
                body.reserve(SubmitTaskRequest.MAX_HTTP_BODY_BYTES);
                manager.scheduleTaskSetup(body, () -> holdSetupSlot(entered, release));
            }
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                try (var competing = manager.admitTaskBody()) {
                    assertThatThrownBy(() -> competing.reserve(1))
                            .isInstanceOf(TaskAdmissionException.class)
                            .hasMessageContaining("task submission byte capacity");
                }
            } finally {
                release.countDown();
            }
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                try (var restored = manager.admitTaskBody()) {
                    restored.reserve(SubmitTaskRequest.MAX_HTTP_BODY_BYTES);
                }
            });
        }
    }

    @Test
    void scheduleRejectionReturnsTheBodyAllowance() {
        var manager = TaskManager.forHttpWiringOnly();
        manager.close();
        try (var body = manager.admitTaskBody()) {
            body.reserve(SubmitTaskRequest.MAX_HTTP_BODY_BYTES);
            assertThatThrownBy(() -> manager.scheduleTaskSetup(body, () -> {
                throw new AssertionError("A closed setup executor cannot enter the task");
            })).isInstanceOf(TaskAdmissionException.class).hasMessageContaining("closed or at capacity");
        }
        try (var restored = manager.admitTaskBody()) {
            restored.reserve(SubmitTaskRequest.MAX_HTTP_BODY_BYTES);
        }
    }

    @Test
    void failedRollbackBeforeHandoffRetainsTheOriginalNativeControlPlaneUntilRetry() throws Exception {
        try (var runtime = new ActualNativeTaskFixture()) {
            var tasks = new ActualTaskManagerFixture(runtime, "rollback-before-retirement");
            var manager = tasks.manager();
            TaskInfo live;
            var request = runtime.valuesRequest(false);
            var seal = CanonicalTaskAdmissionSeals.create(request);
            try (tasks) {
                var output = runtime.valuesRequest(true);
                live = tasks.submitReadable(output);
                long handle = live.executorHandle();
                assertThat(handle).isPositive();
                await().atMost(Duration.ofSeconds(20))
                        .until(() -> runtime.drainEvidence(handle, output).getProducerStopped());
                assertThat(runtime.drainEvidence(handle, output).getDrained()).isFalse();
                var rejected = new TaskInfo(manager.tasks.nextId(request.getAttempt().getQueryOrJobId()),
                        SubmitTaskRequest.from(request), java.time.Instant.now());
                manager.verifyControlEpochForAdmission(request.getAttempt().getControlEpoch());
                manager.verifyExecutionOwnerForAdmission(rejected.request());
                var reservation = manager.taskAdmissions.reserve(request, rejected.taskId());
                manager.lifecycleManager.reserveAdmissionResources(rejected);
                reservation.publish(() -> manager.tasks.register(rejected));
                assertThat(manager.taskAdmissions.seal(seal, true).exitReceipt(seal)).isEmpty();
                var original = org.junit.jupiter.api.Assertions.assertThrows(TaskAdmissionException.class,
                        reservation::handOff);
                var blocked = new java.util.concurrent.atomic.AtomicBoolean(true);
                var failed = new IllegalStateException("Admission resource owner still draining");
                rejected.retainCleanupRetry(() -> {
                    if (blocked.getAndSet(false)) throw failed;
                    manager.lifecycleManager.releaseMemoryIfNeeded(rejected);
                    manager.tasks.remove(rejected);
                    reservation.rejectedBeforeOwnership(original);
                });
                manager.tasks.retainForCleanup(rejected);

                assertThatThrownBy(manager::close).isSameAs(failed);
                assertThat(manager.taskAdmissions.acceptingAdmissions()).isFalse();
                assertThat(manager.getInFlightTaskCount()).isEqualTo(2);
                assertThat(reservation.completed()).isFalse();
                assertThat(manager.taskAdmissions.seal(seal, true).exitReceipt(seal)).isEmpty();
                assertThat(rejected.allocatedBufferMemory()).isPositive();
                assertThat(rejected.executorReleaseReceipt()).isNull();
                assertThat(live.executorHandle()).isEqualTo(handle);
                assertThat(live.allocatedBufferMemory()).isPositive();
                assertThat(TaskReport.parseFrom(runtime.executor().getTaskStatus(handle)).getAttempt())
                        .isEqualTo(live.request().taskRequest().getAttempt());
                assertThat(runtime.transports().resultTransport().boundPort()).isPositive();
                assertThat(runtime.drainEvidence(handle, output).getDrained()).isFalse();
                assertThat(tasks.reports().reports()).noneMatch(report -> "CANCELLED".equals(report.state())
                        || "FINISHED".equals(report.state()) || "FAILED".equals(report.state()));
            }
            assertThat(manager.taskAdmissions.seal(seal, true).exitReceipt(seal))
                    .contains(CanonicalTaskAdmissionSeals.closedWithoutOwner(seal));
            assertThat(live.executorHandle()).isZero();
            assertThat(live.executorReleaseReceipt().report().getExecutionDrainState())
                    .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED);
            assertThat(tasks.reports().reports())
                    .allMatch(report -> report.taskId().equals(live.request().taskRequest().getAttempt().getTaskId()))
                    .filteredOn(report -> "CANCELLED".equals(report.state())).hasSize(1);
            assertThat(runtime.transports().resultTransport().boundPort()).isEqualTo(-1);
            assertThat(manager.getInFlightTaskCount()).isZero();
            assertThat(runtime.nodePool().getUsedBytes()).isZero();
            assertThat(runtime.arbitrator().getUsedMemory()).isZero();
        }
    }

    @ParameterizedTest
    @EnumSource(Invalidation.class)
    void queuedSetupRechecksAuthorityBeforeAcquiringNativeOwnership(Invalidation invalidation) throws Exception {
        var occupied = new CountDownLatch(64);
        var releaseSetups = new CountDownLatch(1);
        try (var runtime = new ActualNativeTaskFixture();
                var tasks = new ActualTaskManagerFixture(runtime, "queued-task-admission");
                var resource = new TaskResource(tasks.manager(), runtime.transports().exchangeTransport(),
                        "127.0.0.1", runtime.resultPort(), null,
                        new TaskResource.ResultTicketTransport("grpc", runtime.resultTickets()))) {
            var manager = tasks.manager();
            var request = runtime.valuesRequest(true);
            long epoch = request.getAttempt().getControlEpoch();
            manager.requireControlEpochHandshake();
            manager.observeControlEpoch(epoch);
            for (int slot = 0; slot < 64; slot++) {
                try (var body = manager.admitTaskBody()) {
                    body.reserve(1);
                    manager.scheduleTaskSetup(body, () -> holdSetupSlot(occupied, releaseSetups));
                }
            }
            try {
                assertThat(occupied.await(8, TimeUnit.SECONDS)).isTrue();
                var submitted = resource.submitTask(new ByteArrayInputStream(SubmitTaskRequest.from(request).encode()), null)
                        .toCompletableFuture();
                assertThat(submitted).isNotDone();
                String taskId = request.getAttempt().getTaskId();
                byte[] seal = CanonicalTaskAdmissionSeals.create(request).toByteArray();
                switch (invalidation) {
                    case EXACT_SEAL -> {
                        try (var sealing = resource.cancelTask(taskId, seal)) {
                            assertThat(sealing.getStatus()).isEqualTo(202);
                        }
                    }
                    case ADVANCED_CONTROL_EPOCH -> manager.observeControlEpoch(epoch + 1);
                }
                releaseSetups.countDown();
                try (var rejected = submitted.get(10, TimeUnit.SECONDS)) {
                    assertThat(rejected.getStatus()).isEqualTo(409);
                    var ack = TaskSubmitAck.parseFrom((byte[]) rejected.getEntity());
                    assertThat(ack.hasRejected()).isTrue();
                }
                assertThat(manager.resolveWorkerTaskId(taskId)).isNull();
                assertThat(runtime.nodePool().getUsedBytes()).isZero();
                assertThat(runtime.arbitrator().getUsedMemory()).isZero();
                if (invalidation == Invalidation.EXACT_SEAL) {
                    try (var drained = resource.cancelTask(taskId, seal)) {
                        assertThat(drained.getStatus()).isEqualTo(200);
                        var receipt = TaskReport.parseFrom((byte[]) drained.getEntity());
                        assertThat(receipt.getAttempt()).isEqualTo(request.getAttempt());
                        assertThat(receipt.getExecutionDrainState())
                                .isEqualTo(ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER);
                    }
                }
            } finally {
                releaseSetups.countDown();
            }
        }
    }

    private static void holdSetupSlot(CountDownLatch occupied, CountDownLatch releaseSetups) {
        occupied.countDown();
        try {
            if (!releaseSetups.await(20, TimeUnit.SECONDS)) {
                throw new AssertionError("Setup fixture did not release its threads");
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Setup fixture was interrupted", failure);
        }
    }
}
