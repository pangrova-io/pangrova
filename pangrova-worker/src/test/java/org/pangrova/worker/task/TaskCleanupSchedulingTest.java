package org.pangrova.worker.task;

import org.pangrova.worker.enums.TaskState;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Scheduling/ownership components only; predicates do not represent Native drain evidence. */
class TaskCleanupSchedulingTest {
    @Test
    void resultDrainReleasesExactOwnerAndCancelsItsDeadline() throws Exception {
        var tasks = new WorkerTaskRegistry(2, TaskLifecycleMetrics.disabled());
        var task = finishedTask("consumed");
        tasks.register(task);
        var timer = new java.util.concurrent.ScheduledThreadPoolExecutor(1);
        timer.setRemoveOnCancelPolicy(true);
        var called = new CountDownLatch(1);
        try {
            var registration = new TaskResultRelease(task, tasks, timer, actual -> {
                assertThat(actual).isSameAs(task);
                called.countDown();
                return java.util.concurrent.CompletableFuture.completedFuture(null);
            }, () -> { });
            assertThat(task.installResultRelease(registration)).isTrue();
            registration.expireAt(System.currentTimeMillis() + TimeUnit.HOURS.toMillis(1));
            assertThat(tasks.get(task.taskId())).isSameAs(task);
            registration.drained();
            registration.drained();
            assertThat(called.await(2, TimeUnit.SECONDS)).isTrue();
            timer.submit(() -> { }).get(2, TimeUnit.SECONDS);
            assertThat(tasks.values()).isEmpty();
            assertThat(timer.getQueue()).isEmpty();
        } finally {
            timer.shutdownNow();
            assertThat(timer.awaitTermination(2, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void anUnclaimedResultStillHasAnExactDeadlineWithoutScanning() throws Exception {
        var tasks = new WorkerTaskRegistry(2, TaskLifecycleMetrics.disabled());
        var task = finishedTask("expires");
        tasks.register(task);
        var timer = new java.util.concurrent.ScheduledThreadPoolExecutor(1);
        timer.setRemoveOnCancelPolicy(true);
        var called = new CountDownLatch(1);
        try {
            var registration = new TaskResultRelease(task, tasks, timer, actual -> {
                assertThat(actual).isSameAs(task);
                called.countDown();
                return java.util.concurrent.CompletableFuture.completedFuture(null);
            }, () -> { });
            assertThat(task.installResultRelease(registration)).isTrue();
            registration.expireAt(System.currentTimeMillis());
            assertThat(called.await(2, TimeUnit.SECONDS)).isTrue();
            timer.submit(() -> { }).get(2, TimeUnit.SECONDS);
            assertThat(tasks.values()).isEmpty();
        } finally {
            timer.shutdownNow();
            assertThat(timer.awaitTermination(2, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void retentionEvictsOnlyTerminalOwnerAndIsIdempotent() {
        var tasks = new WorkerTaskRegistry(256, TaskLifecycleMetrics.disabled());
        var terminal = finishedTask("terminal");
        var running = new TaskInfo("running", org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.request("running", "other-query", 0, 0, org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ, "plan".getBytes(java.nio.charset.StandardCharsets.UTF_8)), Instant.now().minusSeconds(3600));
        running.compareAndSetState(TaskState.RECEIVED, TaskState.RUNNING);
        tasks.register(terminal);
        tasks.register(running);
        var released = new java.util.ArrayList<TaskInfo>();
        assertThat(TaskCleanupScheduler.cleanupTerminalTasks(tasks, Duration.ZERO, released::add))
                .isEqualTo(1);
        assertThat(released).containsExactly(terminal);
        assertThat(tasks.values()).containsExactly(running);
        assertThat(TaskCleanupScheduler.cleanupTerminalTasks(tasks, Duration.ZERO, released::add))
                .isZero();
        assertThat(released).containsExactly(terminal);
    }

    @Test
    void failedReleaseRemainsOwnedWhileOtherTasksCanBeCleaned() {
        var tasks = new WorkerTaskRegistry(256, TaskLifecycleMetrics.disabled());
        var failed = finishedTask("failed-release");
        var other = finishedTask("other-release");
        tasks.register(failed);
        tasks.register(other);
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                TaskCleanupScheduler.cleanupTerminalTasks(tasks, Duration.ZERO, task -> {
                    if (task == failed) throw new IllegalStateException("owner has not drained");
                })).isInstanceOf(IllegalStateException.class)
                .hasMessage("Task resource cleanup sweep failed");
        assertThat(tasks.values()).containsExactly(failed);
        assertThat(TaskCleanupScheduler.cleanupTerminalTasks(tasks, Duration.ZERO, task -> {}))
                .isEqualTo(1);
        assertThat(tasks.values()).isEmpty();
    }

    @Test
    void concurrentReplacementIsNeverRemovedWithRetiredAttempt() {
        var tasks = new WorkerTaskRegistry(256, TaskLifecycleMetrics.disabled());
        var old = finishedTask("attempt-key");
        var replacement = new TaskInfo("attempt-key", org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.request("attempt-key", "other-query", 0, 0, org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ, "plan".getBytes(java.nio.charset.StandardCharsets.UTF_8)), Instant.now());
        tasks.register(old);
        assertThat(TaskCleanupScheduler.cleanupTerminalTasks(tasks, Duration.ZERO,
                task -> {
                    assertThat(tasks.remove(task)).isTrue();
                    tasks.register(replacement);
                })).isZero();
        assertThat(tasks.get(old.taskId())).isSameAs(replacement);
    }

    @Test
    void simultaneousAdmissionsRespectCapacityAndFailedRollbacksRemainReachable() throws Exception {
        var tasks = new WorkerTaskRegistry(1, TaskLifecycleMetrics.disabled());
        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(2);
        try {
            java.util.concurrent.Callable<Boolean> submit = () -> {
                var info = finishedTask(tasks.nextId("query"));
                tasks.requireCapacity();
                ready.countDown();
                assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                try {
                    tasks.register(info);
                    return true;
                } catch (org.pangrova.worker.exception.TaskAdmissionException rejected) {
                    assertThat(rejected.reason()).isEqualTo(
                            org.pangrova.worker.enums.TaskAdmissionReason.CAPACITY);
                    return false;
                }
            };
            var first = pool.submit(submit);
            var second = pool.submit(submit);
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            assertThat(java.util.List.of(first.get(5, TimeUnit.SECONDS), second.get(5, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(true, false);
            assertThat(tasks.values()).hasSize(1);

            var failed = finishedTask(tasks.nextId("query"));
            tasks.retainForCleanup(failed);
            tasks.retainForCleanup(failed);
            assertThat(tasks.get(failed.taskId())).isSameAs(failed);
            assertThat(tasks.values()).hasSize(2);
            assertThat(tasks.remove(failed)).isTrue();
        } finally {
            start.countDown();
            pool.shutdownNow();
            assertThat(pool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void drainRechecksTheExactTasksAndRejectsPublicationAfterItsSnapshot() throws Exception {
        var tasks = new WorkerTaskRegistry(2, TaskLifecycleMetrics.disabled());
        var first = new TaskInfo("first", org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.request("first", "query", 0, 0, org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ, "plan".getBytes(java.nio.charset.StandardCharsets.UTF_8)), Instant.now());
        var second = new TaskInfo("second", org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.request("second", "query", 0, 0, org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ, "plan".getBytes(java.nio.charset.StandardCharsets.UTF_8)), Instant.now());
        tasks.register(first);
        tasks.register(second);
        var forced = new java.util.concurrent.ConcurrentLinkedQueue<String>();
        var drain = new TaskDrainExecutor(tasks, null, forced::add);
        var pool = Executors.newSingleThreadExecutor();
        try {
            var joined = pool.submit(() -> drain.drainAndWait(5));
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(2)).until(drain::isDraining);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> tasks.register(finishedTask("late")))
                    .isInstanceOf(org.pangrova.worker.exception.TaskAdmissionException.class);
            assertThat(first.compareAndSetState(TaskState.RECEIVED, TaskState.CANCELLED)).isTrue();
            drain.signalTerminalTransition();
            drain.signalTerminalTransition();
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> joined.get(100, TimeUnit.MILLISECONDS))
                    .isInstanceOf(java.util.concurrent.TimeoutException.class);
            assertThat(second.compareAndSetState(TaskState.RECEIVED, TaskState.CANCELLED)).isTrue();
            drain.signalTerminalTransition();
            joined.get(2, TimeUnit.SECONDS);
            assertThat(forced).isEmpty();
        } finally {
            pool.shutdownNow();
            assertThat(pool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void ordinaryCancellationFailureRetainsTheOwnerButDoesNotStopOtherLocalCleanup() {
        var tasks = new WorkerTaskRegistry(3, TaskLifecycleMetrics.disabled());
        var first = receivedTask("cancel-first");
        var second = receivedTask("cancel-second");
        var terminal = finishedTask("terminal");
        tasks.register(first);
        tasks.register(second);
        tasks.register(terminal);
        var cancellations = new java.util.ArrayList<String>();
        var cleanup = new java.util.concurrent.atomic.AtomicInteger();
        terminal.retainCleanupRetry(cleanup::incrementAndGet);
        var primary = new IllegalStateException("First local cancellation failure");
        var secondary = new IllegalStateException("Second local cancellation failure");
        var drain = new TaskDrainExecutor(tasks, null, id -> {
            cancellations.add(id);
            throw cancellations.size() == 1 ? primary : secondary;
        });

        org.assertj.core.api.Assertions.assertThatThrownBy(drain::cancelAllRunningTasks).isSameAs(primary);
        assertThat(primary.getSuppressed()).containsExactly(secondary);
        assertThat(cancellations).containsExactlyInAnyOrder(first.taskId(), second.taskId());
        assertThat(cleanup).hasValue(1);
        assertThat(tasks.get(terminal.taskId())).isNull();
        assertThat(tasks.get(first.taskId())).isSameAs(first);
        assertThat(tasks.get(second.taskId())).isSameAs(second);
        assertThat(first.getState()).isEqualTo(TaskState.RECEIVED);
        assertThat(second.getState()).isEqualTo(TaskState.RECEIVED);
    }

    @Test
    void shutdownAttemptsEveryRetainedCleanupAndRetriesOnlyUnresolvedOwners() {
        var manager = TaskManager.forHttpWiringOnly();
        var called = new java.util.ArrayList<String>();
        var initial = new IllegalStateException("first retained owner blocked");
        var later = new IllegalStateException("second retained owner blocked");
        try (manager) {
            for (var id : java.util.List.of("left", "middle", "right")) {
                var info = receivedTask(id);
                info.retainCleanupRetry(() -> {
                    called.add(info.taskId());
                    if (called.size() == 1) throw initial;
                    if (called.size() == 2) throw later;
                    manager.tasks.remove(info);
                });
                manager.tasks.retainForCleanup(info);
            }
            org.assertj.core.api.Assertions.assertThatThrownBy(manager::close).isSameAs(initial);
            assertThat(initial.getSuppressed()).containsExactly(later);
            assertThat(called).containsExactlyInAnyOrder("left", "middle", "right");
            assertThat(manager.tasks.get(called.get(2))).isNull();
            assertThat(manager.tasks.values()).hasSize(2);
        }
        assertThat(called.subList(3, called.size())).containsExactlyInAnyOrder(called.get(0), called.get(1));
        assertThat(manager.tasks.values()).isEmpty();
    }

    @Test
    void taskSetupCannotJoinItsOwnExecutorOrDeclareAnEarlyShutdown() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var rejected = new java.util.concurrent.CompletableFuture<Throwable>();
            try (var body = manager.admitTaskBody()) {
                body.reserve(1);
                manager.scheduleTaskSetup(body, () -> rejected.complete(
                        org.assertj.core.api.Assertions.catchThrowable(manager::close)));
            }
            assertThat(rejected.get(5, TimeUnit.SECONDS)).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("cannot join its own owner");
            assertThat(manager.taskAdmissions.acceptingAdmissions()).isFalse();
        }
    }

    @Test
    void shutdownDrainAttemptsEachOriginalTaskBeforeReportingTheFirstCancellationFailure() {
        var tasks = new WorkerTaskRegistry(2, TaskLifecycleMetrics.disabled());
        var first = receivedTask("drain-first");
        var second = receivedTask("drain-second");
        tasks.register(first);
        tasks.register(second);
        var cancellations = new java.util.ArrayList<String>();
        var original = new IllegalStateException("Original owner did not confirm cancellation");
        var drain = new TaskDrainExecutor(tasks, null, id -> {
            cancellations.add(id);
            if (cancellations.size() == 1) throw original;
        });

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> drain.drainAndWait(0)).isSameAs(original);
        assertThat(cancellations).containsExactlyInAnyOrder(first.taskId(), second.taskId());
        assertThat(tasks.get(first.taskId())).isSameAs(first);
        assertThat(tasks.get(second.taskId())).isSameAs(second);
    }

    private static TaskInfo receivedTask(String id) {
        var request = org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.request(
                id, "query", 0, 0, org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ, new byte[]{1});
        return new TaskInfo(id, request, Instant.now());
    }

    private static TaskInfo finishedTask(String id) {
        var info = new TaskInfo(id, org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.request(id, "query", 0, 0, org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ, "plan".getBytes(java.nio.charset.StandardCharsets.UTF_8)), Instant.now());
        assertThat(info.compareAndSetState(TaskState.RECEIVED, TaskState.RUNNING)).isTrue();
        assertThat(info.compareAndSetState(TaskState.RUNNING, TaskState.FINISHED)).isTrue();
        return info;
    }
}
