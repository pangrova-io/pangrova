package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.enums.StreamLifecycleState;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.RejectedExecutionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcStreamAdmissionTest {

    @Test
    void boundsOutstandingBatchesAndRotatesFairlyAcrossNormalStreams() {
        var admission = new CdcStreamAdmission(2, Duration.ofSeconds(5));
        var queue = new ArrayDeque<Runnable>();
        var completed = new ArrayList<String>();
        var running = Map.of("c", stream("c"), "b", stream("b"), "a", stream("a"));

        offer(admission, running, queue, completed);
        assertThat(queue).hasSize(2);
        assertThat(admission.activeCount()).isEqualTo(2);
        offer(admission, running, queue, completed);
        assertThat(queue).hasSize(2); // repeated reconciler ticks cannot enqueue an unbounded backlog

        queue.removeFirst().run();
        offer(admission, running, queue, completed);
        assertThat(queue).hasSize(2);
        queue.removeFirst().run();
        offer(admission, running, queue, completed);
        assertThat(queue).hasSize(2);
        queue.removeFirst().run();
        queue.removeFirst().run();
        assertThat(completed).containsExactly("a", "b", "c", "a");
        assertThat(admission.activeCount()).isZero();
    }

    @Test
    void fastCompletionsDoNotRefillTheCurrentPass() {
        var admission = new CdcStreamAdmission(2, Duration.ofSeconds(5));
        var queue = new ArrayDeque<Runnable>();
        var completed = new ArrayList<String>();
        var a = stream("a");
        var running = Map.of("a", a, "b", stream("b"), "c", stream("c"), "d", stream("d"));

        offer(admission, Map.of("a", a), queue, completed);
        admission.offer(running, value -> true, Runnable::run,
                state -> completed.add(state.streamName()), () -> {}, false);
        assertThat(completed).containsExactly("b");
        assertThat(admission.activeCount()).isOne();

        queue.removeFirst().run();
        admission.offer(running, value -> true, Runnable::run,
                state -> completed.add(state.streamName()), () -> {}, false);
        assertThat(completed).containsExactly("b", "a", "c", "d");
        assertThat(admission.activeCount()).isZero();
    }

    @Test
    void skipsOccupiedAndIneligibleDefinitionsAndResumesAfterAChangedSnapshot() {
        var admission = new CdcStreamAdmission(2, Duration.ofSeconds(5));
        var queue = new ArrayDeque<Runnable>();
        var completed = new ArrayList<StreamState>();
        var a = stream("a");
        var b = stream("b");
        var c = stream("c");
        admission.offer(Map.of("a", a, "b", b), value -> value != b, queue::add, completed::add, () -> {}, false);
        assertThat(queue).hasSize(1);
        var nextA = a.withReacquisition("coordinator");
        admission.offer(Map.of("a", nextA, "b", b, "c", c), value -> value != b,
                queue::add, completed::add, () -> {}, false);
        assertThat(queue).hasSize(2); // changed a still occupies its original local slot
        queue.removeFirst().run();
        queue.removeFirst().run();

        admission.offer(Map.of("a", nextA), value -> true, queue::add, completed::add, () -> {}, false);
        assertThat(queue).hasSize(1);
        queue.removeFirst().run();
        assertThat(completed).containsExactly(a, c, nextA);
        assertThat(admission.activeCount()).isZero();
    }

    @Test
    void rejectedSubmissionAndBatchFailureReleaseOnlyTheirOriginalLocalReservation() {
        var admission = new CdcStreamAdmission(1, Duration.ofSeconds(5));
        var running = Map.of("a", stream("a"));
        assertThatThrownBy(() -> admission.offer(running, value -> true,
                task -> { throw new RejectedExecutionException("executor stopped"); },
                value -> { throw new AssertionError("Not submitted"); }, () -> {}, false))
                .isInstanceOf(RejectedExecutionException.class);
        assertThat(admission.activeCount()).isZero();

        var queue = new ArrayDeque<Runnable>();
        admission.offer(running, value -> true, queue::add,
                value -> { throw new IllegalStateException("ordinary batch failure"); }, () -> {}, false);
        assertThatThrownBy(() -> queue.removeFirst().run()).isInstanceOf(IllegalStateException.class);
        assertThat(admission.activeCount()).isZero();

        var completed = new ArrayList<String>();
        admission.offer(running, value -> true, queue::add,
                state -> completed.add(state.streamName()), () -> {}, true);
        queue.removeFirst().run();
        assertThat(completed).containsExactly("a");
        assertThat(admission.activeCount()).isZero();
    }

    @Test
    void completedDataBatchTriggersImmediateNextPassAfterSlotReleaseWithoutPollingIdlePeers() {
        var clock = new java.util.concurrent.atomic.AtomicLong();
        var admission = new CdcStreamAdmission(2, Duration.ofSeconds(5), clock::get);
        var queue = new ArrayDeque<Runnable>();
        var hints = new ArrayList<Integer>();
        var a = stream("a");
        var b = stream("b");
        var running = Map.of("a", a, "b", b);
        var completed = new ArrayList<String>();
        java.util.function.Predicate<StreamState> execute = state -> {
            completed.add(state.streamName());
            return state == a;
        };
        Runnable hint = () -> hints.add(admission.activeCount());
        admission.offer(running, value -> true, queue::add, execute, hint, false);
        queue.removeLast().run(); // stream b observed idle
        assertThat(hints).isEmpty();
        queue.removeFirst().run(); // stream a finished publication and checkpoint acknowledgement
        assertThat(hints).containsExactly(0);
        admission.offer(running, value -> true, queue::add, execute, hint, false);
        assertThat(queue).hasSize(1); // a continues, idle b does not re-open on its peer's hint
        queue.removeFirst().run();
        assertThat(completed).containsExactly("b", "a", "a");

        // The ordinary periodic pass still observes idle streams without waiting a second tick.
        admission.offer(running, value -> true, queue::add, execute, hint, true);
        assertThat(queue).hasSize(2);
        queue.removeFirst().run();
        queue.removeFirst().run();
        var changed = b.withReacquisition("coordinator");
        admission.offer(Map.of("b", changed), value -> true, queue::add, execute, hint, false);
        assertThat(queue).hasSize(1); // committed new definition bypasses only stale local cooldown
        queue.removeFirst().run();
        assertThat(admission.activeCount()).isZero();
    }

    @Test
    void idleCohortsContinueFiniteCommittedSweepWithoutWaitingForEachPeriodicTick() {
        var clock = new java.util.concurrent.atomic.AtomicLong();
        var admission = new CdcStreamAdmission(2, Duration.ofSeconds(5), clock::get);
        var queued = new ArrayDeque<Runnable>();
        var completed = new ArrayList<String>();
        var hints = new ArrayList<Integer>();
        Map<String, StreamState> running = java.util.stream.IntStream.range(0, 9).boxed()
                .collect(java.util.stream.Collectors.toUnmodifiableMap(i -> "s" + i, i -> stream("s" + i)));
        java.util.function.Predicate<StreamState> execute = state -> {
            completed.add(state.streamName());
            // Some ordinary idle probes take longer than the cooldown itself. They
            // still cannot rewind this finite sweep or starve a later ready peer.
            clock.addAndGet(Duration.ofSeconds(6).toNanos());
            return false;
        };
        Runnable hint = () -> hints.add(admission.activeCount());
        admission.offer(running, value -> true, queued::add, execute, hint, true);
        for (int pass = 0; pass < 5; pass++) {
            assertThat(queued.size()).isBetween(1, 2);
            int before = hints.size();
            while (!queued.isEmpty()) queued.removeFirst().run();
            assertThat(admission.activeCount()).isZero();
            if (pass < 4) {
                assertThat(hints.size()).isGreaterThan(before);
                // The actual runtime coalesces multiple completion hints into one pass.
                admission.offer(running, value -> true, queued::add, execute, hint, false);
            } else {
                assertThat(hints.size()).isEqualTo(before);
            }
        }
        assertThat(completed).containsExactly("s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8");
        assertThat(queued).isEmpty();
        // A previously coalesced completion hint can arrive after this sweep ends.
        // Even if idle cooldowns have elapsed, it must not start an idle spin.
        admission.offer(running, value -> true, queued::add, execute, hint, false);
        assertThat(queued).isEmpty();
    }

    @Test
    void committedSnapshotChangeWhileSlotsOccupiedContinuesAfterIdleRelease() {
        var admission = new CdcStreamAdmission(1, Duration.ofSeconds(5), () -> 0);
        var queue = new ArrayDeque<Runnable>();
        var completed = new ArrayList<String>();
        var hints = new ArrayList<Integer>();
        var a = stream("a");
        var first = Map.of("a", a);
        var next = Map.of("a", a, "b", stream("b"), "c", stream("c"));
        java.util.function.Predicate<StreamState> execute = state -> {
            completed.add(state.streamName());
            return false;
        };
        Runnable hint = () -> hints.add(admission.activeCount());
        admission.offer(first, value -> true, queue::add, execute, hint, false);
        admission.offer(next, value -> true, queue::add, execute, hint, false);
        assertThat(queue).hasSize(1);
        queue.removeFirst().run();
        assertThat(hints).containsExactly(0);
        admission.offer(next, value -> true, queue::add, execute, hint, false);
        queue.removeFirst().run();
        admission.offer(next, value -> true, queue::add, execute, hint, false);
        queue.removeFirst().run();
        assertThat(completed).containsExactly("a", "b", "c");
        // The remaining name was already cooled; at most one terminal scan, no new dispatch.
        admission.offer(next, value -> true, queue::add, execute, hint, false);
        assertThat(queue).isEmpty();
    }

    private static void offer(CdcStreamAdmission admission, Map<String, StreamState> running,
            ArrayDeque<Runnable> queue, List<String> completed) {
        admission.offer(running, value -> true, queue::add,
                state -> completed.add(state.streamName()), () -> {}, false);
    }

    private static StreamState stream(String name) {
        return StreamState.builder().streamName(name).tenantId("tenant").checkpointId(name + "-checkpoint")
                .lifecycleState(StreamLifecycleState.RUNNING).targetTable("lake.db.events")
                .sourceProvider("kafka").sourceProperties(Map.of("topic", name)).sourceFormat("json")
                .creatorIdentity("owner").coordinatorId("coordinator").epoch(1)
                .createdAt(Instant.EPOCH).updatedAt(Instant.EPOCH).build();
    }
}
