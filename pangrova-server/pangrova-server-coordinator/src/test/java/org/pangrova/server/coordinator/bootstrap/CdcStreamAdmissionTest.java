package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.enums.StreamLifecycleState;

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
        var admission = new CdcStreamAdmission(2);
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
        var admission = new CdcStreamAdmission(2);
        var queue = new ArrayDeque<Runnable>();
        var completed = new ArrayList<String>();
        var a = stream("a");
        var running = Map.of("a", a, "b", stream("b"), "c", stream("c"), "d", stream("d"));

        offer(admission, Map.of("a", a), queue, completed);
        admission.offer(running, value -> true, Runnable::run, state -> completed.add(state.streamName()));
        assertThat(completed).containsExactly("b");
        assertThat(admission.activeCount()).isOne();

        queue.removeFirst().run();
        admission.offer(running, value -> true, Runnable::run, state -> completed.add(state.streamName()));
        assertThat(completed).containsExactly("b", "a", "c", "d");
        assertThat(admission.activeCount()).isZero();
    }

    @Test
    void skipsOccupiedAndIneligibleDefinitionsAndResumesAfterAChangedSnapshot() {
        var admission = new CdcStreamAdmission(2);
        var queue = new ArrayDeque<Runnable>();
        var completed = new ArrayList<StreamState>();
        var a = stream("a");
        var b = stream("b");
        var c = stream("c");
        admission.offer(Map.of("a", a, "b", b), value -> value != b, queue::add, completed::add);
        assertThat(queue).hasSize(1);
        var nextA = a.withReacquisition("coordinator");
        admission.offer(Map.of("a", nextA, "b", b, "c", c), value -> value != b,
                queue::add, completed::add);
        assertThat(queue).hasSize(2); // changed a still occupies its original local slot
        queue.removeFirst().run();
        queue.removeFirst().run();

        admission.offer(Map.of("a", nextA), value -> true, queue::add, completed::add);
        assertThat(queue).hasSize(1);
        queue.removeFirst().run();
        assertThat(completed).containsExactly(a, c, nextA);
        assertThat(admission.activeCount()).isZero();
    }

    @Test
    void rejectedSubmissionAndBatchFailureReleaseOnlyTheirOriginalLocalReservation() {
        var admission = new CdcStreamAdmission(1);
        var running = Map.of("a", stream("a"));
        assertThatThrownBy(() -> admission.offer(running, value -> true,
                task -> { throw new RejectedExecutionException("executor stopped"); },
                value -> { throw new AssertionError("Not submitted"); }))
                .isInstanceOf(RejectedExecutionException.class);
        assertThat(admission.activeCount()).isZero();

        var queue = new ArrayDeque<Runnable>();
        admission.offer(running, value -> true, queue::add,
                value -> { throw new IllegalStateException("ordinary batch failure"); });
        assertThatThrownBy(() -> queue.removeFirst().run()).isInstanceOf(IllegalStateException.class);
        assertThat(admission.activeCount()).isZero();

        var completed = new ArrayList<String>();
        offer(admission, running, queue, completed);
        queue.removeFirst().run();
        assertThat(completed).containsExactly("a");
        assertThat(admission.activeCount()).isZero();
    }

    private static void offer(CdcStreamAdmission admission, Map<String, StreamState> running,
            ArrayDeque<Runnable> queue, List<String> completed) {
        admission.offer(running, value -> true, queue::add, state -> completed.add(state.streamName()));
    }

    private static StreamState stream(String name) {
        return StreamState.builder().streamName(name).tenantId("tenant").checkpointId(name + "-checkpoint")
                .lifecycleState(StreamLifecycleState.RUNNING).targetTable("lake.db.events")
                .sourceProvider("kafka").sourceProperties(Map.of("topic", name)).sourceFormat("json")
                .creatorIdentity("owner").coordinatorId("coordinator").epoch(1)
                .createdAt(Instant.EPOCH).updatedAt(Instant.EPOCH).build();
    }
}
