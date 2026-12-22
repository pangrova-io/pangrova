package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalReply;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFinalizationObserverRepliesTest {
    private static final String INTENT = "a".repeat(64);
    private static final String REQUEST = "b".repeat(64);
    private static final UUID RUN = new UUID(0, 10);

    @Test
    void replaysOnlyTheExactClosedObservationAndOriginalSeal() throws Exception {
        var replies = new LanceFinalizationObserverReplies(Clock.fixed(Instant.EPOCH, ZoneOffset.UTC),
                CompactionStageFrames.MAX_REPLY_BYTES);
        var original = command('c', LanceFinalizationRole.OBSERVER);
        var seal = seal(original, 30);
        assertThat(replies.reopen(original, seal)).isEmpty();
        var observed = observed(original);
        replies.retainClosed(original, seal, observed);
        assertThat(replies.reopen(original, seal)).contains(observed);
        assertThatThrownBy(() -> replies.reopen(original, seal(original, 31))).hasMessageContaining("original task seal");
        var other = command('d', LanceFinalizationRole.OBSERVER);
        assertThat(replies.reopen(other, seal(other, 30))).isEmpty();
        var producer = command('c', LanceFinalizationRole.PRODUCER);
        assertThatThrownBy(() -> replies.retainClosed(producer, seal(producer, 30), observed))
                .hasMessageContaining("Only the original joined Lance observation");
    }

    @Test
    void retainedBytesDoNotEvictALiveOriginalAndAreReclaimedWhenItExpires() throws Exception {
        var time = new AtomicLong();
        var clock = new Clock() {
            @Override public ZoneId getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(ZoneId zone) { return this; }
            @Override public Instant instant() { return Instant.ofEpochMilli(time.get()); }
        };
        var first = command('c', LanceFinalizationRole.OBSERVER);
        var next = command('d', LanceFinalizationRole.OBSERVER);
        var proof = observed(first);
        var replies = new LanceFinalizationObserverReplies(clock, 2 * LanceCompactionFinalReply.encode(proof).size());
        var firstSeal = seal(first, 10);
        var nextSeal = seal(next, 20);
        replies.retainClosed(first, firstSeal, proof);
        replies.retainClosed(next, nextSeal, observed(next));
        assertThat(replies.reopen(next, nextSeal)).isEmpty();
        assertThat(replies.reopen(first, firstSeal)).contains(proof);
        time.set(10);
        assertThat(replies.reopen(first, firstSeal)).isEmpty();
        replies.retainClosed(next, nextSeal, observed(next));
        assertThat(replies.reopen(next, nextSeal)).contains(observed(next));
    }

    private static LanceCompactionFinalCommand command(char id, LanceFinalizationRole role) {
        return new LanceCompactionFinalCommand(1, role, RUN, INTENT, String.valueOf(id).repeat(32), REQUEST);
    }

    private static TaskAdmissionSealRequest seal(LanceCompactionFinalCommand command, long deadline) {
        return TaskAdmissionSealRequest.newBuilder().setDeadlineEpochMs(deadline)
                .setAttempt(TaskAttemptId.newBuilder().setTaskId(command.taskId())).build();
    }

    private static LanceCompactionFinalJoin observed(LanceCompactionFinalCommand command) {
        var worker = new LanceCompactionFinalWorkerLease.Target("observer",
                new WorkerExecutionIdentity(new UUID(0, 1).toString(), new UUID(0, 2).toString()));
        var observed = new LanceCompactionVerifiedClosure.Observed(2, 4, 1, INTENT, REQUEST, INTENT, REQUEST, List.of(),
                List.of(new CatalogObjectMembership.Required("s3://bucket/table/data/part.lance", 4)));
        return new LanceCompactionFinalJoin(command.invocationId(), REQUEST, worker,
                new LanceCompactionFinalJoin.PhysicalReads(10, 10, 1, 0, 0),
                new LanceCompactionFinalJoin.Observation(observed));
    }
}
