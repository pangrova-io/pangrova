package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalReply;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.IOException;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Bounded replay of closed observations on the same Worker, never a new execution or a durable receipt. */
final class LanceFinalizationObserverReplies {
    private static final int MAX_ENTRIES = 64;
    private final Map<LanceCompactionFinalCommand, Joined> joined = new HashMap<>();
    private final Clock clock;
    private final int byteBudget;
    private int retainedBytes;

    LanceFinalizationObserverReplies(Clock clock, int byteBudget) {
        if (byteBudget <= 0 || byteBudget > CompactionStageFrames.MAX_REPLY_BYTES) {
            throw new IllegalArgumentException("Lance observer reply retention needs a bounded byte budget");
        }
        this.clock = Objects.requireNonNull(clock);
        this.byteBudget = byteBudget;
    }

    void retainClosed(LanceCompactionFinalCommand command, TaskAdmissionSealRequest seal,
            LanceCompactionFinalJoin reply) throws IOException {
        if (command.role() != LanceFinalizationRole.OBSERVER || reply.outcome().role() != LanceFinalizationRole.OBSERVER
                || !command.invocationId().equals(reply.invocationId())
                || !command.requestSha256().equals(reply.requestSha256())
                || !command.taskId().equals(seal.getAttempt().getTaskId())) {
            throw new IllegalArgumentException("Only the original joined Lance observation is replayable");
        }
        var frame = LanceCompactionFinalReply.encode(reply);
        // FrameBuffer begins at 256, then at most doubles its previously occupied capacity.
        int charge = Math.min(CompactionStageFrames.MAX_REPLY_BYTES, Math.max(256, 2 * frame.size()));
        synchronized (joined) {
            long now = clock.millis();
            expire(now);
            if (seal.getDeadlineEpochMs() <= now || joined.size() >= MAX_ENTRIES
                    || charge > byteBudget - retainedBytes || joined.containsKey(command)) return;
            joined.put(command, new Joined(seal, frame, charge));
            retainedBytes += charge;
        }
    }

    Optional<LanceCompactionFinalJoin> reopen(LanceCompactionFinalCommand command, TaskAdmissionSealRequest seal)
            throws IOException {
        Joined retained;
        synchronized (joined) {
            expire(clock.millis());
            retained = joined.get(command);
            if (retained == null) return Optional.empty();
            if (!retained.seal().equals(seal)) {
                throw new IllegalArgumentException("Lance observer replay changed its original task seal");
            }
        }
        return Optional.of(LanceCompactionFinalReply.decode(retained.frame(), LanceFinalizationRole.OBSERVER));
    }

    private void expire(long now) {
        var iterator = joined.values().iterator();
        while (iterator.hasNext()) {
            var record = iterator.next();
            if (record.seal().getDeadlineEpochMs() <= now) {
                retainedBytes -= record.charge();
                iterator.remove();
            }
        }
    }

    private record Joined(TaskAdmissionSealRequest seal, CompactionStageFrames.Frame frame, int charge) {}
}
