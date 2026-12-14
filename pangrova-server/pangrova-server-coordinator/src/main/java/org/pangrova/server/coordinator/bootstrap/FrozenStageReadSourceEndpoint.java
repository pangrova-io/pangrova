package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.storage.FrozenStageReadAssignment;
import org.pangrova.protocol.storage.FrozenStageReadCommand;
import org.pangrova.protocol.storage.FrozenStageReadSourceExchange;

import java.util.Objects;
import java.util.function.BiFunction;

/** Scoped original read lookup on the existing independently authenticated Worker-side channel. */
@Internal
public final class FrozenStageReadSourceEndpoint {
    private FrozenStageReadSourceEndpoint() {}

    /** The resolver looks this up from the original durable event, never from a caller-selected Worker field. */
    public record Original(String workerId, FrozenStageReadAssignment assignment) {
        public Original {
            Objects.requireNonNull(workerId);
            Objects.requireNonNull(assignment);
        }
    }

    /** Exposes the exact original issuance only to the matching authenticated, registered Worker incarnation. */
    public static CompactionStageControlTransport.Endpoint<FrozenStageReadCommand> bind(
            BiFunction<IssuedCompactionStages.Peer, FrozenStageReadCommand, Original> originalReads) {
        Objects.requireNonNull(originalReads);
        return new CompactionStageControlTransport.Endpoint<>(FrozenStageReadSourceExchange.PATH,
                FrozenStageReadCommand.class, (peer, command) -> {
                    var original = Objects.requireNonNull(originalReads.apply(peer, command));
                    var attempt = original.assignment().seal().getAttempt();
                    if (!peer.id().equals(original.workerId())
                            || !peer.identity().toProto().equals(attempt.getWorkerExecutionIdentity())) {
                        throw new IllegalArgumentException("Worker is not assigned the original frozen FILE read");
                    }
                    var response = FrozenStageReadSourceExchange.Opened.from(command, original.assignment());
                    return CompactionStageFrames.encode(response, FrozenStageReadSourceExchange.MAX_BYTES);
                }, FrozenStageReadCommand.MAX_BYTES);
    }
}
