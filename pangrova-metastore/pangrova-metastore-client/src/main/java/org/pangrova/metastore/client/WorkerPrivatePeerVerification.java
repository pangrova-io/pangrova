package org.pangrova.metastore.client;

import io.grpc.Status;
import org.pangrova.protocol.meta.v1.WorkerPrivatePeerObservation;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/** Local one-use authenticated identity observation. Not a transferable private task/provider grant. */
public sealed interface WorkerPrivatePeerVerification
        permits WorkerPrivatePeerVerification.Verified, WorkerPrivatePeerVerification.Unavailable {
    final class Verified implements WorkerPrivatePeerVerification {
        private final WorkerPrivatePeerObservation observation;
        private final MetaCallDeadline deadline;
        private final AtomicBoolean consumed = new AtomicBoolean();

        Verified(WorkerPrivatePeerObservation observation, MetaCallDeadline deadline) {
            this.observation = Objects.requireNonNull(observation);
            this.deadline = Objects.requireNonNull(deadline);
        }

        /** Consume once, still inside the current hard lease and current cut. */
        public WorkerPrivatePeerObservation claim() {
            if (!consumed.compareAndSet(false, true)) {
                throw new IllegalStateException("Private Worker identity observation already consumed");
            }
            try {
                deadline.requireLive();
                RegistryReplyCodec.requireLivePrivatePeer(observation);
                deadline.requireLive();
                return observation.toBuilder().build();
            } catch (IllegalArgumentException | io.grpc.StatusRuntimeException stale) {
                throw Status.UNAVAILABLE.withDescription("Private Worker identity observation expired")
                        .withCause(stale).asRuntimeException();
            }
        }
    }

    final class Unavailable implements WorkerPrivatePeerVerification {
        private final WorkerUnavailable reason;

        Unavailable(WorkerUnavailable reason) {
            this.reason = Objects.requireNonNull(reason);
        }

        public WorkerUnavailable reason() { return reason.toBuilder().build(); }
    }
}
