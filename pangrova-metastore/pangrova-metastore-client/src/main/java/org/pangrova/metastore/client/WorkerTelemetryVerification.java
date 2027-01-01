package org.pangrova.metastore.client;

import org.pangrova.protocol.meta.v1.WorkerTelemetryPeerGrant;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/** A local typed result produced only by the strict selected MetaClient response path; not a transferable grant. */
public sealed interface WorkerTelemetryVerification
        permits WorkerTelemetryVerification.Verified, WorkerTelemetryVerification.Unavailable {
    final class Verified implements WorkerTelemetryVerification {
        private final WorkerTelemetryPeerGrant observation;
        private final MetaCallDeadline deadline;
        private final AtomicBoolean consumed = new AtomicBoolean();

        Verified(WorkerTelemetryPeerGrant observation, MetaCallDeadline originalDeadline) {
            this.observation = Objects.requireNonNull(observation);
            this.deadline = Objects.requireNonNull(originalDeadline);
        }

        MetaCallDeadline originalBudget() { return deadline; }

        /** One use by the actual local receiver; no repeated freshness from a prior observation. */
        WorkerTelemetryPeerGrant claim() {
            if (!consumed.compareAndSet(false, true)) {
                throw new IllegalStateException("Telemetry proof already consumed");
            }
            try {
                // This is the same clock budget that began before the original mTLS RPC.
                deadline.requireLive();
                return observation;
            } catch (io.grpc.StatusRuntimeException stale) {
                throw io.grpc.Status.UNAVAILABLE.withDescription("Worker telemetry observation expired")
                        .withCause(stale).asRuntimeException();
            }
        }
    }

    final class Unavailable implements WorkerTelemetryVerification {
        private final WorkerUnavailable reason;

        Unavailable(WorkerUnavailable reason) {
            this.reason = Objects.requireNonNull(reason);
        }

        public WorkerUnavailable reason() { return reason.toBuilder().build(); }
    }
}
