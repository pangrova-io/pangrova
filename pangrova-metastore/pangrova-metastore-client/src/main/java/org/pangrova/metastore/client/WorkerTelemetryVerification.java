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
        private final AtomicBoolean consumed = new AtomicBoolean();

        Verified(WorkerTelemetryPeerGrant observation) {
            this.observation = Objects.requireNonNull(observation);
        }

        /** One use by the actual local receiver; no repeated freshness from a prior observation. */
        public WorkerTelemetryPeerGrant claim() {
            if (!consumed.compareAndSet(false, true)) {
                throw new IllegalStateException("Telemetry proof already consumed");
            }
            return observation;
        }
    }

    final class Unavailable implements WorkerTelemetryVerification {
        private final WorkerUnavailable reason;

        Unavailable(WorkerUnavailable reason) {
            this.reason = Objects.requireNonNull(reason);
        }

        public WorkerUnavailable reason() { return reason; }
    }
}
