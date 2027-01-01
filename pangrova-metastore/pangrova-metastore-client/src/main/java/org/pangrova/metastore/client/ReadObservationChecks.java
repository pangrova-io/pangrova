package org.pangrova.metastore.client;

import io.grpc.Status;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;

/** Shared read-cut checks. Only short-lived observations carry the five-second authority bound. */
final class ReadObservationChecks {
    private static final Duration MAX_OBSERVATION = Duration.ofSeconds(5);

    private ReadObservationChecks() {}

    static Instant requireCut(ReadRoute expected, ReadRoute actual, RaftLogId applied, boolean hasCellRevision,
            long cellRevision, AnchorInstant observedAt, Instant deadline) {
        if (!hasCellRevision || cellRevision == 0 || Long.compareUnsigned(cellRevision, applied.getIndex()) > 0) {
            throw Status.DATA_LOSS.withDescription("Invalid selected source cell revision").asRuntimeException();
        }
        return requireReadCut(expected, actual, applied, observedAt, deadline);
    }

    /** Exact current selected read cut without a single cell revision. */
    static Instant requireReadCut(ReadRoute expected, ReadRoute actual, RaftLogId applied,
            AnchorInstant observedAt, Instant deadline) {
        if (!actual.equals(expected)) {
            throw Status.DATA_LOSS.withDescription("Changed selected source route").asRuntimeException();
        }
        return requireObservation(expected, applied, observedAt, deadline);
    }

    static Instant requireObservation(ReadRoute route, RaftLogId applied, AnchorInstant observedAt, Instant deadline) {
        if (!applied.hasTerm() || !applied.hasNodeId() || !applied.hasIndex() || applied.getIndex() == 0
                || Long.compareUnsigned(applied.getIndex(), route.getDirectoryRevision()) < 0) {
            throw Status.DATA_LOSS.withDescription("Wrong selected current source read cut").asRuntimeException();
        }
        Instant observed = requireInstant(observedAt, "Invalid source observation timestamp");
        if (!observed.isBefore(deadline) || observed.isAfter(Instant.now())) {
            throw Status.DATA_LOSS.withDescription("Source observation outside the read deadline")
                    .asRuntimeException();
        }
        return observed;
    }

    static Instant requireInstant(AnchorInstant value, String message) {
        try {
            return MetaWireCodec.decodeInstant(value);
        } catch (IllegalArgumentException | DateTimeException malformed) {
            throw Status.DATA_LOSS.withDescription(message).withCause(malformed).asRuntimeException();
        }
    }

    /** The proof can expire at the request deadline, but cannot be used at its own expiry. */
    static Instant requireExpiry(Instant observed, AnchorInstant expiresAt, Instant deadline, String message) {
        Instant expires = requireInstant(expiresAt, message);
        Instant now = Instant.now();
        if (now.isBefore(observed) || !now.isBefore(expires) || expires.isAfter(deadline)
                || Duration.between(observed, expires).compareTo(MAX_OBSERVATION) > 0) {
            throw Status.DATA_LOSS.withDescription(message).asRuntimeException();
        }
        return expires;
    }

    /** A proof may narrow a physical call without extending or replacing the original workflow budget. */
    record ProofExpiry(long readStarted, long budgetNanos, Instant sampledAt, Instant wallExpiry) {
        static ProofExpiry from(long started, Instant observed, Instant expires, Instant now, long workflowRemaining) {
            long bound = now.isBefore(observed) || !now.isBefore(expires)
                    ? 0 : Duration.between(now, expires).toNanos();
            return new ProofExpiry(started, Math.min(bound, workflowRemaining), now, expires);
        }

        long remainingNanos(Instant now, long monotonicNow) {
            long elapsed = monotonicNow - readStarted;
            if (elapsed < 0 || elapsed >= budgetNanos || now.isBefore(sampledAt) || !now.isBefore(wallExpiry)) {
                return 0;
            }
            return Math.min(budgetNanos - elapsed, Duration.between(now, wallExpiry).toNanos());
        }

        boolean live(Instant now, long monotonicNow) {
            return remainingNanos(now, monotonicNow) > 0;
        }
    }
}
