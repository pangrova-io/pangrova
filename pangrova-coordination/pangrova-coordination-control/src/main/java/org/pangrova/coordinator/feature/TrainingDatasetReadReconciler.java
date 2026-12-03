package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;

import java.time.Clock;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Observes close intent for local reads independently, then runs bounded durable recovery.
 * Cancellation requests are not physical drain evidence.
 */
final class TrainingDatasetReadReconciler {
    private static final int MAX_RECOVERED_READS_PER_POLL = 32;

    private TrainingDatasetReadReconciler() { }

    /**
     * The service owns the pending entries (including in-flight drain state).
     * Remove only the exact observed entry, never a replacement.
     */
    static <T> void poll(ConcurrentMap<String, T> localReads, Function<T, ReadRequest> requestOf,
            TrainingDatasetLifecycleStore lifecycle, Predicate<String> queryRetired,
            Consumer<String> cancelRead, Clock clock) {
        RuntimeException localFailure = null;
        for (var entry : localReads.entrySet()) {
            T pending = entry.getValue();
            try {
                var request = requestOf.apply(pending);
                if (reconcileLocal(request, lifecycle, queryRetired, cancelRead, clock)) {
                    localReads.remove(request.readId(), pending);
                }
            } catch (RuntimeException failure) {
                // Do not abandon other readers or discard this unresolved entry.
                // A fresh contextual exception also handles a dependency throwing
                // the same exception instance for several reads in this poll.
                var contextual = new IllegalStateException(
                        "Training Dataset read close reconciliation failed: " + entry.getKey(), failure);
                if (localFailure == null) localFailure = contextual;
                else localFailure.addSuppressed(contextual);
            }
        }
        try {
            // Recovery must run independently of local errors and does not depend
            // on in-memory ownership reconstructed from a previous process.
            lifecycle.reconcileRetiredSnapshotReads(MAX_RECOVERED_READS_PER_POLL, clock.instant());
        } catch (RuntimeException failure) {
            if (localFailure == null) throw failure;
            localFailure.addSuppressed(failure);
        }
        if (localFailure != null) throw localFailure;
    }

    /** True means the local registration may be forgotten; no new durable drain authority is created. */
    private static boolean reconcileLocal(ReadRequest request, TrainingDatasetLifecycleStore lifecycle,
            Predicate<String> queryRetired, Consumer<String> cancelRead, Clock clock) {
        var lease = lifecycle.findRead(request.key().id().tenantId(), request.readId());
        if (request.strategy() == TrainingDatasetReadStrategy.SNAPSHOT && queryRetired.test(request.readId())) {
            return lease.isEmpty() || lifecycle.reconcileSnapshotRead(request, clock.instant());
        }
        if (lease.isPresent() && lease.orElseThrow().state() == TrainingDatasetReadState.DRAINED) {
            return true;
        }
        if ((lease.isPresent() && lease.orElseThrow().state() == TrainingDatasetReadState.CLOSING)
                || !request.expiresAt().isAfter(clock.instant())) {
            cancelRead.accept(request.readId());
        }
        return false;
    }
}
