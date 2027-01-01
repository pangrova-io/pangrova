package org.pangrova.server.coordinator.bootstrap;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobCandidateSelection;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

/** In-process, read-only qualification tap. No transport, storage, callback, replay or authorization. */
final class OriginalBlobConfirmationObservation implements AutoCloseable {
    private static final AtomicReference<OriginalBlobConfirmationObservation> ACTIVE = new AtomicReference<>();
    private final String query;
    private final AtomicReference<Confirmed> observed = new AtomicReference<>();

    record Confirmed(String fingerprint, String producerEndpoint, WorkerExecutionIdentity producer,
            String observerEndpoint, WorkerExecutionIdentity observer, String producerInvocation, String observerInvocation,
            String observerRequest, String selectionSha, LanceBlobStageControlResult retired, LanceBlobCandidateSelection selection,
            LanceBlobCandidateObserveResult response) {}

    private OriginalBlobConfirmationObservation(String query) {
        this.query = UUID.fromString(query).toString();
        if (!this.query.equals(query)) throw new IllegalArgumentException("Expected the original fixture query UUID");
    }

    static OriginalBlobConfirmationObservation watch(String query) {
        var watch = new OriginalBlobConfirmationObservation(query);
        if (!ACTIVE.compareAndSet(null,watch)) throw new IllegalStateException("Another qualification query is active");
        return watch;
    }

    static void confirmed(String query, java.util.function.Supplier<Confirmed> original) {
        var watch=ACTIVE.get();
        if (watch!=null && watch.query.equals(query)) watch.observed.compareAndSet(null,original.get());
    }

    Confirmed original() {
        return java.util.Objects.requireNonNull(observed.get(),"No original confirmed Blob publication was observed");
    }

    @Override public void close() { ACTIVE.compareAndSet(this,null); }
}
