package org.pangrova.connector.api.materialization;

import java.time.Instant;
import java.util.Objects;
import org.pangrova.common.api.annotation.Internal;

import static org.pangrova.common.validation.Preconditions.requireText;

/**
 * Observes ordinary original source holds without acquiring, releasing, or
 * qualifying a read. The caller retains its existing attempt and provider ownership.
 */
@Internal
public interface OrdinarySourceHoldObserver {
    /** Captures the actual immutable physical endpoint before the existing pin call. */
    Selection select(PinnedSource intended);

    /** Positively observes that exact same physical hold through the SDK. */
    Acquisition acquireObservation(Selection selected);

    /** Positively observes that the original physical hold is gone after release. */
    ReleaseObservation observeRelease(Selection selected);

    /** The original pin value and independently observed physical identity. */
    record Selection(PinnedSource intended, long snapshotId, String sourceIdentity,
            String tableUuid, String tableLocation, String holderReference) {
        public Selection {
            Objects.requireNonNull(intended, "intended");
            if (snapshotId <= 0) {
                throw new IllegalArgumentException("Ordinary hold requires a physical snapshot");
            }
            sourceIdentity = requireText(sourceIdentity, "sourceIdentity");
            tableUuid = requireText(tableUuid, "tableUuid");
            tableLocation = requireText(tableLocation, "tableLocation");
            holderReference = requireText(holderReference, "holderReference");
        }
    }

    /** Produced only after the SDK confirms the original holder and immutable version. */
    record Acquisition(Selection observed, Instant observedAt) {
        public Acquisition {
            Objects.requireNonNull(observed, "observed");
            Objects.requireNonNull(observedAt, "observedAt");
        }
    }

    /** Produced only after the exact original holder is observed absent. */
    record ReleaseObservation(Selection observed, Instant observedAt) {
        public ReleaseObservation {
            Objects.requireNonNull(observed, "observed");
            Objects.requireNonNull(observedAt, "observedAt");
        }
    }
}
