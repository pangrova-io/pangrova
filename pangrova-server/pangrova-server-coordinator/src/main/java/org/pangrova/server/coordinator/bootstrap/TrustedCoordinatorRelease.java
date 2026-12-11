package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

import java.util.Objects;
import java.util.Optional;

/** Independent role statements supplied only by the existing trusted deployment owner. */
@Internal
public record TrustedCoordinatorRelease(Optional<TrustedReleaseEvidence.VerifiedRole> synchronous,
        TrustedDatasetRelease datasets, Optional<TrustedReleaseEvidence.VerifiedRole> retainedHistory,
        TrustedRealtimeEventRelease realtimeEvents) {
    public TrustedCoordinatorRelease {
        Objects.requireNonNull(synchronous);
        Objects.requireNonNull(datasets);
        Objects.requireNonNull(retainedHistory);
        Objects.requireNonNull(realtimeEvents);
    }
}
