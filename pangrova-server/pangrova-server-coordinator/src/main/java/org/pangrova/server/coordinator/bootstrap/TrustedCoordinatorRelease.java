package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

import java.util.Objects;
import java.util.Optional;

/** Independent role statements supplied only by the existing trusted deployment owner. */
@Internal
public record TrustedCoordinatorRelease(Optional<TrustedReleaseEvidence.VerifiedRole> synchronous,
        TrustedDatasetRelease datasets, Optional<TrustedReleaseEvidence.VerifiedRole> retainedHistory,
        TrustedRealtimeEventRelease realtimeEvents,
        Optional<TrustedReleaseEvidence.VerifiedRole> generatedSource,
        TrustedExternalLanceRegistration externalRegistration,
        TrustedExternalTableMetadataRelease externalMetadata, Optional<TrustedExactStageRelease> exactStage) {
    public TrustedCoordinatorRelease {
        Objects.requireNonNull(synchronous);
        Objects.requireNonNull(datasets);
        Objects.requireNonNull(retainedHistory);
        Objects.requireNonNull(realtimeEvents);
        Objects.requireNonNull(generatedSource);
        Objects.requireNonNull(externalRegistration);
        Objects.requireNonNull(externalMetadata);
        Objects.requireNonNull(exactStage);
    }

    /** Existing release owners retain the governed Stage path without enrolling any exact destination. */
    public TrustedCoordinatorRelease(Optional<TrustedReleaseEvidence.VerifiedRole> synchronous,
            TrustedDatasetRelease datasets, Optional<TrustedReleaseEvidence.VerifiedRole> retainedHistory,
            TrustedRealtimeEventRelease realtimeEvents, Optional<TrustedReleaseEvidence.VerifiedRole> generatedSource,
            TrustedExternalLanceRegistration externalRegistration,
            TrustedExternalTableMetadataRelease externalMetadata) {
        this(synchronous, datasets, retainedHistory, realtimeEvents, generatedSource, externalRegistration,
                externalMetadata, Optional.empty());
    }

    /** Preserve the prior independently qualified roles without enabling generated-source observation. */
    public TrustedCoordinatorRelease(Optional<TrustedReleaseEvidence.VerifiedRole> synchronous,
            TrustedDatasetRelease datasets, Optional<TrustedReleaseEvidence.VerifiedRole> retainedHistory,
            TrustedRealtimeEventRelease realtimeEvents, Optional<TrustedReleaseEvidence.VerifiedRole> generatedSource,
            TrustedExternalLanceRegistration externalRegistration) {
        this(synchronous, datasets, retainedHistory, realtimeEvents, generatedSource, externalRegistration,
                TrustedExternalTableMetadataRelease.unavailable());
    }

    public TrustedCoordinatorRelease(Optional<TrustedReleaseEvidence.VerifiedRole> synchronous,
            TrustedDatasetRelease datasets, Optional<TrustedReleaseEvidence.VerifiedRole> retainedHistory,
            TrustedRealtimeEventRelease realtimeEvents, Optional<TrustedReleaseEvidence.VerifiedRole> generatedSource) {
        this(synchronous, datasets, retainedHistory, realtimeEvents, generatedSource,
                TrustedExternalLanceRegistration.unavailable());
    }

    public TrustedCoordinatorRelease(Optional<TrustedReleaseEvidence.VerifiedRole> synchronous,
            TrustedDatasetRelease datasets, Optional<TrustedReleaseEvidence.VerifiedRole> retainedHistory,
            TrustedRealtimeEventRelease realtimeEvents) {
        this(synchronous, datasets, retainedHistory, realtimeEvents, Optional.empty());
    }
}
