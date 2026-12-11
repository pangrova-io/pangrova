package org.pangrova.persistence.generation.api.generatedvalue;

import org.pangrova.common.api.annotation.Experimental;

import org.pangrova.persistence.query.api.commit.WriteCommitEntry;

import java.util.List;

/** Owns atomic generated-build submission and acknowledgement of its authenticated COMMITTED write. */
@org.pangrova.common.api.annotation.Internal
@Experimental
public interface GeneratedValueBuildSubmissionStore {
    /** Reauthenticates the original COMMITTED write before the real connector hold is acquired. */
    default GeneratedValueSnapshotPin reserveSnapshotPin(WriteCommitEntry write,
            GeneratedValueSnapshotPin.Reservation request) {
        throw new UnsupportedOperationException("Original generated snapshot retention is unavailable");
    }

    /** Records the actual validated connector hold under the same original authorized write. */
    default GeneratedValueSnapshotPin markSnapshotPinPinned(WriteCommitEntry write,
            GeneratedValueSnapshotPin.Reservation request, java.time.Instant now) {
        throw new UnsupportedOperationException("Original generated snapshot retention is unavailable");
    }

    /** Persists every declared build and descriptor and acknowledges the exact redo anchor in one transaction. */
    void submitCommittedBuilds(WriteCommitEntry write, List<GeneratedValueBuildSubmission> builds);
}
