package org.pangrova.persistence.materialization.api.lifecycle;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.materialization.RetainedReadRelease;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Scope;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Selection;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Internal positive release of the original held member set after durable execution retirement. */
@Internal
public interface MaterializationRetainedReadReleaseStore {
    int MAX_CANDIDATE_PAGE = 256;

    /** A bounded scheduling hint, never connector mutation authority. */
    record PendingMember(AttemptId attempt, RetainedReadRole role) {
        public PendingMember {
            Objects.requireNonNull(attempt, "attempt");
            Objects.requireNonNull(role, "role");
        }
    }

    /** Original positively drained, release-eligible and not-yet-confirmed members; begin revalidates all evidence. */
    List<PendingMember> pendingAfter(Optional<PendingMember> after, int limit);

    /** Immutable persisted role identity. A confirmed intent is historical, not permission for more I/O. */
    record Intent(UUID id, UUID terminalEvent, Scope scope, Selection selection,
            Optional<String> confirmedMetadataLocation) {
        public Intent {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(terminalEvent, "terminalEvent");
            Objects.requireNonNull(scope, "scope");
            Objects.requireNonNull(selection, "selection");
            confirmedMetadataLocation = Objects.requireNonNull(confirmedMetadataLocation, "confirmedMetadataLocation");
        }

        public RetainedReadRelease.Request request() {
            return new RetainedReadRelease.Request(id, selection.expectedPin(scope), selection.selectedSnapshot(),
                    selection.sourceIdentity(), selection.identity().tableUuid(), selection.identity().location());
        }

        public boolean confirmed() { return confirmedMetadataLocation.isPresent(); }
    }

    /** Commits intent before any connector mutation. Only exact positive retired original roles qualify. */
    Intent begin(AttemptId attempt, RetainedReadRole role);

    /** First observation is immutable; final confirmation releases the original base reader atomically when present. */
    Intent confirm(Intent expected, RetainedReadRelease.Receipt observed, String catalogSha256);
}
