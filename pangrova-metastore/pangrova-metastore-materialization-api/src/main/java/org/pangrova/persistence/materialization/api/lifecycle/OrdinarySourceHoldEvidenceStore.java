package org.pangrova.persistence.materialization.api.lifecycle;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Acquisition;
import org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.ReleaseObservation;
import org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Selection;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.Owner;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.RefreshKind;

/** Internal original acquisition evidence only, not an admission, dispatch, or release port. */
@Internal
public interface OrdinarySourceHoldEvidenceStore {
    int MAX_EVIDENCE_BYTES = 16384;

    /** First implementation is the original ordinary FULL target, without a base or new owner. */
    record Target(RefreshAttempt attempt, Owner owner, String catalogSha256,
            Selection selected, Instant expiresAt) {
        public Target {
            Objects.requireNonNull(attempt, "attempt");
            Objects.requireNonNull(owner, "owner");
            Objects.requireNonNull(selected, "selected");
            Objects.requireNonNull(expiresAt, "expiresAt");
            Sha256Digests.requireSha256(catalogSha256, "catalogSha256");
            var intended = selected.intended();
            if (attempt.refreshKind() != RefreshKind.FULL || attempt.baseGeneration().isPresent()
                    || attempt.sourceVector().snapshots().size() != 1
                    || !intended.snapshot().equals(attempt.sourceVector().snapshots().get(intended.source()))
                    || !attempt.object().tenant().value().equals(intended.tenant())
                    || !attempt.id().value().toString().equals(intended.pinOwner())
                    || !attempt.fence().executionAnchor().equals(owner.executionId())
                    || (attempt.state() != AttemptState.PREPARING && attempt.state() != AttemptState.BUILDING)
                    || expiresAt.isAfter(attempt.fence().leaseExpiresAt())
                    || !expiresAt.isAfter(attempt.createdAt())) {
                throw new IllegalArgumentException("Ordinary hold evidence requires its original FULL target owner");
            }
        }
    }

    /** Records the original physical selection before acquiring the existing hold. */
    void reserve(Target target);

    /** Records the first actual positive observation, not the request or a planned pin. */
    Acquisition recordAcquired(Target target, Acquisition observed);

    /** Reopens only the exact previously reserved target and positive observation. */
    Optional<Acquisition> findAcquired(Target target);

    /** One acquired ordinary target whose original execution was positively retired. */
    record PendingRelease(AttemptId attempt, Selection selection, byte[] selectedHold,
            byte[] acquiredHold, Instant acquiredAt) {
        public PendingRelease {
            Objects.requireNonNull(attempt, "attempt");
            Objects.requireNonNull(selection, "selection");
            Objects.requireNonNull(acquiredAt, "acquiredAt");
            selectedHold = Objects.requireNonNull(selectedHold, "selectedHold").clone();
            acquiredHold = Objects.requireNonNull(acquiredHold, "acquiredHold").clone();
            if (selectedHold.length == 0 || selectedHold.length > MAX_EVIDENCE_BYTES
                    || acquiredHold.length == 0 || acquiredHold.length > MAX_EVIDENCE_BYTES
                    || !attempt.value().toString().equals(selection.intended().pinOwner())) {
                throw new IllegalArgumentException("Ordinary release requires its original acquired target");
            }
        }

        @Override
        public byte[] selectedHold() {
            return selectedHold.clone();
        }

        @Override
        public byte[] acquiredHold() {
            return acquiredHold.clone();
        }
    }

    /** Lists only original evidence whose execution retirement receipt is already durable. */
    List<PendingRelease> pendingReleases(int limit);

    /** Records the first independently observed positive release of that exact original hold. */
    void confirmRelease(PendingRelease pending, ReleaseObservation observed);
}
