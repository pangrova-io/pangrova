package org.pangrova.persistence.materialization.api.lifecycle;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Acquisition;
import org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Selection;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.Owner;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.RefreshKind;

/** Internal original acquisition evidence only, not an admission, dispatch, or release port. */
@Internal
public interface OrdinarySourceHoldEvidenceStore {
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
}
