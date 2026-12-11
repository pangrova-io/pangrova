package org.pangrova.persistence.materialization.api.lifecycle;

import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldOutcome;
import org.pangrova.persistence.materialization.api.enums.RetainedReadHoldState;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;

import java.util.Map;
import java.util.Optional;

/** Internal exact member reservation and acquisition receipts, not an execution or release authority. */
@Internal
public interface MaterializationRetainedReadHoldStore {

    record Recorded(MaterializationRetainedReadHolds reservation,
            Map<RetainedReadRole, RetainedReadHoldState> states) {
        public Recorded {
            java.util.Objects.requireNonNull(reservation, "reservation");
            states = Map.copyOf(states);
            if (!states.keySet().equals(reservation.scope().roles())) {
                throw new IllegalArgumentException("Incomplete durable retained read hold set");
            }
        }
    }

    /** Atomically reserves the complete original role set under the exact current attempt. */
    RetainedReadHoldOutcome reserve(MaterializationRetainedReadHolds reservation);

    /** Reserves an original interval and its generation reader in the same transaction. */
    MaterializationRetainedReadHolds reserveInterval(MaterializationRetainedReadHolds reservation, ReaderPin reader);

    /** Historical observation; this method never grants permission to acquire or dispatch. */
    Optional<Recorded> find(AttemptId attempt);

    /** Commits ACQUIRING before any physical operation; exact current owner required for retry. */
    RetainedReadHoldState begin(MaterializationRetainedReadHolds.Scope scope, RetainedReadRole role);

    /** Records the positively verified connector receipt only after ACQUIRING. */
    void confirm(MaterializationRetainedReadHolds.Scope scope, RetainedReadRole role,
            MaterializationRetainedReadHolds.Receipt receipt);
}
