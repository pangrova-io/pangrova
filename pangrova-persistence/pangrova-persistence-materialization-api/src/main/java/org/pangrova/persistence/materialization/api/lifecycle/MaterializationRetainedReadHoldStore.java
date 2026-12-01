package org.pangrova.persistence.materialization.api.lifecycle;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;

import java.util.Map;
import java.util.Optional;

/** Internal three-role reservation and acquisition receipts, not an execution or release authority. */
@Internal
public interface MaterializationRetainedReadHoldStore {
    enum State { RESERVED, ACQUIRING, HELD }

    enum Outcome { RESERVED, REPLAYED }

    record Recorded(MaterializationRetainedReadHolds reservation,
            Map<MaterializationRetainedReadHolds.Role, State> states) {
        public Recorded {
            java.util.Objects.requireNonNull(reservation, "reservation");
            states = Map.copyOf(states);
            if (!states.keySet().equals(java.util.EnumSet.allOf(MaterializationRetainedReadHolds.Role.class))) {
                throw new IllegalArgumentException("Incomplete durable retained read hold set");
            }
        }
    }

    /** Atomically reserves all three roles under the exact current attempt. */
    Outcome reserve(MaterializationRetainedReadHolds reservation);

    /** Historical observation; this method never grants permission to acquire or dispatch. */
    Optional<Recorded> find(AttemptId attempt);

    /** Commits ACQUIRING before any physical operation; exact current owner required for retry. */
    State begin(MaterializationRetainedReadHolds.Scope scope, MaterializationRetainedReadHolds.Role role);

    /** Records the positively verified connector receipt only after ACQUIRING. */
    void confirm(MaterializationRetainedReadHolds.Scope scope, MaterializationRetainedReadHolds.Role role,
            MaterializationRetainedReadHolds.Receipt receipt);
}
