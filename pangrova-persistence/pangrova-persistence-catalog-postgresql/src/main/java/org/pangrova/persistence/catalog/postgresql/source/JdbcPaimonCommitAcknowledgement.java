package org.pangrova.persistence.catalog.postgresql.source;

import java.util.Optional;
import java.util.function.Supplier;

/** Confirms an exact already committed result, never rerunning an uncertain catalog mutation. */
final class JdbcPaimonCommitAcknowledgement {
    private JdbcPaimonCommitAcknowledgement() {}

    /**
     * The independent observation must select the exact immutable receipt of this
     * invocation. A missing or unavailable observation preserves the original failure.
     */
    static <T> T confirm(Supplier<T> mutation, Supplier<Optional<T>> observation) {
        try {
            return mutation.get();
        } catch (RuntimeException uncertain) {
            try {
                var confirmed = observation.get();
                if (confirmed.isPresent()) return confirmed.orElseThrow();
            } catch (RuntimeException unavailable) {
                if (unavailable != uncertain) uncertain.addSuppressed(unavailable);
            }
            throw uncertain;
        }
    }
}
