package org.pangrova.table.api.maintenance;

import org.pangrova.common.api.annotation.Internal;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Bounded, ordered discovery of candidates; eligibility is rechecked at execution. */
@FunctionalInterface
@Internal
public interface MaintenanceTableSource {

    /** Stable catalog id of the last record examined, even when every record was ineligible. */
    record Page(List<String> candidates, Optional<UUID> nextAfter) {
        public Page {
            candidates = List.copyOf(candidates);
            Objects.requireNonNull(nextAfter, "nextAfter");
        }
    }

    /** Empty nextAfter ends this pass. Mutations behind the cursor are revisited on the next pass. */
    Page scanAfter(Optional<UUID> after, int limit);
}
