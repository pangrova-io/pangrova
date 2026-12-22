package org.pangrova.persistence.materialization.api.lifecycle;

import java.util.List;
import java.util.Optional;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.RefreshAttempt;

/** One bounded recovery observation; visited includes active attempts that are not eligible yet. */
public record ReconciliationScanPage(long revision, Optional<AttemptId> upper,
        Optional<AttemptId> lastVisited, int visited, List<RefreshAttempt> candidates, boolean exhausted) {

    public ReconciliationScanPage {
        if (revision < 0 || upper == null || lastVisited == null || visited < 0 || candidates == null
                || candidates.size() > visited || (visited > 0 && lastVisited.isEmpty())
                || (!exhausted && (lastVisited.isEmpty() || upper.isEmpty()))) {
            throw new IllegalArgumentException("Invalid materialization recovery scan page");
        }
        candidates = List.copyOf(candidates);
    }
}
