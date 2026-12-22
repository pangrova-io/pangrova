package org.pangrova.persistence.materialization.api.lifecycle;

import java.util.List;
import java.util.Optional;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;

/**
 * One durable keyset scan observation for the generation GC maintenance loop.
 * The visit count includes generations that currently fail the collection policy.
 */
public record GenerationGcPage(long revision, Optional<GenerationId> upper,
        Optional<GenerationId> lastVisited, int visited, List<Generation> candidates, boolean exhausted) {

    public GenerationGcPage {
        if (revision < 0 || upper == null || lastVisited == null || visited < 0 || candidates == null
                || candidates.size() > visited || (visited > 0 && lastVisited.isEmpty())
                || (!exhausted && (lastVisited.isEmpty() || upper.isEmpty()))) {
            throw new IllegalArgumentException("Invalid generation GC scan page");
        }
        candidates = List.copyOf(candidates);
    }
}
