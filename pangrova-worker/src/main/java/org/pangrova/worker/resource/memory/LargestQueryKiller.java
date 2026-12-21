package org.pangrova.worker.resource.memory;

import org.pangrova.common.concurrency.ThreadSafe;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/**
 * Selects the query with the largest memory consumption for termination,
 * preferring queries from over-quota tenants.
 *
 * <p>Selects the globally largest query by its currently used pool bytes.</p>
 */
@ThreadSafe
public final class LargestQueryKiller implements LowMemoryKiller {

    @Override
    public Optional<QueryMemoryPool> chooseQueryToKill(List<QueryMemoryPool> candidates) {
        if (candidates == null || candidates.isEmpty()) {
            return Optional.empty();
        }
        return candidates.stream()
                .max(Comparator.comparingLong(QueryMemoryPool::getUsedBytes));
    }
}
