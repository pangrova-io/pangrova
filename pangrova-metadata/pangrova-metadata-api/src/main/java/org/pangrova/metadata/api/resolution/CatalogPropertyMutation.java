package org.pangrova.metadata.api.resolution;

import java.util.List;

/**
 * Outcome of one tenant-scoped catalog property mutation.
 *
 * @param updated property keys whose value was durably replaced
 * @param removed property keys that existed and were durably removed
 * @param missing removal keys that were absent and therefore changed nothing
 */
public record CatalogPropertyMutation(List<String> updated, List<String> removed, List<String> missing) {

    public CatalogPropertyMutation {
        updated = List.copyOf(updated);
        removed = List.copyOf(removed);
        missing = List.copyOf(missing);
    }
}
