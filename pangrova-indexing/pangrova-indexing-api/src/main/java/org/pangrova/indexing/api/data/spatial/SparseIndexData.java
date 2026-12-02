package org.pangrova.indexing.api.data.spatial;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.data.IndexData;

import java.util.ArrayList;
import java.util.List;

/**
 * Sparse index data: keys sampled in physical row order, retained in key order.
 * Stores (key, rowOffset) pairs at regular intervals for range narrowing.
 *
 * @param entries sorted sparse entries (key + row offset)
 * @param stride  number of rows between consecutive entries
 */
@Experimental
public record SparseIndexData(
        List<SparseEntry> entries,
        int stride) implements IndexData {

    private static final long ESTIMATED_ENTRY_BYTES = 24L;

    public SparseIndexData {
        if (stride < 1) {
            throw new IllegalArgumentException("Sparse index stride must be positive");
        }
        entries = entries == null ? List.of() : List.copyOf(keyOrdered(entries));
    }

    private static List<SparseEntry> keyOrdered(List<SparseEntry> entries) {
        var snapshot = List.copyOf(entries);
        for (int i = 1; i < snapshot.size(); i++) {
            if (compareKeys(snapshot.get(i - 1), snapshot.get(i)) > 0) {
                // Row offsets travel with keys; query evaluation never assumes
                // the source file itself was clustered by the indexed column.
                var sorted = new ArrayList<>(snapshot);
                sorted.sort(SparseIndexData::compareKeys);
                return sorted;
            }
        }
        return snapshot;
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static int compareKeys(SparseEntry left, SparseEntry right) {
        return ((Comparable) left.key()).compareTo(right.key());
    }

    @Override
    public IndexType indexType() {
        return IndexType.SPARSE;
    }

    @Override
    public long estimatedSizeInBytes() {
        return entries.size() * ESTIMATED_ENTRY_BYTES;
    }
}
