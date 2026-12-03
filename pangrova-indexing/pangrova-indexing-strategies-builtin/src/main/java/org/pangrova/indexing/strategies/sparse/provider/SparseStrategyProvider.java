package org.pangrova.indexing.strategies.sparse.provider;

import org.pangrova.indexing.api.codec.TypeSerializer;
import org.pangrova.indexing.strategies.sparse.serializer.SparseSerializer;

import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.indexing.api.strategy.IndexStrategyProvider;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.data.IndexData;
import org.pangrova.indexing.api.data.spatial.SparseEntry;
import org.pangrova.indexing.api.data.spatial.SparseIndexData;
import org.pangrova.connector.api.index.predicate.IndexPredicate;
import org.pangrova.connector.api.index.predicate.RangeQuery;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * Sparse index strategy: samples every N-th row for range query narrowing.
 *
 * <p>Properties:</p>
 * <ul>
 *   <li>{@code sparse.stride} — sampling interval (default 1000)</li>
 * </ul>
 */
public final class SparseStrategyProvider implements IndexStrategyProvider {

    private static final String PROP_STRIDE = "sparse.stride";
    private static final int DEFAULT_STRIDE = 1000;

    @Override
    public TypeSerializer<?> payloadSerializer() {
        return new SparseSerializer();
    }

    @Override
    public IndexType supportedType() {
        return IndexType.SPARSE;
    }

    @Override
    public IndexData build(Iterator<List<Comparable<?>>> values, Map<String, String> properties) {
        int stride = intProp(properties, PROP_STRIDE, DEFAULT_STRIDE);
        if (stride < 1) {
            throw new IllegalArgumentException("sparse.stride must be positive");
        }
        List<SparseEntry> entries = new ArrayList<>();
        long rowOffset = 0;

        while (values.hasNext()) {
            List<Comparable<?>> row = values.next();
            if (rowOffset % stride == 0 && !row.isEmpty() && row.get(0) != null) {
                entries.add(new SparseEntry(row.get(0), rowOffset));
            }
            rowOffset++;
        }
        return new SparseIndexData(entries, stride);
    }

    @Override
    public IndexEvalResult evaluate(IndexData indexData, IndexPredicate predicate) {
        if (!(indexData instanceof SparseIndexData sparse)) {
            return IndexEvalResult.UNKNOWN;
        }
        if (!(predicate instanceof RangeQuery range)) {
            return IndexEvalResult.UNKNOWN;
        }
        List<SparseEntry> entries = sparse.entries();
        if (entries.isEmpty()) {
            return IndexEvalResult.UNKNOWN;
        }
        // Entries are key-ordered at build/decode. A sample proves presence,
        // but can only prove absence when every non-null key was retained.
        int candidate = firstAtOrAboveLower(entries, range);
        if (candidate < entries.size() && !aboveUpper(entries.get(candidate), range)) {
            return IndexEvalResult.KEEP;
        }
        return sparse.stride() == 1 ? IndexEvalResult.SKIP : IndexEvalResult.UNKNOWN;
    }

    private static int firstAtOrAboveLower(List<SparseEntry> entries, RangeQuery range) {
        if (range.lower() == null) {
            return 0;
        }
        int lo = 0;
        int hi = entries.size();
        while (lo < hi) {
            int mid = lo + (hi - lo) / 2;
            int cmp = compare(entries.get(mid).key(), range.lower());
            if (cmp < 0 || (cmp == 0 && !range.lowerInclusive())) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static boolean aboveUpper(SparseEntry entry, RangeQuery range) {
        if (range.upper() == null) {
            return false;
        }
        int cmp = compare(entry.key(), range.upper());
        return cmp > 0 || (cmp == 0 && !range.upperInclusive());
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static int compare(Comparable left, Comparable<?> right) {
        return left.compareTo(right);
    }

    private static int intProp(Map<String, String> props, String key, int defaultVal) {
        String val = props.get(key);
        return val == null ? defaultVal : Integer.parseInt(val);
    }
}
