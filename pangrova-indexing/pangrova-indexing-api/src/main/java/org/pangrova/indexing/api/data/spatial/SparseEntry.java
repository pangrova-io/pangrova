package org.pangrova.indexing.api.data.spatial;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.data.CompositeIndexKey;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Set;
import java.util.UUID;

/**
 * A single entry in a sparse index: a sampled key value and
 * the row offset where it was sampled. Keys use immutable values supported by
 * the comparable codec; a sampled key is always non-null.
 *
 * @param key       the sampled key value
 * @param rowOffset the row offset of this entry
 */
@Experimental
public record SparseEntry(Comparable<?> key, long rowOffset) {
    private static final Set<Class<?>> KEY_TYPES = Set.of(String.class, Integer.class, Long.class,
            Double.class, Float.class, Short.class, Byte.class, BigDecimal.class, BigInteger.class,
            UUID.class, CompositeIndexKey.class);

    public SparseEntry {
        if (key == null || !KEY_TYPES.contains(key.getClass())) {
            throw new IllegalArgumentException("Sparse index requires a non-null immutable comparable key");
        }
    }
}
