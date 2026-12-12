package org.pangrova.indexing.api.data;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.enums.IndexType;

/**
 * Opaque container for loaded index data. Each {@link IndexType} has its own
 * concrete record implementation.
 *
 * <p>Implementations reside in domain-specific sub-packages:</p>
 * <ul>
 *   <li>{@code data} — BloomFilter (general-purpose)</li>
 *   <li>{@code data.hash} — open-addressed equality lookup</li>
 *   <li>{@code data.btree} — sorted keys and leaf pages (ordered pruning)</li>
 *   <li>{@code data.text} — NGramBloom, Gin, Prefix (text pruning)</li>
 *   <li>{@code data.spatial} — RTree, BoundingBox (spatial geometry)</li>
 *   <li>{@code data.sparse} — sampled scalar keys and row offsets (range narrowing)</li>
 *   <li>{@code data.bitmap} — Bitmap (low-cardinality)</li>
 * </ul>
 *
 * <p>Ownership is specified by each implementation. In particular, Bloom data
 * accessors return borrowed arrays which callers must not modify; constructor
 * copies do not make those views deeply immutable. Implementations shared by
 * concurrent evaluators must support concurrent reads under their ownership contract.</p>
 *
 * <p><strong>Known implementations (9):</strong>
 * {@link org.pangrova.indexing.api.data.btree.BTreeIndexData BTreeIndexData},
 * {@link BloomFilterIndexData},
 * {@link org.pangrova.indexing.api.data.hash.HashIndexData HashIndexData},
 * {@link org.pangrova.indexing.api.data.text.NGramBloomIndexData NGramBloomIndexData},
 * {@link org.pangrova.indexing.api.data.text.GinIndexData GinIndexData},
 * {@link org.pangrova.indexing.api.data.text.PrefixIndexData PrefixIndexData},
 * {@link org.pangrova.indexing.api.data.bitmap.BitmapIndexData BitmapIndexData},
 * {@link org.pangrova.indexing.api.data.spatial.RTreeIndexData RTreeIndexData},
 * {@link org.pangrova.indexing.api.data.sparse.SparseIndexData SparseIndexData}.</p>
 */
@Experimental
public interface IndexData {

    /**
     * Returns the index type this data belongs to.
     */
    IndexType indexType();

    /** Returns the approximate memory footprint in bytes. */
    long estimatedSizeInBytes();
}
