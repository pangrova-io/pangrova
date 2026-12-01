package org.pangrova.connector.api.index.predicate;

import org.pangrova.common.api.annotation.Experimental;

/**
 * A predicate that can be evaluated against an index to determine whether
 * a data file may contain matching rows.
 *
 * <p>A scalar predicate targets a specific column; a complete composite key
 * carries ordered columns and uses the first column only as its routing anchor.</p>
 *
 * @see org.pangrova.connector.api.enums.IndexEvalResult
 */
@Experimental
public sealed interface IndexPredicate
        permits EqualTo, RangeQuery, InList, TextMatch, LikePattern,
                IsNull, IsNotNull, SpatialQuery, ContainsElement, OrPredicate, CompositeEqual {

    /**
     * Returns the scalar column or first-column routing anchor.
     *
     * @return non-blank column name
     */
    String column();
}
